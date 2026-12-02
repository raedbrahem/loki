package queryrange

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"github.com/go-kit/log"
	"github.com/go-kit/log/level"
	"github.com/grafana/dskit/httpgrpc"
	"github.com/grafana/dskit/tenant"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/prometheus/promql/parser"

	"github.com/grafana/loki/v3/pkg/loghttp"
	"github.com/grafana/loki/v3/pkg/logql"
	"github.com/grafana/loki/v3/pkg/logql/model/stats"
	"github.com/grafana/loki/v3/pkg/logql/syntax"
	"github.com/grafana/loki/v3/pkg/querier/plan"
	"github.com/grafana/loki/v3/pkg/querier/queryrange/queryrangebase"
	util_log "github.com/grafana/loki/v3/pkg/util/log"
	"github.com/grafana/loki/v3/pkg/util/marshal"
)

// splitByRange splits the range vector of an instant metric request into sub-queries. The split
// interval comes from the chunk policy or from the data-object policy, whichever fits the request.
type splitByRange struct {
	logger        log.Logger
	next          queryrangebase.Handler
	limits        Limits
	chunkPolicy   chunkSplitIntervalPolicy
	dataObjPolicy *dataObjSplitIntervalPolicy
	ng            *logql.DownstreamEngine
	metrics       *logql.MapperMetrics

	// Whether to align rangeInterval align to splitByInterval in the subqueries.
	splitAlign bool
}

// NewSplitByRangeMiddleware creates a new Middleware that splits log requests by the range interval.
func NewSplitByRangeMiddleware(logger log.Logger, cfg Config, engineOpts logql.EngineOpts, limits Limits, splitAlign bool, metrics *logql.MapperMetrics) queryrangebase.Middleware {
	return queryrangebase.MiddlewareFunc(func(next queryrangebase.Handler) queryrangebase.Handler {
		return &splitByRange{
			logger:        log.With(logger, "middleware", "InstantQuery.splitByRangeVector"),
			next:          next,
			limits:        limits,
			chunkPolicy:   newChunkSplitIntervalPolicy(limits),
			dataObjPolicy: newDataObjSplitIntervalPolicy(cfg, limits),
			ng: logql.NewDownstreamEngine(engineOpts, DownstreamHandler{
				limits:     limits,
				next:       next,
				splitAlign: splitAlign,
			}, limits, logger),
			metrics:    metrics,
			splitAlign: splitAlign,
		}
	})
}

// policy returns the split policy of the request.
func (s *splitByRange) policy(tenantIDs []string, request queryrangebase.Request) splitIntervalPolicy {
	req, ok := request.(*LokiInstantRequest)
	if !ok {
		// The instant tripperware passes only instant requests to this middleware, so this case does
		// not happen.
		return s.chunkPolicy
	}

	expr, err := planExpr(req.Plan, req.Query)
	if err == nil && s.dataObjPolicy.shouldUse(tenantIDs, expr, req.TimeTs, req.TimeTs) {
		return s.dataObjPolicy
	}

	return s.chunkPolicy
}

func (s *splitByRange) Do(ctx context.Context, request queryrangebase.Request) (queryrangebase.Response, error) {
	logger := util_log.WithContext(ctx, s.logger)

	params, err := ParamsFromRequest(request)
	if err != nil {
		return nil, err
	}

	tenants, err := tenant.TenantIDs(ctx)
	if err != nil {
		return nil, httpgrpc.Errorf(http.StatusBadRequest, "%s", err.Error())
	}

	interval := s.policy(tenants, request).instantQueryInterval(tenants)
	// if no interval configured, continue to the next middleware
	if interval == 0 {
		return s.next.Do(ctx, request)
	}

	mapperStats := logql.NewMapperStats()

	ir, ok := request.(*LokiInstantRequest)
	if !ok {
		return nil, fmt.Errorf("expected *LokiInstantRequest, got %T", request)
	}

	var mapper logql.RangeMapper

	if s.splitAlign {
		mapper, err = logql.NewRangeMapperWithSplitAlign(interval, ir.TimeTs, s.metrics, mapperStats)
	} else {
		mapper, err = logql.NewRangeMapper(interval, s.metrics, mapperStats)
	}
	if err != nil {
		return nil, err
	}

	noop, parsed, err := mapper.Parse(params.GetExpression())
	if err != nil {
		level.Warn(logger).Log("msg", "failed mapping AST", "err", err.Error(), "query", request.GetQuery())
		return nil, err
	}
	level.Debug(logger).Log("msg", "mapped instant query", "interval", interval.String(), "noop", noop, "original", request.GetQuery(), "mapped", parsed.String())

	if noop {
		// the query cannot be split, so continue
		return s.next.Do(ctx, request)
	}

	// Update middleware stats
	queryStatsCtx := stats.FromContext(ctx)
	queryStatsCtx.AddSplitQueries(int64(mapperStats.GetSplitQueries()))

	query := s.ng.Query(ctx, logql.ParamsWithExpressionOverride{Params: params, ExpressionOverride: parsed})

	res, err := query.Exec(ctx)
	if err != nil {
		return nil, err
	}

	value, err := marshal.NewResultValue(res.Data)
	if err != nil {
		return nil, err
	}

	switch res.Data.Type() {
	case parser.ValueTypeMatrix:
		return &LokiPromResponse{
			Response: &queryrangebase.PrometheusResponse{
				Status: loghttp.QueryStatusSuccess,
				Data: queryrangebase.PrometheusData{
					ResultType: loghttp.ResultTypeMatrix,
					Result:     toProtoMatrix(value.(loghttp.Matrix)),
				},
			},
			Statistics: res.Statistics,
		}, nil
	case parser.ValueTypeVector:
		return &LokiPromResponse{
			Response: &queryrangebase.PrometheusResponse{
				Status: loghttp.QueryStatusSuccess,
				Data: queryrangebase.PrometheusData{
					ResultType: loghttp.ResultTypeVector,
					Result:     toProtoVector(value.(loghttp.Vector)),
				},
			},
			Statistics: res.Statistics,
		}, nil
	default:
		return nil, fmt.Errorf("unexpected downstream response type (%T)", res.Data.Type())
	}
}

// instantRangeSplitter lists the sub-requests NewSplitByRangeMiddleware sends
// to the logline filter. The query size limiter uses the same slices, so a
// recheck applies the ingester cutoff and the hint cap to each slice.
type instantRangeSplitter struct {
	limits        Limits
	chunkPolicy   chunkSplitIntervalPolicy
	dataObjPolicy *dataObjSplitIntervalPolicy
	splitAlign    bool
	metrics       *logql.MapperMetrics
}

func newInstantRangeSplitter(cfg Config, limits Limits, splitAlign bool) *instantRangeSplitter {
	return &instantRangeSplitter{
		limits:        limits,
		chunkPolicy:   newChunkSplitIntervalPolicy(limits),
		dataObjPolicy: newDataObjSplitIntervalPolicy(cfg, limits),
		splitAlign:    splitAlign,
		// The mapper records a parse on every call. A private registry keeps
		// that out of the range-mapper metrics the middleware already records
		// when it splits the same query.
		metrics: logql.NewRangeMapperMetrics(prometheus.NewRegistry()),
	}
}

func (s *instantRangeSplitter) policy(tenantIDs []string, req *LokiInstantRequest) splitIntervalPolicy {
	expr, err := planExpr(req.Plan, req.Query)
	if err == nil && s.dataObjPolicy.shouldUse(tenantIDs, expr, req.TimeTs, req.TimeTs) {
		return s.dataObjPolicy
	}
	return s.chunkPolicy
}

func (s *instantRangeSplitter) split(_ time.Time, tenantIDs []string, req queryrangebase.Request) ([]queryrangebase.Request, bool) {
	ir, ok := req.(*LokiInstantRequest)
	if !ok {
		return nil, false
	}
	expr, err := planExpr(ir.Plan, ir.Query)
	if err != nil {
		return nil, false
	}
	interval := s.policy(tenantIDs, ir).instantQueryInterval(tenantIDs)
	if interval <= 0 {
		return nil, false
	}
	stats := logql.NewMapperStats()
	var mapper logql.RangeMapper
	if s.splitAlign {
		mapper, err = logql.NewRangeMapperWithSplitAlign(interval, ir.TimeTs, s.metrics, stats)
	} else {
		mapper, err = logql.NewRangeMapper(interval, s.metrics, stats)
	}
	if err != nil {
		return nil, false
	}
	noop, mapped, err := mapper.Parse(expr)
	if err != nil || noop || mapped == nil {
		return nil, false
	}
	slices := instantSliceRequests(ir, mapped, s.splitAlign)
	if len(slices) <= 1 {
		return nil, false
	}
	return slices, true
}

// instantSliceRequests is the instant request the filter sees for each
// downstream expression in mapped. splitAlign removes the offset and shifts
// the timestamp, which is what the downstreamer does for an aligned split.
func instantSliceRequests(base *LokiInstantRequest, mapped syntax.Expr, splitAlign bool) []queryrangebase.Request {
	var reqs []queryrangebase.Request
	mapped.Walk(func(e syntax.Expr) bool {
		concat, ok := e.(*logql.ConcatSampleExpr)
		if !ok || concat.SampleExpr == nil {
			return true
		}
		expr := concat.SampleExpr
		ts := base.TimeTs
		if splitAlign {
			expr, ts = dropInstantOffset(expr, ts)
		}
		reqs = append(reqs, &LokiInstantRequest{
			Query:     expr.String(),
			Limit:     base.Limit,
			TimeTs:    ts,
			Direction: base.Direction,
			Path:      base.Path,
			Shards:    base.Shards,
			Plan:      &plan.QueryPlan{AST: expr},
		})
		return true
	})
	return reqs
}

// dropInstantOffset returns expr with its range offsets removed and ts shifted
// back by each offset. It matches withoutOffset for an instant request, whose
// start and end are the same timestamp.
func dropInstantOffset(expr syntax.SampleExpr, ts time.Time) (syntax.SampleExpr, time.Time) {
	expr = syntax.MustClone(expr)
	expr.Walk(func(e syntax.Expr) bool {
		rng, ok := e.(*syntax.RangeAggregationExpr)
		if !ok || rng.Left == nil || rng.Left.Offset == 0 {
			return true
		}
		ts = ts.Add(-rng.Left.Offset)
		rng.Left.Offset = 0
		return true
	})
	return expr, ts
}
