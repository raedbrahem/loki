package distributor

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/go-kit/log"
	"github.com/go-kit/log/level"
	"github.com/grafana/dskit/ring"
	ring_client "github.com/grafana/dskit/ring/client"
	"github.com/grafana/dskit/user"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	"github.com/grafana/loki/v3/pkg/limits"
	limits_frontend_client "github.com/grafana/loki/v3/pkg/limits/frontend/client"
	"github.com/grafana/loki/v3/pkg/limits/proto"
)

// The ingestLimitsFrontendClient interface is used to mock calls in tests.
type ingestLimitsFrontendClient interface {
	ExceedsLimits(context.Context, *proto.ExceedsLimitsRequest) (*proto.ExceedsLimitsResponse, error)
}

// ingestLimitsFrontendRingClient uses the ring to discover ingest-limits-frontend
// instances and proxy requests to them.
type ingestLimitsFrontendRingClient struct {
	ring                ring.ReadRing
	pool                *ring_client.Pool
	shuffleShardEnabled bool
	shuffleShardSize    int
}

func newIngestLimitsFrontendRingClient(ring ring.ReadRing, pool *ring_client.Pool, shuffleShardEnabled bool, shuffleShardSize int) *ingestLimitsFrontendRingClient {
	return &ingestLimitsFrontendRingClient{
		ring:                ring,
		pool:                pool,
		shuffleShardEnabled: shuffleShardEnabled,
		shuffleShardSize:    shuffleShardSize,
	}
}

// Implements the [ingestLimitsFrontendClient] interface.
func (c *ingestLimitsFrontendRingClient) ExceedsLimits(ctx context.Context, req *proto.ExceedsLimitsRequest) (*proto.ExceedsLimitsResponse, error) {
	var (
		err  error
		resp *proto.ExceedsLimitsResponse
		// doExceedsLimitsFn is used as a closure to call [ExceedsLimits] and then
		// update the [resp] variable which we can then return to the caller.
		doExceedsLimitsFn = func(ctx context.Context, client proto.IngestLimitsFrontendClient) error {
			var clientErr error
			resp, clientErr = client.ExceedsLimits(ctx, req)
			return clientErr
		}
	)
	if c.shuffleShardEnabled {
		err = c.withTenantShuffleShard(ctx, req.Tenant, doExceedsLimitsFn)
	} else {
		err = c.withRandomShuffle(ctx, doExceedsLimitsFn)
	}
	return resp, err
}

// CheckLimitsAndShard proxies the request to a limits frontend. The distributor does not call it.
func (c *ingestLimitsFrontendRingClient) CheckLimitsAndShard(ctx context.Context, req *proto.CheckLimitsAndShardRequest) (*proto.CheckLimitsAndShardResponse, error) {
	var (
		err                     error
		resp                    *proto.CheckLimitsAndShardResponse
		doCheckLimitsAndShardFn = func(ctx context.Context, client proto.IngestLimitsFrontendClient) error {
			var clientErr error
			resp, clientErr = client.CheckLimitsAndShard(ctx, req)
			return clientErr
		}
	)
	if c.shuffleShardEnabled {
		err = c.withTenantShuffleShard(ctx, req.Tenant, doCheckLimitsAndShardFn)
	} else {
		err = c.withRandomShuffle(ctx, doCheckLimitsAndShardFn)
	}
	return resp, err
}

// withTenantShuffleShard shuffle shards the tenant over [shuffleShardSize] frontends.
func (c *ingestLimitsFrontendRingClient) withTenantShuffleShard(ctx context.Context, tenant string, f func(ctx context.Context, client proto.IngestLimitsFrontendClient) error) error {
	subring := c.ring.ShuffleShard(tenant, c.shuffleShardSize)
	rs, err := subring.GetAllHealthy(limits_frontend_client.LimitsRead)
	if err != nil {
		return fmt.Errorf("failed to get limits-frontend instances from ring: %w", err)
	}
	if len(rs.Instances) == 0 {
		return errors.New("no healthy instances found")
	}
	// Randomly shuffle instances to evenly distribute requests amongst the shards.
	rand.Shuffle(len(rs.Instances), func(i, j int) {
		rs.Instances[i], rs.Instances[j] = rs.Instances[j], rs.Instances[i]
	})
	return c.walkInstances(ctx, rs.Instances, f)
}

// withRandomShuffle gets all healthy frontends in the ring, randomly shuffles
// them, and then calls f.
func (c *ingestLimitsFrontendRingClient) withRandomShuffle(ctx context.Context, f func(ctx context.Context, client proto.IngestLimitsFrontendClient) error) error {
	rs, err := c.ring.GetAllHealthy(limits_frontend_client.LimitsRead)
	if err != nil {
		return fmt.Errorf("failed to get limits-frontend instances from ring: %w", err)
	}
	if len(rs.Instances) == 0 {
		return errors.New("no healthy instances found")
	}
	// Randomly shuffle instances to evenly distribute requests.
	rand.Shuffle(len(rs.Instances), func(i, j int) {
		rs.Instances[i], rs.Instances[j] = rs.Instances[j], rs.Instances[i]
	})
	return c.walkInstances(ctx, rs.Instances, f)
}

func (c *ingestLimitsFrontendRingClient) walkInstances(ctx context.Context, instances []ring.InstanceDesc, f func(ctx context.Context, client proto.IngestLimitsFrontendClient) error) error {
	var lastErr error
	// Pass the instance to f. If it fails, failover to the next instance.
	// Repeat until there are no more instances.
	for _, instance := range instances {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		c, err := c.pool.GetClientFor(instance.Addr)
		if err != nil {
			lastErr = err
			continue
		}
		client := c.(proto.IngestLimitsFrontendClient)
		if err = f(ctx, client); err != nil {
			lastErr = err
			continue
		}
		return nil
	}
	return lastErr
}

type ingestLimitsBatch struct {
	tenant string
	// streams are the streams of all callers. A stream sent by more than one
	// caller appears more than once.
	streams []KeyedStream
	// callers is the number of callers still waiting for the batch.
	callers int
	// ctx is canceled when the batch times out or the last caller leaves.
	ctx    context.Context
	cancel context.CancelFunc
	// results and err are written once, before done is closed.
	results []*proto.ExceedsLimitsResult
	err     error
	done    chan struct{}
}

type ingestLimits struct {
	client         ingestLimitsFrontendClient
	logger         log.Logger
	requests       *prometheus.CounterVec
	requestsFailed *prometheus.CounterVec
	// batchInterval is how long a batch waits for more callers. If zero then
	// disabled and each call sends its own request.
	batchInterval time.Duration
	// batchRequestTimeout bounds the ExceedsLimits request sent for a batch,
	// in addition to the batch interval. The request is not tied to the
	// context of any one caller, as the results are shared between callers.
	batchRequestTimeout time.Duration
	batchesMtx          sync.Mutex
	batches             map[string]*ingestLimitsBatch
}

// newIngestLimits returns an ingestLimits. If batchInterval is greater than
// zero, calls to EnforceLimits for the same tenant within batchInterval of
// each other are sent as one request, and each request is given
// batchRequestTimeout to complete. If batchInterval is zero, batching is
// disabled and batchRequestTimeout is unused.
func newIngestLimits(client ingestLimitsFrontendClient, batchInterval, batchRequestTimeout time.Duration, logger log.Logger, r prometheus.Registerer) *ingestLimits {
	return &ingestLimits{
		client:              client,
		logger:              logger,
		batchInterval:       batchInterval,
		batchRequestTimeout: batchRequestTimeout,
		batches:             make(map[string]*ingestLimitsBatch),
		requests: promauto.With(r).NewCounterVec(prometheus.CounterOpts{
			Name: "loki_distributor_ingest_limits_requests_total",
			Help: "The total number of requests.",
		}, []string{"operation"}),
		requestsFailed: promauto.With(r).NewCounterVec(prometheus.CounterOpts{
			Name: "loki_distributor_ingest_limits_requests_failed_total",
			Help: "The total number of requests that failed.",
		}, []string{"operation"}),
	}
}

// EnforceLimits checks all streams against the per-tenant limits and returns
// two slices that together hold every stream, in input order: one containing
// the streams that are accepted (within the per-tenant limits) and one
// containing the streams that are rejected. A stream is rejected only for
// limits.ReasonMaxStreams, the one reason the limits service rejects a stream
// for. Any other reason, such as limits.ReasonFailed for a stream that could
// not have its limits checked, or a reason this distributor does not know,
// accepts the stream: the limits fail open.
//
// If batching is enabled, the streams are sent to the limits service together
// with the streams of other concurrent calls for the same tenant.
func (l *ingestLimits) EnforceLimits(ctx context.Context, tenant string, streams []KeyedStream) ([]KeyedStream, []KeyedStream, error) {
	var (
		results []*proto.ExceedsLimitsResult
		err     error
	)
	if l.batchInterval > 0 {
		results, err = l.exceedsLimitsBatched(ctx, tenant, streams)
	} else {
		results, err = l.ExceedsLimits(ctx, tenant, streams)
	}
	if err != nil {
		level.Error(l.logger).Log("msg", "failed to check limits", "tenant", tenant, "err", err)
		return streams, []KeyedStream{}, err
	}
	// Fast path. No results means all streams were accepted and there were
	// no failures, so we can return the input streams.
	if len(results) == 0 {
		return streams, []KeyedStream{}, nil
	}
	// We can do this without allocation if needed, but doing so will modify
	// the original backing array. See "Filtering without allocation" from
	// https://go.dev/wiki/SliceTricks.
	accepted := make([]KeyedStream, 0, len(streams))
	rejected := make([]KeyedStream, 0, len(streams))
	for _, s := range streams {
		// Check each stream to see if it failed.
		// TODO(grobinson): We have an O(N*M) loop here. Need to benchmark if
		// its faster to do this or if we should create a map instead.
		var (
			found  bool
			reason uint32
		)
		for _, res := range results {
			if res.StreamHash == s.HashKeyNoShard {
				found = true
				reason = res.Reason
				break
			}
		}
		if found && reason == uint32(limits.ReasonMaxStreams) {
			rejected = append(rejected, s)
		} else {
			accepted = append(accepted, s)
		}
	}
	return accepted, rejected, nil
}

// exceedsLimitsBatched adds the streams to the next batch for the tenant,
// and returns the results for the whole batch. The results can contain streams
// from other callers.
//
// A new goroutine is spawned for each batch: it waits for the batch interval,
// sends the request, and wakes the callers. Callers can abandon their call at
// any time. When the last caller leaves, the entire batch is abandoned.
func (l *ingestLimits) exceedsLimitsBatched(ctx context.Context, tenant string, streams []KeyedStream) ([]*proto.ExceedsLimitsResult, error) {
	l.batchesMtx.Lock()
	b, ok := l.batches[tenant]
	if !ok {
		b = &ingestLimitsBatch{tenant: tenant, done: make(chan struct{})}
		b.ctx, b.cancel = context.WithTimeout(context.Background(), l.batchInterval+l.batchRequestTimeout)
		l.batches[tenant] = b
		go l.doBatch(b)
	}
	b.streams = append(b.streams, streams...)
	b.callers++
	l.batchesMtx.Unlock()

	select {
	case <-b.done:
		return b.results, b.err
	case <-ctx.Done():
		l.batchesMtx.Lock()
		b.callers--
		if b.callers == 0 {
			// No other callers, abandon the batch.
			if l.batches[tenant] == b {
				delete(l.batches, tenant)
			}
			b.cancel()
		}
		l.batchesMtx.Unlock()
		return nil, context.Cause(ctx)
	}
}

// doBatch closes the batch after the batch interval, sends the request, and
// publishes the results to all callers.
func (l *ingestLimits) doBatch(b *ingestLimitsBatch) {
	defer close(b.done)
	defer b.cancel()
	timer := time.NewTimer(l.batchInterval)
	select {
	case <-timer.C:
	case <-b.ctx.Done():
		timer.Stop()
	}
	// Close the batch. Once removed, no more callers can join it. It has
	// already been removed if the last caller left.
	l.batchesMtx.Lock()
	if l.batches[b.tenant] == b {
		delete(l.batches, b.tenant)
	}
	streams := b.streams
	l.batchesMtx.Unlock()
	if err := b.ctx.Err(); err != nil {
		b.err = context.Cause(b.ctx)
		return
	}
	// The batch is closed, so its streams are no longer modified. The context
	// of the batch is not derived from the context of any caller, so it does
	// not carry the org ID that the client sends to the limits service.
	ctx := user.InjectOrgID(b.ctx, b.tenant)
	b.results, b.err = l.ExceedsLimits(ctx, b.tenant, streams)
}

// ExceedsLimits checks all streams against the per-tenant limits. It returns
// an error if the client failed to send the request or receive a response
// from the server. Any streams that could not have their limits checked
// and returned in the results with the reason "ReasonFailed".
func (l *ingestLimits) ExceedsLimits(ctx context.Context, tenant string, streams []KeyedStream) ([]*proto.ExceedsLimitsResult, error) {
	l.requests.WithLabelValues("ExceedsLimits").Inc()
	req, err := newExceedsLimitsRequest(tenant, streams)
	if err != nil {
		l.requestsFailed.WithLabelValues("ExceedsLimits").Inc()
		return nil, err
	}
	resp, err := l.client.ExceedsLimits(ctx, req)
	if err != nil {
		l.requestsFailed.WithLabelValues("ExceedsLimits").Inc()
		return nil, err
	}
	return resp.Results, nil
}

func newExceedsLimitsRequest(tenant string, streams []KeyedStream) (*proto.ExceedsLimitsRequest, error) {
	// The distributor sends the hashes of all streams in the request to the
	// limits-frontend. The limits-frontend is responsible for deciding if
	// the request would exceed the tenants limits, and if so, which streams
	// from the request caused it to exceed its limits.
	//
	// The same stream can appear more than once, such as when the streams of
	// a batch of requests are sent together. Send it once, with the sizes
	// added together as all of them are being ingested. The streams are not
	// sorted, as the limits service does not need them to be.
	var (
		// index maps the hash of a stream to its position in unique.
		index  = make(map[uint64]int, len(streams))
		unique = make([]*proto.StreamMetadata, 0, len(streams))
	)
	for _, stream := range streams {
		entriesSize, structuredMetadataSize := calculateStreamSizes(stream.Stream)
		totalSize := entriesSize + structuredMetadataSize
		if i, ok := index[stream.HashKeyNoShard]; ok {
			unique[i].TotalSize += totalSize
			continue
		}
		index[stream.HashKeyNoShard] = len(unique)
		unique = append(unique, &proto.StreamMetadata{
			StreamHash:      stream.HashKeyNoShard,
			TotalSize:       totalSize,
			IngestionPolicy: stream.Policy,
		})
	}
	return &proto.ExceedsLimitsRequest{
		Tenant:  tenant,
		Streams: unique,
	}, nil
}
