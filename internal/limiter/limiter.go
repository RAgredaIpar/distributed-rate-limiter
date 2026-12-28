package limiter

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"sync"
	"time"

	"github.com/RAgredaIpar/distributed-rate-limiter/internal/core"
	"github.com/RAgredaIpar/distributed-rate-limiter/internal/core/tokenbucket"
	"github.com/RAgredaIpar/distributed-rate-limiter/internal/telemetry"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
)

const (
	defaultTTL         = time.Minute
	maxTTL             = 24 * time.Hour
	maxAsyncRefills    = 128
	maxFallbackBuckets = 10000
	asyncRefillBudget  = 2 * time.Second
)

type fallbackEntry struct {
	bucket     *tokenbucket.Bucket
	capacity   int64
	refillRate float64
}

var _ core.Limiter = (*Engine)(nil)

// Engine orchestrates two-tier rate limiting across local RAM cache and remote store.
type Engine struct {
	cache   *ShardedCache
	store   core.RemoteStore
	breaker core.CircuitBreaker
	clock   core.Clock
	metrics *telemetry.MetricsCollector
	logger  *slog.Logger

	fallbackMu      sync.Mutex
	fallbackBuckets map[string]fallbackEntry

	bgMu     sync.Mutex
	closed   bool
	bgWg     sync.WaitGroup
	bgSem    chan struct{}
	bgCtx    context.Context
	bgCancel context.CancelFunc
}

// NewEngine constructs a new Engine coordinating Tier 1 and Tier 2 rate-limiting tiers.
// If clock is nil, core.NewSystemClock() is used as the default time provider.
func NewEngine(cache *ShardedCache, store core.RemoteStore, breaker core.CircuitBreaker, clock core.Clock) *Engine {
	if clock == nil {
		clock = core.NewSystemClock()
	}
	bgCtx, bgCancel := context.WithCancel(context.Background())
	return &Engine{
		cache:           cache,
		store:           store,
		breaker:         breaker,
		clock:           clock,
		fallbackBuckets: make(map[string]fallbackEntry),
		bgSem:           make(chan struct{}, maxAsyncRefills),
		bgCtx:           bgCtx,
		bgCancel:        bgCancel,
	}
}

// WithMetrics attaches a telemetry metrics collector to the Engine and initializes the breaker state gauge.
func (e *Engine) WithMetrics(m *telemetry.MetricsCollector) *Engine {
	e.metrics = m
	if m != nil {
		m.RecordCircuitState(e.breaker.State())
	}
	return e
}

// WithLogger attaches a structured logger used for fallback and circuit breaker events.
func (e *Engine) WithLogger(l *slog.Logger) *Engine {
	e.logger = l
	return e
}

// Close cancels in-flight background refill goroutines and waits for them to exit cleanly.
// It is safe to call multiple times or concurrently with Allow.
func (e *Engine) Close() {
	e.bgMu.Lock()
	if !e.closed {
		e.closed = true
		e.bgCancel()
	}
	e.bgMu.Unlock()
	e.bgWg.Wait()
}

func computeTTL(capacity int64, refillRate float64) time.Duration {
	if capacity <= 0 || refillRate <= 0 {
		return defaultTTL
	}
	fillSeconds := math.Ceil(float64(capacity) / refillRate)
	ttl := time.Duration(fillSeconds)*time.Second + defaultTTL
	if ttl > maxTTL {
		return maxTTL
	}
	return ttl
}

// Allow evaluates an inbound rate-limiting request against Tier 1 (local RAM) and Tier 2 (remote store).
// It manages circuit breaking, background refills, and hybrid fallback policies.
func (e *Engine) Allow(ctx context.Context, req core.Request) (decision core.Decision, err error) {
	if req.Key == "" || req.Cost < 0 || req.Capacity < 0 || req.RefillRate < 0 {
		return core.Decision{}, fmt.Errorf("%w: invalid rate limit parameters", core.ErrInvalidRequest)
	}

	var start time.Time
	if e.metrics != nil {
		start = time.Now()
		defer func() {
			if err == nil {
				e.metrics.ObserveDecision(decision.TierUsed, decision.Allowed, time.Since(start))
				// Avoid locking the global circuit breaker mutex on Tier 1 local hits.
				if decision.TierUsed != core.TierLocal {
					e.metrics.RecordCircuitState(e.breaker.State())
				}
			}
		}()
	}

	if req.Cost == 0 {
		req.Cost = 1
	}
	if req.BatchSize <= 0 {
		req.BatchSize = 20
	}
	if req.Criticality != core.CriticalityCritical {
		req.Criticality = core.CriticalityStandard
	}

	// Requests with Cost exceeding bucket Capacity can never be satisfied.
	if req.Capacity > 0 && req.Cost > req.Capacity {
		return core.Decision{
			Allowed:    false,
			Remaining:  0,
			ResetAfter: 0,
			TierUsed:   core.TierLocal,
			Reason:     "COST_EXCEEDS_CAPACITY",
		}, nil
	}

	// 1. Try Tier 1: Local RAM Cache
	allowed, remaining, needsRefill := e.cache.TryConsumeLocal(req.Key, req.Cost)
	if allowed {
		if needsRefill {
			e.tryScheduleRefill(req)
		}
		return core.Decision{
			Allowed:    true,
			Remaining:  remaining,
			ResetAfter: 0,
			TierUsed:   core.TierLocal,
			Reason:     "OK_LOCAL_TIER",
		}, nil
	}

	// 2. Cache miss or insufficient local tokens: verify Circuit Breaker
	if !e.breaker.Allow() {
		return e.handleFallback(ctx, req, "CIRCUIT_BREAKER_OPEN")
	}

	// Ensure batch size can fulfill at least the requested cost
	batchSize := req.BatchSize
	if batchSize < req.Cost {
		batchSize = req.Cost
	}
	if req.Capacity > 0 && batchSize > req.Capacity {
		batchSize = req.Capacity
	}

	ttl := computeTTL(req.Capacity, req.RefillRate)

	// 3. Try Tier 2: Remote Store (Redis Lua lease)
	redisCtx, redisSpan := telemetry.Tracer().Start(ctx, "ratelimit.redis.acquire_lease")
	redisSpan.SetAttributes(
		attribute.String("ratelimit.key", req.Key),
		attribute.Int64("ratelimit.cost", req.Cost),
		attribute.Int64("ratelimit.batch_size", batchSize),
	)
	lease, err := e.store.AcquireLease(redisCtx, req.Key, req.Cost, batchSize, req.Capacity, req.RefillRate, ttl)
	if err != nil {
		redisSpan.RecordError(err)
		redisSpan.SetStatus(codes.Error, err.Error())
		redisSpan.End()
		if errors.Is(err, context.Canceled) {
			e.breaker.ReleaseCanary()
		} else {
			e.breaker.RecordFailure()
		}
		return e.handleFallback(ctx, req, err.Error())
	}
	redisSpan.End()

	e.breaker.RecordSuccess()
	e.clearFallbackBuckets()

	if lease.GrantedTokens < req.Cost {
		e.cache.ClearRefilling(req.Key)
		return core.Decision{
			Allowed:    false,
			Remaining:  lease.Remaining,
			ResetAfter: lease.ResetAfter,
			TierUsed:   core.TierRemote,
			Reason:     "QUOTA_EXCEEDED",
		}, nil
	}

	// Deduct cost and store surplus batch tokens in local cache
	localGranted := lease.GrantedTokens - req.Cost
	if localGranted > 0 {
		e.cache.ReplenishBatchWithRemote(req.Key, localGranted, lease.Remaining, ttl)
	} else {
		e.cache.ClearRefilling(req.Key)
	}

	return core.Decision{
		Allowed:    true,
		Remaining:  lease.Remaining + localGranted,
		ResetAfter: 0,
		TierUsed:   core.TierRemote,
		Reason:     "OK_REMOTE_TIER",
	}, nil
}

func (e *Engine) tryScheduleRefill(req core.Request) {
	e.bgMu.Lock()
	if e.closed {
		e.bgMu.Unlock()
		e.cache.ClearRefilling(req.Key)
		return
	}
	select {
	case e.bgSem <- struct{}{}:
		e.bgWg.Add(1)
		e.bgMu.Unlock()
		go e.asyncRefill(req)
	default:
		e.bgMu.Unlock()
		e.cache.ClearRefilling(req.Key)
	}
}

func (e *Engine) asyncRefill(req core.Request) {
	defer e.bgWg.Done()
	defer func() { <-e.bgSem }()

	ctx, cancel := context.WithTimeout(e.bgCtx, asyncRefillBudget)
	defer cancel()

	if !e.breaker.Allow() {
		e.cache.ClearRefilling(req.Key)
		return
	}

	batchSize := req.BatchSize
	if batchSize <= 0 {
		batchSize = 20
	}
	if req.Capacity > 0 && batchSize > req.Capacity {
		batchSize = req.Capacity
	}

	ttl := computeTTL(req.Capacity, req.RefillRate)

	lease, err := e.store.AcquireLease(ctx, req.Key, 0, batchSize, req.Capacity, req.RefillRate, ttl)
	if err != nil {
		if errors.Is(err, context.Canceled) {
			e.breaker.ReleaseCanary()
		} else {
			e.breaker.RecordFailure()
		}
		e.cache.ClearRefilling(req.Key)
		return
	}

	e.breaker.RecordSuccess()
	e.clearFallbackBuckets()
	if lease.GrantedTokens > 0 {
		e.cache.ReplenishBatchWithRemote(req.Key, lease.GrantedTokens, lease.Remaining, ttl)
	} else {
		e.cache.ClearRefilling(req.Key)
	}
}

func (e *Engine) clearFallbackBuckets() {
	e.fallbackMu.Lock()
	if len(e.fallbackBuckets) > 0 {
		clear(e.fallbackBuckets)
	}
	e.fallbackMu.Unlock()
}

func (e *Engine) getOrCreateFallbackBucket(req core.Request) *tokenbucket.Bucket {
	e.fallbackMu.Lock()
	defer e.fallbackMu.Unlock()

	if entry, ok := e.fallbackBuckets[req.Key]; ok && entry.capacity == req.Capacity && entry.refillRate == req.RefillRate {
		return entry.bucket
	}
	if len(e.fallbackBuckets) >= maxFallbackBuckets {
		e.fallbackBuckets = make(map[string]fallbackEntry)
	}
	b := tokenbucket.NewBucket(req.Capacity, req.RefillRate, e.clock)
	e.fallbackBuckets[req.Key] = fallbackEntry{
		bucket:     b,
		capacity:   req.Capacity,
		refillRate: req.RefillRate,
	}
	return b
}

func (e *Engine) handleFallback(ctx context.Context, req core.Request, reason string) (core.Decision, error) {
	spanCtx, span := telemetry.Tracer().Start(ctx, "ratelimit.fallback")
	defer span.End()

	var decision core.Decision
	if req.Criticality == core.CriticalityStandard {
		if req.Capacity > 0 {
			bucket := e.getOrCreateFallbackBucket(req)
			allowed, remaining, resetAfter := bucket.Take(req.Cost)
			if !allowed {
				decision = core.Decision{
					Allowed:    false,
					Remaining:  remaining,
					ResetAfter: resetAfter,
					TierUsed:   core.TierFallback,
					Reason:     "FAIL_OPEN_LOCAL_CAP_EXCEEDED: " + reason,
				}
			} else {
				decision = core.Decision{
					Allowed:    true,
					Remaining:  remaining,
					ResetAfter: 0,
					TierUsed:   core.TierFallback,
					Reason:     "FAIL_OPEN_DEGRADED: " + reason,
				}
			}
		} else {
			decision = core.Decision{
				Allowed:    true,
				Remaining:  0,
				ResetAfter: 0,
				TierUsed:   core.TierFallback,
				Reason:     "FAIL_OPEN_DEGRADED: " + reason,
			}
		}
	} else {
		decision = core.Decision{
			Allowed:    false,
			Remaining:  0,
			ResetAfter: 5 * time.Second,
			TierUsed:   core.TierFallback,
			Reason:     "FAIL_CLOSED_CRITICAL_BLOCKED: " + reason,
		}
	}

	span.SetAttributes(
		attribute.String("ratelimit.criticality", string(req.Criticality)),
		attribute.String("ratelimit.reason", decision.Reason),
		attribute.Bool("ratelimit.allowed", decision.Allowed),
	)
	if e.logger != nil {
		attrs := append(telemetry.TraceFields(spanCtx),
			"key", req.Key,
			"criticality", string(req.Criticality),
			"allowed", decision.Allowed,
			"tier", string(decision.TierUsed),
			"reason", decision.Reason,
			"breaker_state", string(e.breaker.State()),
		)
		e.logger.WarnContext(spanCtx, "rate limiter fallback triggered", attrs...)
	}

	return decision, nil
}
