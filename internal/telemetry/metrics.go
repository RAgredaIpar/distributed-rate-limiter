package telemetry

import (
	"strconv"
	"time"

	"github.com/RAgredaIpar/distributed-rate-limiter/internal/core"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

const (
	tierIdxLocal = iota
	tierIdxRemote
	tierIdxFallback
	tierIdxCount
)

const (
	stateIdxClosed = iota
	stateIdxOpen
	stateIdxHalfOpen
	stateIdxCount
)

// MetricsCollector manages Prometheus metrics instrumentation for rate limiter evaluations
// and remote circuit breaker states with pre-resolved handles for zero-allocation hot paths.
type MetricsCollector struct {
	requestsTotal *prometheus.CounterVec
	latency       *prometheus.HistogramVec
	breakerState  *prometheus.GaugeVec

	reqAllowed  [tierIdxCount]prometheus.Counter
	reqDenied   [tierIdxCount]prometheus.Counter
	latencyObs  [tierIdxCount]prometheus.Observer
	stateGauges [stateIdxCount]prometheus.Gauge
}

// NewMetricsCollector creates a MetricsCollector registered with the default Prometheus registerer.
func NewMetricsCollector() *MetricsCollector {
	return NewMetricsCollectorWithRegistry(prometheus.DefaultRegisterer)
}

// NewMetricsCollectorWithRegistry creates a MetricsCollector registered with the supplied registerer,
// facilitating isolated metric registries in testing environments.
func NewMetricsCollectorWithRegistry(reg prometheus.Registerer) *MetricsCollector {
	factory := promauto.With(reg)

	requestsTotal := factory.NewCounterVec(
		prometheus.CounterOpts{
			Name: "ratelimit_requests_total",
			Help: "Total number of rate limiter decisions classified by tier and result",
		},
		[]string{"tier", "allowed"},
	)
	latency := factory.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "ratelimit_latency_seconds",
			Help:    "Latency of rate limiter evaluation in seconds",
			Buckets: []float64{0.0001, 0.0005, 0.001, 0.002, 0.005, 0.01, 0.05, 0.1},
		},
		[]string{"tier"},
	)
	breakerState := factory.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "ratelimit_circuit_breaker_state",
			Help: "Current state of the Redis circuit breaker (1 if active, 0 otherwise)",
		},
		[]string{"state"},
	)

	m := &MetricsCollector{
		requestsTotal: requestsTotal,
		latency:       latency,
		breakerState:  breakerState,
	}

	tiers := [tierIdxCount]core.Tier{core.TierLocal, core.TierRemote, core.TierFallback}
	for i, tier := range tiers {
		ts := string(tier)
		m.reqAllowed[i] = requestsTotal.WithLabelValues(ts, "true")
		m.reqDenied[i] = requestsTotal.WithLabelValues(ts, "false")
		m.latencyObs[i] = latency.WithLabelValues(ts)
	}

	states := [stateIdxCount]core.BreakerState{core.StateClosed, core.StateOpen, core.StateHalfOpen}
	for i, state := range states {
		m.stateGauges[i] = breakerState.WithLabelValues(string(state))
	}

	return m
}

func tierIndex(tier core.Tier) int {
	switch tier {
	case core.TierLocal:
		return tierIdxLocal
	case core.TierRemote:
		return tierIdxRemote
	case core.TierFallback:
		return tierIdxFallback
	default:
		return -1
	}
}

func stateIndex(state core.BreakerState) int {
	switch state {
	case core.StateClosed:
		return stateIdxClosed
	case core.StateOpen:
		return stateIdxOpen
	case core.StateHalfOpen:
		return stateIdxHalfOpen
	default:
		return -1
	}
}

// ObserveDecision records decision count and execution latency for a rate-limiting evaluation.
func (m *MetricsCollector) ObserveDecision(tier core.Tier, allowed bool, duration time.Duration) {
	if idx := tierIndex(tier); idx >= 0 {
		if allowed {
			m.reqAllowed[idx].Inc()
		} else {
			m.reqDenied[idx].Inc()
		}
		m.latencyObs[idx].Observe(duration.Seconds())
		return
	}

	m.requestsTotal.WithLabelValues(string(tier), strconv.FormatBool(allowed)).Inc()
	m.latency.WithLabelValues(string(tier)).Observe(duration.Seconds())
}

// RecordCircuitState records the current active state of the circuit breaker.
// The active state is set to 1 while all other states are reset to 0.
func (m *MetricsCollector) RecordCircuitState(state core.BreakerState) {
	activeIdx := stateIndex(state)
	for i := 0; i < stateIdxCount; i++ {
		if i == activeIdx {
			m.stateGauges[i].Set(1)
		} else {
			m.stateGauges[i].Set(0)
		}
	}
}
