package http

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"

	"github.com/RAgredaIpar/distributed-rate-limiter/internal/core"
	"github.com/RAgredaIpar/distributed-rate-limiter/internal/telemetry"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

// CheckRequestPayload represents the JSON request body for the /v1/check endpoint.
type CheckRequestPayload struct {
	Key         string  `json:"key"`
	Cost        int64   `json:"cost"`
	Capacity    int64   `json:"capacity"`
	RefillRate  float64 `json:"refillRate"`
	BatchSize   int64   `json:"batchSize"`
	Criticality string  `json:"criticality"`
}

// NewGatewayHandler initializes and returns an HTTP handler configured with
// health checks, default Prometheus metrics, and the rate limiter verification endpoint.
func NewGatewayHandler(limiter core.Limiter) http.Handler {
	return NewGatewayHandlerWithGatherer(limiter, prometheus.DefaultGatherer)
}

// NewGatewayHandlerWithGatherer initializes an HTTP gateway exposing /metrics from the provided gatherer.
func NewGatewayHandlerWithGatherer(limiter core.Limiter, gatherer prometheus.Gatherer) http.Handler {
	mux := http.NewServeMux()

	if gatherer == nil {
		gatherer = prometheus.DefaultGatherer
	}
	mux.Handle("/metrics", promhttp.HandlerFor(gatherer, promhttp.HandlerOpts{}))

	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("OK"))
	})

	mux.HandleFunc("/v1/check", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
			return
		}

		r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
		dec := json.NewDecoder(r.Body)
		dec.DisallowUnknownFields()
		var payload CheckRequestPayload
		if err := dec.Decode(&payload); err != nil {
			var maxBytesErr *http.MaxBytesError
			if errors.As(err, &maxBytesErr) {
				http.Error(w, "Request Entity Too Large", http.StatusRequestEntityTooLarge)
				return
			}
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if err := dec.Decode(&struct{}{}); err != io.EOF {
			http.Error(w, "unexpected trailing JSON data", http.StatusBadRequest)
			return
		}

		crit := core.CriticalityStandard
		if strings.EqualFold(payload.Criticality, string(core.CriticalityCritical)) {
			crit = core.CriticalityCritical
		}

		ctx := otel.GetTextMapPropagator().Extract(r.Context(), propagation.HeaderCarrier(r.Header))
		ctx, span := telemetry.Tracer().Start(ctx, "POST /v1/check", trace.WithSpanKind(trace.SpanKindServer))
		defer span.End()

		decision, err := limiter.Allow(ctx, core.Request{
			Key:         payload.Key,
			Cost:        payload.Cost,
			Capacity:    payload.Capacity,
			RefillRate:  payload.RefillRate,
			BatchSize:   payload.BatchSize,
			Criticality: crit,
		})
		if err != nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
			if errors.Is(err, core.ErrInvalidRequest) {
				span.SetAttributes(attribute.Int("http.response.status_code", http.StatusBadRequest))
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			span.SetAttributes(attribute.Int("http.response.status_code", http.StatusInternalServerError))
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}

		statusCode := http.StatusOK
		if !decision.Allowed {
			statusCode = http.StatusTooManyRequests
		}
		span.SetAttributes(
			attribute.String("ratelimit.tier", string(decision.TierUsed)),
			attribute.Bool("ratelimit.allowed", decision.Allowed),
			attribute.String("ratelimit.criticality", string(crit)),
			attribute.Int("http.response.status_code", statusCode),
		)

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(statusCode)

		_ = json.NewEncoder(w).Encode(decision)
	})

	return mux
}
