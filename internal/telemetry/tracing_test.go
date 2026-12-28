package telemetry

import (
	"context"
	"log/slog"
	"testing"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

func TestInitTracingNoOpWhenUnset(t *testing.T) {
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")

	shutdown, err := InitTracing(context.Background())
	if err != nil {
		t.Fatalf("expected nil error when OTLP endpoint is unset, got %v", err)
	}
	if shutdown == nil {
		t.Fatal("expected non-nil shutdown function")
	}
	if err := shutdown(context.Background()); err != nil {
		t.Fatalf("expected nil error from no-op shutdown, got %v", err)
	}
}

func TestTraceFields(t *testing.T) {
	if fields := TraceFields(context.Background()); len(fields) != 0 {
		t.Fatalf("expected empty fields for background context, got %v", fields)
	}

	recorder := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	defer func() { _ = tp.Shutdown(context.Background()) }()

	ctx, span := tp.Tracer("test").Start(context.Background(), "test-op")
	defer span.End()

	fields := TraceFields(ctx)
	if len(fields) != 4 {
		t.Fatalf("expected 4 elements (trace_id, val, span_id, val), got %v", fields)
	}
	if fields[0] != "trace_id" || fields[2] != "span_id" {
		t.Fatalf("unexpected field keys: %v", fields)
	}
	traceID, ok := fields[1].(string)
	if !ok || traceID == "" {
		t.Fatalf("expected non-empty trace_id string, got %#v", fields[1])
	}
	spanID, ok := fields[3].(string)
	if !ok || spanID == "" {
		t.Fatalf("expected non-empty span_id string, got %#v", fields[3])
	}
}

func TestNewLoggerLevels(t *testing.T) {
	tests := []struct {
		input string
		want  slog.Level
		check slog.Level
	}{
		{"debug", slog.LevelDebug, slog.LevelDebug},
		{"info", slog.LevelInfo, slog.LevelInfo},
		{"warn", slog.LevelWarn, slog.LevelWarn},
		{"warning", slog.LevelWarn, slog.LevelWarn},
		{"error", slog.LevelError, slog.LevelError},
		{"", slog.LevelInfo, slog.LevelInfo},
		{"unknown", slog.LevelInfo, slog.LevelInfo},
	}

	for _, tc := range tests {
		logger := NewLogger(tc.input)
		if !logger.Enabled(context.Background(), tc.check) {
			t.Fatalf("expected logger for %q to enable level %v", tc.input, tc.check)
		}
		if tc.want > slog.LevelDebug && logger.Enabled(context.Background(), tc.want-4) {
			t.Fatalf("expected logger for %q not to enable level %v", tc.input, tc.want-4)
		}
	}
}
