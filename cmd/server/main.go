package main

import (
	"context"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/RAgredaIpar/distributed-rate-limiter/internal/circuitbreaker"
	"github.com/RAgredaIpar/distributed-rate-limiter/internal/core"
	"github.com/RAgredaIpar/distributed-rate-limiter/internal/limiter"
	servergrpc "github.com/RAgredaIpar/distributed-rate-limiter/internal/server/grpc"
	serverhttp "github.com/RAgredaIpar/distributed-rate-limiter/internal/server/http"
	redisstore "github.com/RAgredaIpar/distributed-rate-limiter/internal/storage/redis"
	"github.com/RAgredaIpar/distributed-rate-limiter/internal/telemetry"
	ratelimitv1 "github.com/RAgredaIpar/distributed-rate-limiter/proto/ratelimit/v1"
	goredis "github.com/redis/go-redis/v9"
	"google.golang.org/grpc"
)

func parseRedisAddrs(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return []string{"localhost:6379"}
	}
	parts := strings.Split(raw, ",")
	addrs := make([]string, 0, len(parts))
	for _, p := range parts {
		if trimmed := strings.TrimSpace(p); trimmed != "" {
			addrs = append(addrs, trimmed)
		}
	}
	if len(addrs) == 0 {
		return []string{"localhost:6379"}
	}
	return addrs
}

func main() {
	logger := telemetry.NewLogger(os.Getenv("LOG_LEVEL"))

	redisAddrs := parseRedisAddrs(os.Getenv("REDIS_ADDR"))
	redisPassword := os.Getenv("REDIS_PASSWORD")
	httpPort := os.Getenv("HTTP_PORT")
	if httpPort == "" {
		httpPort = "8080"
	}
	grpcPort := os.Getenv("GRPC_PORT")
	if grpcPort == "" {
		grpcPort = "9090"
	}

	shutdownTracing, err := telemetry.InitTracing(context.Background())
	if err != nil {
		logger.Warn("failed to initialize OpenTelemetry tracing; continuing without OTLP export", "error", err.Error())
		shutdownTracing = func(context.Context) error { return nil }
	}

	redisClient := goredis.NewUniversalClient(&goredis.UniversalOptions{
		Addrs:        redisAddrs,
		Password:     redisPassword,
		DialTimeout:  500 * time.Millisecond,
		ReadTimeout:  250 * time.Millisecond,
		WriteTimeout: 250 * time.Millisecond,
		MaxRetries:   -1,
	})
	store := redisstore.NewRedisStore(redisClient)

	clock := core.NewSystemClock()
	cache := limiter.NewShardedCache(64, clock)
	janitorCtx, janitorCancel := context.WithCancel(context.Background())
	janitorDone := cache.StartJanitor(janitorCtx, 30*time.Second)

	breaker := circuitbreaker.NewCircuitBreaker(circuitbreaker.BreakerConfig{
		FailureThreshold: 5,
		CooldownDuration: 5 * time.Second,
	}, clock)

	metrics := telemetry.NewMetricsCollector()
	engine := limiter.NewEngine(cache, store, breaker, clock).WithMetrics(metrics).WithLogger(logger)

	httpServer := &http.Server{
		Addr:              ":" + httpPort,
		Handler:           serverhttp.NewGatewayHandler(engine),
		ReadHeaderTimeout: 3 * time.Second,
		ReadTimeout:       5 * time.Second,
		WriteTimeout:      10 * time.Second,
	}

	grpcLis, err := net.Listen("tcp", ":"+grpcPort)
	if err != nil {
		logger.Error("failed to listen on gRPC port", "port", grpcPort, "error", err.Error())
		os.Exit(1)
	}
	grpcServer := grpc.NewServer()
	ratelimitv1.RegisterRateLimiterServer(grpcServer, servergrpc.NewHandler(engine))

	go func() {
		logger.Info("rate limiter HTTP server listening", "port", httpPort)
		if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Error("HTTP server error", "error", err.Error())
			os.Exit(1)
		}
	}()

	go func() {
		logger.Info("rate limiter gRPC server listening", "port", grpcPort)
		if err := grpcServer.Serve(grpcLis); err != nil {
			logger.Error("gRPC server error", "error", err.Error())
			os.Exit(1)
		}
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := httpServer.Shutdown(ctx); err != nil {
		logger.Error("HTTP server shutdown error", "error", err.Error())
	}
	grpcDone := make(chan struct{})
	go func() {
		defer close(grpcDone)
		grpcServer.GracefulStop()
	}()
	select {
	case <-grpcDone:
	case <-ctx.Done():
		logger.Warn("gRPC graceful stop timed out; forcing stop")
		grpcServer.Stop()
		<-grpcDone
	}
	janitorCancel()
	<-janitorDone
	engine.Close()
	if err := redisClient.Close(); err != nil {
		logger.Error("Redis client close error", "error", err.Error())
	}
	if err := shutdownTracing(ctx); err != nil {
		logger.Error("OpenTelemetry tracing shutdown error", "error", err.Error())
	}
	logger.Info("server gracefully stopped")
}
