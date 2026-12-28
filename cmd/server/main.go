package main

import (
	"context"
	"fmt"
	"log"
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
	redisAddrs := parseRedisAddrs(os.Getenv("REDIS_ADDR"))
	httpPort := os.Getenv("HTTP_PORT")
	if httpPort == "" {
		httpPort = "8080"
	}
	grpcPort := os.Getenv("GRPC_PORT")
	if grpcPort == "" {
		grpcPort = "9090"
	}

	redisClient := goredis.NewUniversalClient(&goredis.UniversalOptions{
		Addrs:        redisAddrs,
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
	engine := limiter.NewEngine(cache, store, breaker, clock).WithMetrics(metrics)

	httpServer := &http.Server{
		Addr:              ":" + httpPort,
		Handler:           serverhttp.NewGatewayHandler(engine),
		ReadHeaderTimeout: 3 * time.Second,
		ReadTimeout:       5 * time.Second,
		WriteTimeout:      10 * time.Second,
	}

	grpcLis, err := net.Listen("tcp", ":"+grpcPort)
	if err != nil {
		log.Fatalf("Failed to listen on gRPC port %s: %v", grpcPort, err)
	}
	grpcServer := grpc.NewServer()
	ratelimitv1.RegisterRateLimiterServer(grpcServer, servergrpc.NewHandler(engine))

	go func() {
		log.Printf("Rate Limiter HTTP Service listening on port %s", httpPort)
		if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("HTTP server error: %v", err)
		}
	}()

	go func() {
		log.Printf("Rate Limiter gRPC Service listening on port %s", grpcPort)
		if err := grpcServer.Serve(grpcLis); err != nil {
			log.Fatalf("gRPC server error: %v", err)
		}
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := httpServer.Shutdown(ctx); err != nil {
		log.Printf("HTTP server shutdown error: %v", err)
	}
	grpcDone := make(chan struct{})
	go func() {
		defer close(grpcDone)
		grpcServer.GracefulStop()
	}()
	select {
	case <-grpcDone:
	case <-ctx.Done():
		log.Printf("gRPC graceful stop timed out; forcing stop")
		grpcServer.Stop()
		<-grpcDone
	}
	janitorCancel()
	<-janitorDone
	engine.Close()
	if err := redisClient.Close(); err != nil {
		log.Printf("Redis client close error: %v", err)
	}
	fmt.Println("Server gracefully stopped.")
}
