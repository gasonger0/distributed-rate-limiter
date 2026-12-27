// Точка входа: сборка зависимостей и запуск. Бизнес-логики здесь нет.
package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"

	"github.com/gasonger0/distributed-rate-limiter/internal/config"
	"github.com/gasonger0/distributed-rate-limiter/internal/observability"
	redisrepo "github.com/gasonger0/distributed-rate-limiter/internal/repository/redis"
	"github.com/gasonger0/distributed-rate-limiter/internal/service"
	transportgrpc "github.com/gasonger0/distributed-rate-limiter/internal/transport/grpc"
)

func main() {
	if err := run(); err != nil {
		slog.Error("fatal", "error", err)
		os.Exit(1)
	}
}

func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	cfgPath := os.Getenv("CONFIG_PATH")
	if cfgPath == "" {
		cfgPath = "configs/config.yaml"
	}
	cfg, err := config.Load(cfgPath)
	if err != nil {
		return err
	}

	log := observability.NewLogger(os.Getenv("LOG_LEVEL"))
	metrics := observability.NewMetrics()
	store := config.NewStore(cfg)
	repo := redisrepo.New(cfg.Redis.Addr, cfg.Redis.Password, cfg.Redis.DB)

	// Конфигурация лимитов: Redis — источник правды (переживает рестарт),
	// YAML — seed. При недоступном Redis стартуем на YAML в fail-open.
	if err := loadLimitsFromRedis(ctx, repo, store, log); err != nil {
		log.Warn("limits from redis not loaded, using file config", "error", err)
	}
	metrics.ConfigKeys.Set(float64(len(store.Snapshot())))

	svc := service.New(repo, store, metrics, log)
	grpcSrv, healthSrv := transportgrpc.NewServer(svc, metrics, log)

	lis, err := net.Listen("tcp", cfg.Server.GRPCAddr)
	if err != nil {
		return err
	}
	go func() {
		log.Info("grpc server listening", "addr", cfg.Server.GRPCAddr)
		if err := grpcSrv.Serve(lis); err != nil {
			log.Error("grpc server stopped", "error", err)
		}
	}()

	httpSrv := &http.Server{
		Addr:              cfg.Server.MetricsAddr,
		Handler:           metricsHandler(metrics),
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		log.Info("metrics server listening", "addr", cfg.Server.MetricsAddr)
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("metrics server stopped", "error", err)
		}
	}()

	// Health отражает доступность Redis.
	go watchRedis(ctx, repo, healthSrv, log)

	<-ctx.Done()
	log.Info("shutting down")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	grpcSrv.GracefulStop()
	_ = httpSrv.Shutdown(shutdownCtx)
	_ = repo.Close()
	return nil
}

// loadLimitsFromRedis применяет сохранённые в Redis лимиты поверх YAML-seed.
func loadLimitsFromRedis(ctx context.Context, repo *redisrepo.Limiter, store *config.Store, log *slog.Logger) error {
	loadCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	loaded, err := repo.LoadConfigs(loadCtx)
	if err != nil {
		return err
	}
	if err := config.ValidateLimits(loaded); err != nil {
		return err
	}
	for key, lc := range loaded {
		store.Set(key, lc)
	}
	log.Info("limits loaded from redis", "keys", len(loaded))
	return nil
}

// watchRedis обновляет gRPC health по доступности Redis.
func watchRedis(ctx context.Context, repo *redisrepo.Limiter, healthSrv *health.Server, log *slog.Logger) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		pingCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		err := repo.Ping(pingCtx)
		cancel()
		status := grpc_health_v1.HealthCheckResponse_SERVING
		if err != nil {
			status = grpc_health_v1.HealthCheckResponse_NOT_SERVING
		}
		healthSrv.SetServingStatus("", status)
		healthSrv.SetServingStatus("ratelimiter.v1.RateLimiterService", status)
		log.Debug("health status updated", "serving", status == grpc_health_v1.HealthCheckResponse_SERVING)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func metricsHandler(metrics *observability.Metrics) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(metrics.Registry(), promhttp.HandlerOpts{}))
	return mux
}
