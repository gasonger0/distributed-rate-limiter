package grpc

import (
	"log/slog"

	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"

	ratelimiterv1 "github.com/gasonger0/distributed-rate-limiter/api"
	"github.com/gasonger0/distributed-rate-limiter/internal/observability"
	"github.com/gasonger0/distributed-rate-limiter/internal/service"
	"github.com/gasonger0/distributed-rate-limiter/internal/transport/grpc/interceptors"
)

// NewServer собирает gRPC-сервер: сервис лимитера, health, интерсепторы.
// Возвращает health-сервер — вызывающая сторона обновляет его статус
// по доступности Redis.
func NewServer(svc *service.Service, m *observability.Metrics, log *slog.Logger) (*grpc.Server, *health.Server) {
	srv := grpc.NewServer(
		grpc.ChainUnaryInterceptor(
			interceptors.Logging(log),
			interceptors.Metrics(m),
		),
	)
	ratelimiterv1.RegisterRateLimiterServiceServer(srv, NewHandler(svc))
	reflection.Register(srv)

	healthSrv := health.NewServer()
	healthSrv.SetServingStatus("", grpc_health_v1.HealthCheckResponse_SERVING)
	healthSrv.SetServingStatus(ratelimiterv1.RateLimiterService_ServiceDesc.ServiceName, grpc_health_v1.HealthCheckResponse_SERVING)
	grpc_health_v1.RegisterHealthServer(srv, healthSrv)
	return srv, healthSrv
}
