package interceptors

import (
	"context"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	ratelimiterv1 "github.com/gasonger0/distributed-rate-limiter/api"
	"github.com/gasonger0/distributed-rate-limiter/internal/observability"
)

// Вызов с ошибкой: resp == nil, интерсептор не должен падать.
func TestMetricsInterceptorOnError(t *testing.T) {
	m := observability.NewMetrics()
	i := Metrics(m)

	_, err := i(context.Background(),
		&ratelimiterv1.CheckRequest{TenantId: 1, Route: "/r"},
		&grpc.UnaryServerInfo{FullMethod: "/ratelimiter.v1.RateLimiterService/Check"},
		func(ctx context.Context, req any) (any, error) {
			return nil, status.Error(codes.InvalidArgument, "bad")
		})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("err = %v", err)
	}
}

func TestMetricsInterceptorOnResponse(t *testing.T) {
	m := observability.NewMetrics()
	i := Metrics(m)

	resp, err := i(context.Background(),
		&ratelimiterv1.CheckRequest{TenantId: 1, Route: "/r"},
		&grpc.UnaryServerInfo{FullMethod: "/ratelimiter.v1.RateLimiterService/Check"},
		func(ctx context.Context, req any) (any, error) {
			return &ratelimiterv1.CheckResponse{Decision: ratelimiterv1.Decision_DECISION_ALLOW}, nil
		})
	if err != nil || resp == nil {
		t.Fatalf("resp = %v, err = %v", resp, err)
	}
}
