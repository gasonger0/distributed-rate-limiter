package interceptors

import (
	"context"
	"strconv"
	"time"

	"google.golang.org/grpc"

	ratelimiterv1 "github.com/gasonger0/distributed-rate-limiter/api"
	"github.com/gasonger0/distributed-rate-limiter/internal/observability"
)

// Metrics — замер латентности Check и счётчики allow/deny по тенантам.
func Metrics(m *observability.Metrics) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		start := time.Now()
		resp, err := handler(ctx, req)
		if info.FullMethod == ratelimiterv1.RateLimiterService_Check_FullMethodName {
			m.CheckDuration.WithLabelValues(tenantOf(req)).Observe(time.Since(start).Seconds())
		}
		// cr != nil: при ошибке handler возвращает typed-nil *CheckResponse,
		// который проходит type assertion и падал бы на чтении поля.
		if cr, ok := resp.(*ratelimiterv1.CheckResponse); ok && cr != nil {
			m.ChecksTotal.WithLabelValues(tenantOf(req), cr.Decision.String()).Inc()
		}
		return resp, err
	}
}

func tenantOf(req any) string {
	switch r := req.(type) {
	case *ratelimiterv1.CheckRequest:
		return strconv.FormatInt(int64(r.TenantId), 10)
	case *ratelimiterv1.UpdateLimitsRequest:
		return strconv.FormatInt(int64(r.TenantId), 10)
	default:
		return "unknown"
	}
}
