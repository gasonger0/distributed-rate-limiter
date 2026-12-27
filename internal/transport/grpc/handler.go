// Package grpc — транспортный слой: валидация входа, маппинг ошибок
// в gRPC-статусы. Бизнес-логики здесь нет.
package grpc

import (
	"context"
	"errors"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"

	ratelimiterv1 "github.com/gasonger0/distributed-rate-limiter/api"
	"github.com/gasonger0/distributed-rate-limiter/internal/service"
)

// Handler — реализация сгенерированного gRPC-сервиса.
type Handler struct {
	ratelimiterv1.UnimplementedRateLimiterServiceServer
	svc *service.Service
}

// NewHandler собирает handler.
func NewHandler(svc *service.Service) *Handler { return &Handler{svc: svc} }

// Check валидирует вход, вызывает сервис и маппит ошибки в статусы.
func (h *Handler) Check(ctx context.Context, req *ratelimiterv1.CheckRequest) (*ratelimiterv1.CheckResponse, error) {
	if req.TenantId <= 0 || req.Route == "" {
		return nil, status.Error(codes.InvalidArgument, "tenant_id must be > 0 and route non-empty")
	}
	dec, err := h.svc.Check(ctx, req.TenantId, req.Route)
	if err != nil {
		return nil, mapError(err)
	}
	return &ratelimiterv1.CheckResponse{
		Decision:   decisionToProto(dec.Allowed),
		Limit:      dec.Limit,
		Remaining:  dec.Remaining,
		RetryAfter: durationpb.New(dec.RetryAfter),
	}, nil
}

// UpdateLimits валидирует вход и применяет новый лимит.
func (h *Handler) UpdateLimits(ctx context.Context, req *ratelimiterv1.UpdateLimitsRequest) (*ratelimiterv1.UpdateLimitsResponse, error) {
	if req.TenantId <= 0 || req.Route == "" {
		return nil, status.Error(codes.InvalidArgument, "tenant_id must be > 0 and route non-empty")
	}
	cfg := req.GetConfig()
	if cfg == nil || cfg.Requests <= 0 {
		return nil, status.Error(codes.InvalidArgument, "config.requests must be >= 1")
	}
	if cfg.Window == nil || cfg.Window.AsDuration() < time.Second {
		return nil, status.Error(codes.InvalidArgument, "config.window must be >= 1s")
	}
	lc, err := h.svc.UpdateLimits(ctx, req.TenantId, req.Route, cfg.Requests, cfg.Window.AsDuration())
	if err != nil {
		return nil, mapError(err)
	}
	return &ratelimiterv1.UpdateLimitsResponse{
		Config: &ratelimiterv1.LimitConfig{
			Requests: lc.Requests,
			Window:   durationpb.New(lc.Window),
		},
	}, nil
}

// mapError переводит доменные ошибки в осмысленные gRPC-статусы.
func mapError(err error) error {
	switch {
	case errors.Is(err, service.ErrKeyNotFound):
		return status.Error(codes.NotFound, "no rate limit configured for this key; call UpdateLimits first")
	case errors.Is(err, service.ErrRedisUnavailable):
		return status.Error(codes.Unavailable, "redis unavailable, limit update rejected")
	default:
		return status.Error(codes.Internal, "internal error")
	}
}

func decisionToProto(allowed bool) ratelimiterv1.Decision {
	if allowed {
		return ratelimiterv1.Decision_DECISION_ALLOW
	}
	return ratelimiterv1.Decision_DECISION_DENY
}
