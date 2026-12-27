// Package service — бизнес-логика лимитирования: алгоритм, конфигурация,
// формирование решения.
package service

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/gasonger0/distributed-rate-limiter/internal/config"
	"github.com/gasonger0/distributed-rate-limiter/internal/observability"
	"github.com/gasonger0/distributed-rate-limiter/internal/repository"
)

// opTimeout — дедлайн на каждый вызов Redis: недоступный Redis не должен
// задерживать проверку дольше этого времени (fail-open срабатывает быстро).
const opTimeout = 200 * time.Millisecond

// Доменные ошибки; transport маппит их в gRPC-статусы.
var (
	ErrKeyNotFound      = errors.New("rate limit config not found for key")
	ErrRedisUnavailable = errors.New("redis unavailable")
)

// Decision — доменное решение по запросу.
type Decision struct {
	Allowed    bool
	Limit      int64
	Remaining  int64
	RetryAfter time.Duration
}

// Service — оркестрация: применение алгоритма лимитирования и работа
// с конфигурацией.
type Service struct {
	repo    repository.Limiter
	store   *config.Store
	metrics *observability.Metrics
	log     *slog.Logger
}

// New собирает сервис.
func New(repo repository.Limiter, store *config.Store, m *observability.Metrics, log *slog.Logger) *Service {
	return &Service{repo: repo, store: store, metrics: m, log: log}
}

// Check принимает решение allow/deny по ключу и атомарно потребляет
// токен. При недоступном Redis — fail-open: трафик пропускается без
// ограничений, чтобы не ронять защищаемые сервисы; Limit/Remaining в
// ответе — 0 («неизвестно»).
func (s *Service) Check(ctx context.Context, tenantID int32, route string) (Decision, error) {
	key := config.LimitKey{TenantID: tenantID, Route: route}
	lc, ok := s.store.Get(key)
	if !ok {
		return Decision{}, ErrKeyNotFound
	}
	ctx, cancel := context.WithTimeout(ctx, opTimeout)
	defer cancel()
	res, err := s.repo.Allow(ctx, key, lc.Requests, lc.Window)
	if err != nil {
		s.metrics.RedisErrorsTotal.Inc()
		s.log.Warn("redis unavailable, fail-open", "tenant_id", tenantID, "route", route, "error", err)
		return Decision{Allowed: true}, nil
	}
	return Decision{
		Allowed:    res.Allowed,
		Limit:      lc.Requests,
		Remaining:  res.Remaining,
		RetryAfter: res.RetryAfter,
	}, nil
}

// UpdateLimits меняет лимит по ключу без перезапуска. Сначала пишет в
// Redis (источник правды, переживает рестарт), затем — в память. При
// недоступном Redis обновление отклоняется: память не должна разойтись
// с Redis.
func (s *Service) UpdateLimits(ctx context.Context, tenantID int32, route string, requests int64, window time.Duration) (config.LimitConfig, error) {
	key := config.LimitKey{TenantID: tenantID, Route: route}
	lc := config.LimitConfig{Requests: requests, Window: window}
	ctx, cancel := context.WithTimeout(ctx, opTimeout)
	defer cancel()
	if err := s.repo.SetConfig(ctx, key, lc); err != nil {
		s.metrics.RedisErrorsTotal.Inc()
		s.log.Error("redis unavailable, limit update rejected", "tenant_id", tenantID, "route", route, "error", err)
		return config.LimitConfig{}, ErrRedisUnavailable
	}
	s.store.Set(key, lc)
	s.metrics.ConfigUpdatesTotal.Inc()
	s.metrics.ConfigKeys.Set(float64(len(s.store.Snapshot())))
	s.log.Info("limit updated", "tenant_id", tenantID, "route", route, "requests", requests, "window", window)
	return lc, nil
}
