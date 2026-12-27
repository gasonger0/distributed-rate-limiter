package service

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/gasonger0/distributed-rate-limiter/internal/config"
	"github.com/gasonger0/distributed-rate-limiter/internal/observability"
	"github.com/gasonger0/distributed-rate-limiter/internal/repository"
)

// fakeRepo — подмена Redis для unit-тестов сервиса.
type fakeRepo struct {
	mu          sync.Mutex
	allowResult repository.AllowResult
	err         error
	allowKey    config.LimitKey
	allowCalls  int
	configs     map[config.LimitKey]config.LimitConfig
	configErr   error
}

func (f *fakeRepo) Allow(_ context.Context, key config.LimitKey, _ int64, _ time.Duration) (repository.AllowResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.allowKey = key
	f.allowCalls++
	return f.allowResult, f.err
}

func (f *fakeRepo) SetConfig(_ context.Context, key config.LimitKey, lc config.LimitConfig) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.configs == nil {
		f.configs = make(map[config.LimitKey]config.LimitConfig)
	}
	f.configs[key] = lc
	return f.configErr
}

func (f *fakeRepo) LoadConfigs(context.Context) (map[config.LimitKey]config.LimitConfig, error) {
	return nil, nil
}

func (f *fakeRepo) Ping(context.Context) error { return f.err }

func (f *fakeRepo) Close() error { return nil }

func newTestService(t *testing.T, repo repository.Limiter, limits map[config.LimitKey]config.LimitConfig) (*Service, *observability.Metrics) {
	t.Helper()
	store := config.NewStore(&config.Config{Limits: limits})
	m := observability.NewMetrics()
	s := New(repo, store, m, slog.New(slog.DiscardHandler))
	return s, m
}

func TestCheckAllow(t *testing.T) {
	key := config.LimitKey{TenantID: 1, Route: "/api/users"}
	repo := &fakeRepo{allowResult: repository.AllowResult{Allowed: true, Remaining: 4, RetryAfter: 300 * time.Millisecond}}
	s, _ := newTestService(t, repo, map[config.LimitKey]config.LimitConfig{key: {Requests: 10, Window: time.Second}})

	got, err := s.Check(context.Background(), key.TenantID, key.Route)
	if err != nil {
		t.Fatalf("Check() error = %v", err)
	}
	if !got.Allowed || got.Limit != 10 || got.Remaining != 4 || got.RetryAfter != 300*time.Millisecond {
		t.Fatalf("Check() = %+v", got)
	}
	if repo.allowKey != key || repo.allowCalls != 1 {
		t.Fatalf("repo called with %+v %d times, want %+v once", repo.allowKey, repo.allowCalls, key)
	}
}

func TestCheckDeny(t *testing.T) {
	key := config.LimitKey{TenantID: 2, Route: "/r"}
	repo := &fakeRepo{allowResult: repository.AllowResult{Allowed: false, Remaining: 0, RetryAfter: 500 * time.Millisecond}}
	s, _ := newTestService(t, repo, map[config.LimitKey]config.LimitConfig{key: {Requests: 1, Window: time.Second}})

	got, err := s.Check(context.Background(), key.TenantID, key.Route)
	if err != nil {
		t.Fatalf("Check() error = %v", err)
	}
	if got.Allowed || got.Limit != 1 || got.RetryAfter != 500*time.Millisecond {
		t.Fatalf("Check() = %+v", got)
	}
}

func TestCheckKeyNotFound(t *testing.T) {
	repo := &fakeRepo{}
	s, _ := newTestService(t, repo, nil)

	if _, err := s.Check(context.Background(), 1, "/missing"); !errors.Is(err, ErrKeyNotFound) {
		t.Fatalf("Check() error = %v, want ErrKeyNotFound", err)
	}
	if repo.allowCalls != 0 {
		t.Fatal("repo must not be called for unknown key")
	}
}

func TestCheckFailOpenOnRedisError(t *testing.T) {
	key := config.LimitKey{TenantID: 3, Route: "/r"}
	repo := &fakeRepo{err: errors.New("redis: connection refused")}
	s, m := newTestService(t, repo, map[config.LimitKey]config.LimitConfig{key: {Requests: 5, Window: time.Second}})

	got, err := s.Check(context.Background(), key.TenantID, key.Route)
	if err != nil {
		t.Fatalf("Check() error = %v, want nil (fail-open)", err)
	}
	if !got.Allowed {
		t.Fatal("Check() denied, want allow (fail-open)")
	}
	if v := testutil.ToFloat64(m.RedisErrorsTotal); v != 1 {
		t.Fatalf("redis_errors_total = %v, want 1", v)
	}
}

func TestUpdateLimitsPersistsToRepoAndStore(t *testing.T) {
	key := config.LimitKey{TenantID: 4, Route: "/new"}
	repo := &fakeRepo{}
	s, m := newTestService(t, repo, nil)

	lc, err := s.UpdateLimits(context.Background(), key.TenantID, key.Route, 42, time.Minute)
	if err != nil {
		t.Fatalf("UpdateLimits() error = %v", err)
	}
	if lc.Requests != 42 || lc.Window != time.Minute {
		t.Fatalf("UpdateLimits() = %+v", lc)
	}
	if got, ok := repo.configs[key]; !ok || got.Requests != 42 || got.Window != time.Minute {
		t.Fatalf("repo configs = %+v, want key persisted", repo.configs)
	}
	if got, ok := s.store.Get(key); !ok || got.Requests != 42 {
		t.Fatalf("store = %+v, %v, want updated", got, ok)
	}
	if v := testutil.ToFloat64(m.ConfigUpdatesTotal); v != 1 {
		t.Fatalf("config_updates_total = %v, want 1", v)
	}
}

func TestUpdateLimitsRedisDownDoesNotTouchStore(t *testing.T) {
	key := config.LimitKey{TenantID: 5, Route: "/r"}
	repo := &fakeRepo{configErr: errors.New("redis down")}
	s, m := newTestService(t, repo, nil)

	if _, err := s.UpdateLimits(context.Background(), key.TenantID, key.Route, 10, time.Second); !errors.Is(err, ErrRedisUnavailable) {
		t.Fatalf("UpdateLimits() error = %v, want ErrRedisUnavailable", err)
	}
	if _, ok := s.store.Get(key); ok {
		t.Fatal("store updated despite Redis failure — memory diverged from Redis")
	}
	if v := testutil.ToFloat64(m.RedisErrorsTotal); v != 1 {
		t.Fatalf("redis_errors_total = %v, want 1", v)
	}
}
