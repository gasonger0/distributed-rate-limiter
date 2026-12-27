package grpc

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/durationpb"

	ratelimiterv1 "github.com/gasonger0/distributed-rate-limiter/api"
	"github.com/gasonger0/distributed-rate-limiter/internal/config"
	"github.com/gasonger0/distributed-rate-limiter/internal/observability"
	"github.com/gasonger0/distributed-rate-limiter/internal/repository"
	"github.com/gasonger0/distributed-rate-limiter/internal/service"
)

// fakeRepo — подмена Redis для тестов transport.
type fakeRepo struct {
	allowResult repository.AllowResult
	err         error
	configErr   error
	configs     map[config.LimitKey]config.LimitConfig
}

func (f *fakeRepo) Allow(context.Context, config.LimitKey, int64, time.Duration) (repository.AllowResult, error) {
	return f.allowResult, f.err
}

func (f *fakeRepo) SetConfig(_ context.Context, key config.LimitKey, lc config.LimitConfig) error {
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
func (f *fakeRepo) Close() error               { return nil }

func startTestServer(t *testing.T, limits map[config.LimitKey]config.LimitConfig, repo repository.Limiter) (ratelimiterv1.RateLimiterServiceClient, *observability.Metrics) {
	t.Helper()
	store := config.NewStore(&config.Config{Limits: limits})
	m := observability.NewMetrics()
	svc := service.New(repo, store, m, slog.New(slog.DiscardHandler))

	lis := bufconn.Listen(1024 * 1024)
	srv, _ := NewServer(svc, m, slog.New(slog.DiscardHandler))
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return lis.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return ratelimiterv1.NewRateLimiterServiceClient(conn), m
}

func TestCheckInvalidRequest(t *testing.T) {
	client, _ := startTestServer(t, nil, &fakeRepo{})

	cases := []*ratelimiterv1.CheckRequest{
		{TenantId: 0, Route: "/r"},
		{TenantId: 1, Route: ""},
	}
	for _, req := range cases {
		_, err := client.Check(context.Background(), req)
		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("Check(%+v) status = %v, want InvalidArgument", req, status.Code(err))
		}
	}
}

func TestCheckKeyNotFound(t *testing.T) {
	client, _ := startTestServer(t, nil, &fakeRepo{})

	_, err := client.Check(context.Background(), &ratelimiterv1.CheckRequest{TenantId: 1, Route: "/nope"})
	if status.Code(err) != codes.NotFound {
		t.Fatalf("Check() status = %v, want NotFound", status.Code(err))
	}
}

func TestCheckAllowEndToEnd(t *testing.T) {
	key := config.LimitKey{TenantID: 1, Route: "/api/users"}
	repo := &fakeRepo{allowResult: repository.AllowResult{Allowed: true, Remaining: 4, RetryAfter: 250 * time.Millisecond}}
	client, _ := startTestServer(t, map[config.LimitKey]config.LimitConfig{key: {Requests: 10, Window: time.Second}}, repo)

	resp, err := client.Check(context.Background(), &ratelimiterv1.CheckRequest{TenantId: 1, Route: "/api/users"})
	if err != nil {
		t.Fatalf("Check() error = %v", err)
	}
	if resp.Decision != ratelimiterv1.Decision_DECISION_ALLOW {
		t.Fatalf("decision = %v, want ALLOW", resp.Decision)
	}
	if resp.Limit != 10 || resp.Remaining != 4 || resp.RetryAfter.AsDuration() != 250*time.Millisecond {
		t.Fatalf("resp = %+v", resp)
	}
}

func TestCheckFailOpenReturnsAllow(t *testing.T) {
	key := config.LimitKey{TenantID: 2, Route: "/r"}
	repo := &fakeRepo{err: errors.New("connection refused")}
	client, _ := startTestServer(t, map[config.LimitKey]config.LimitConfig{key: {Requests: 5, Window: time.Second}}, repo)

	resp, err := client.Check(context.Background(), &ratelimiterv1.CheckRequest{TenantId: 2, Route: "/r"})
	if err != nil {
		t.Fatalf("Check() error = %v, want nil (fail-open)", err)
	}
	if resp.Decision != ratelimiterv1.Decision_DECISION_ALLOW || resp.Limit != 0 {
		t.Fatalf("resp = %+v, want ALLOW with limit=0 (unknown)", resp)
	}
}

func TestUpdateLimitsInvalid(t *testing.T) {
	client, _ := startTestServer(t, nil, &fakeRepo{})

	cases := []*ratelimiterv1.UpdateLimitsRequest{
		{TenantId: 0, Route: "/r", Config: &ratelimiterv1.LimitConfig{Requests: 5, Window: durationpb.New(time.Second)}},
		{TenantId: 1, Route: "", Config: &ratelimiterv1.LimitConfig{Requests: 5, Window: durationpb.New(time.Second)}},
		{TenantId: 1, Route: "/r", Config: nil},
		{TenantId: 1, Route: "/r", Config: &ratelimiterv1.LimitConfig{Requests: 0, Window: durationpb.New(time.Second)}},
		{TenantId: 1, Route: "/r", Config: &ratelimiterv1.LimitConfig{Requests: 5}},
		{TenantId: 1, Route: "/r", Config: &ratelimiterv1.LimitConfig{Requests: 5, Window: durationpb.New(500 * time.Millisecond)}},
	}
	for _, req := range cases {
		_, err := client.UpdateLimits(context.Background(), req)
		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("UpdateLimits(%+v) status = %v, want InvalidArgument", req, status.Code(err))
		}
	}
}

func TestUpdateLimitsRedisDown(t *testing.T) {
	client, _ := startTestServer(t, nil, &fakeRepo{configErr: errors.New("redis down")})

	_, err := client.UpdateLimits(context.Background(), &ratelimiterv1.UpdateLimitsRequest{
		TenantId: 1, Route: "/r",
		Config: &ratelimiterv1.LimitConfig{Requests: 5, Window: durationpb.New(time.Second)},
	})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("UpdateLimits() status = %v, want Unavailable", status.Code(err))
	}
}

func TestMetricsRecorded(t *testing.T) {
	key := config.LimitKey{TenantID: 3, Route: "/r"}
	repo := &fakeRepo{allowResult: repository.AllowResult{Allowed: false, Remaining: 0, RetryAfter: 300 * time.Millisecond}}
	client, m := startTestServer(t, map[config.LimitKey]config.LimitConfig{key: {Requests: 1, Window: time.Second}}, repo)

	if _, err := client.Check(context.Background(), &ratelimiterv1.CheckRequest{TenantId: 3, Route: "/r"}); err != nil {
		t.Fatal(err)
	}

	if v := testutil.ToFloat64(m.ChecksTotal.WithLabelValues("3", "DECISION_DENY")); v != 1 {
		t.Fatalf("checks_total{tenant=3,decision=DENY} = %v, want 1", v)
	}
	if n := testutil.CollectAndCount(m.CheckDuration); n != 1 {
		t.Fatalf("check_duration series = %v, want 1", n)
	}
}

func TestUpdateLimitsPersists(t *testing.T) {
	repo := &fakeRepo{}
	client, _ := startTestServer(t, nil, repo)

	resp, err := client.UpdateLimits(context.Background(), &ratelimiterv1.UpdateLimitsRequest{
		TenantId: 4, Route: "/new",
		Config: &ratelimiterv1.LimitConfig{Requests: 42, Window: durationpb.New(time.Minute)},
	})
	if err != nil {
		t.Fatalf("UpdateLimits() error = %v", err)
	}
	if resp.Config.Requests != 42 || resp.Config.Window.AsDuration() != time.Minute {
		t.Fatalf("resp = %+v", resp)
	}
	if len(repo.configs) != 1 {
		t.Fatalf("repo configs = %+v, want 1 persisted entry", repo.configs)
	}
}
