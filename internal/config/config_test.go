package config

import (
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func writeConfig(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestLoadValidConfig(t *testing.T) {
	path := writeConfig(t, `
server:
  grpc_addr: ":9090"
  metrics_addr: ":9091"
redis:
  addr: "localhost:6379"
limits:
  - tenant_id: 1
    route: "/api/users"
    requests: 100
    window: 1s
`)
	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load() error = %v, want nil", err)
	}
	if cfg.Server.GRPCAddr != ":9090" || cfg.Server.MetricsAddr != ":9091" {
		t.Errorf("server addrs = %+v", cfg.Server)
	}
	if cfg.Redis.Addr != "localhost:6379" {
		t.Errorf("redis addr = %q", cfg.Redis.Addr)
	}
	key := LimitKey{TenantID: 1, Route: "/api/users"}
	lc, ok := cfg.Limits[key]
	if !ok {
		t.Fatalf("limit for %+v not loaded", key)
	}
	if lc.Requests != 100 || lc.Window != time.Second {
		t.Errorf("limit = %+v, want requests=100 window=1s", lc)
	}
}

func TestLoadEmptyLimitsAllowed(t *testing.T) {
	// Лимиты можно заполнить позже через gRPC UpdateLimits.
	path := writeConfig(t, `
server:
  grpc_addr: ":9090"
  metrics_addr: ":9091"
redis:
  addr: "localhost:6379"
limits: []
`)
	if _, err := Load(path); err != nil {
		t.Fatalf("Load() error = %v, want nil", err)
	}
}

func TestLoadInvalidConfig(t *testing.T) {
	cases := map[string]string{
		"no server grpc_addr": `
server:
  metrics_addr: ":9091"
redis: {addr: "localhost:6379"}
`,
		"no redis addr": `
server: {grpc_addr: ":9090", metrics_addr: ":9091"}
redis: {}
`,
		"bad window": `
server: {grpc_addr: ":9090", metrics_addr: ":9091"}
redis: {addr: "localhost:6379"}
limits:
  - tenant_id: 1
    route: "/r"
    requests: 10
    window: 0s
`,
		"window not duration": `
server: {grpc_addr: ":9090", metrics_addr: ":9091"}
redis: {addr: "localhost:6379"}
limits:
  - tenant_id: 1
    route: "/r"
    requests: 10
    window: fast
`,
		"zero requests": `
server: {grpc_addr: ":9090", metrics_addr: ":9091"}
redis: {addr: "localhost:6379"}
limits:
  - tenant_id: 1
    route: "/r"
    requests: 0
    window: 1s
`,
		"empty route": `
server: {grpc_addr: ":9090", metrics_addr: ":9091"}
redis: {addr: "localhost:6379"}
limits:
  - tenant_id: 1
    route: ""
    requests: 10
    window: 1s
`,
		"bad tenant": `
server: {grpc_addr: ":9090", metrics_addr: ":9091"}
redis: {addr: "localhost:6379"}
limits:
  - tenant_id: 0
    route: "/r"
    requests: 10
    window: 1s
`,
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := Load(writeConfig(t, body))
			if err == nil {
				t.Fatal("Load() error = nil, want validation error")
			}
		})
	}
}

func TestLoadMissingFile(t *testing.T) {
	if _, err := Load(filepath.Join(t.TempDir(), "nope.yaml")); err == nil {
		t.Fatal("Load() error = nil for missing file")
	}
}

func TestEnvOverridesYAML(t *testing.T) {
	t.Setenv("REDIS_ADDR", "redis-override:6379")
	t.Setenv("GRPC_ADDR", ":9999")
	path := writeConfig(t, `
server:
  grpc_addr: ":9090"
  metrics_addr: ":9091"
redis:
  addr: "localhost:6379"
`)
	cfg, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Redis.Addr != "redis-override:6379" {
		t.Errorf("redis addr = %q, want env override", cfg.Redis.Addr)
	}
	if cfg.Server.GRPCAddr != ":9999" {
		t.Errorf("grpc addr = %q, want env override", cfg.Server.GRPCAddr)
	}
}

func TestStoreGetSet(t *testing.T) {
	s := NewStore(&Config{})
	key := LimitKey{TenantID: 7, Route: "/r"}
	if _, ok := s.Get(key); ok {
		t.Fatal("Get() on empty store returned ok")
	}
	s.Set(key, LimitConfig{Requests: 5, Window: 2 * time.Second})
	got, ok := s.Get(key)
	if !ok || got.Requests != 5 || got.Window != 2*time.Second {
		t.Fatalf("Get() = %+v, %v", got, ok)
	}
	s.Set(key, LimitConfig{Requests: 9, Window: time.Minute})
	if got, _ := s.Get(key); got.Requests != 9 {
		t.Fatalf("Set() did not overwrite: %+v", got)
	}
}

func TestStoreConcurrentAccess(t *testing.T) {
	s := NewStore(&Config{})
	key := LimitKey{TenantID: 1, Route: "/r"}
	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				s.Set(key, LimitConfig{Requests: int64(j), Window: time.Second})
				_, _ = s.Get(key)
				_ = s.Snapshot()
			}
		}()
	}
	wg.Wait()
}

func TestSnapshotIsCopy(t *testing.T) {
	s := NewStore(&Config{})
	key := LimitKey{TenantID: 1, Route: "/r"}
	s.Set(key, LimitConfig{Requests: 1, Window: time.Second})
	snap := s.Snapshot()
	s.Set(key, LimitConfig{Requests: 2, Window: time.Second})
	if snap[key].Requests != 1 {
		t.Fatal("Snapshot() aliases the live map")
	}
}
