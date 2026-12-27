//go:build integration

// Интеграционные тесты с реальным Redis (make test поднимает его через docker compose).
package redis

import (
	"context"
	"fmt"
	"os"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/gasonger0/distributed-rate-limiter/internal/config"
)

func redisAddr() string {
	if a := os.Getenv("REDIS_ADDR"); a != "" {
		return a
	}
	return "localhost:6379"
}

func newTestLimiter(t testing.TB) *Limiter {
	t.Helper()
	// db 1 — изоляция тестов от рабочей БД сервиса (не пачкаем rl:config).
	l := New(redisAddr(), "", 1)
	t.Cleanup(func() { _ = l.Close() })
	if err := l.Ping(context.Background()); err != nil {
		t.Fatalf("redis %s unreachable: %v", redisAddr(), err)
	}
	return l
}

// uniqueKey изолирует тест от состояния предыдущих запусков.
func uniqueKey(t testing.TB) config.LimitKey {
	t.Helper()
	return config.LimitKey{TenantID: 1, Route: fmt.Sprintf("/t-%d", time.Now().UnixNano())}
}

func TestAllowConsumesTokenUntilLimit(t *testing.T) {
	l := newTestLimiter(t)
	ctx := context.Background()
	key := uniqueKey(t)
	const limit = 3

	for i := 1; i <= limit; i++ {
		res, err := l.Allow(ctx, key, limit, time.Second)
		if err != nil {
			t.Fatalf("Allow() #%d error = %v", i, err)
		}
		if !res.Allowed {
			t.Fatalf("Allow() #%d = denied, want allow", i)
		}
		if res.Remaining != limit-int64(i) {
			t.Fatalf("Allow() #%d remaining = %d, want %d", i, res.Remaining, limit-int64(i))
		}
		if res.RetryAfter <= 0 || res.RetryAfter > time.Second {
			t.Fatalf("Allow() #%d retry_after = %v, want in (0, 1s]", i, res.RetryAfter)
		}
	}

	res, err := l.Allow(ctx, key, limit, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if res.Allowed {
		t.Fatal("Allow() #4 = allow, want deny at limit")
	}
	if res.Remaining != 0 {
		t.Fatalf("denied remaining = %d, want 0", res.Remaining)
	}
	if res.RetryAfter <= 0 || res.RetryAfter > time.Second {
		t.Fatalf("denied retry_after = %v, want in (0, 1s]", res.RetryAfter)
	}
}

func TestWindowSlides(t *testing.T) {
	l := newTestLimiter(t)
	ctx := context.Background()
	key := uniqueKey(t)

	if res, err := l.Allow(ctx, key, 1, time.Second); err != nil || !res.Allowed {
		t.Fatalf("first Allow() = %+v, %v, want allow", res, err)
	}
	if res, err := l.Allow(ctx, key, 1, time.Second); err != nil || res.Allowed {
		t.Fatalf("second Allow() = %+v, %v, want deny", res, err)
	}

	time.Sleep(1100 * time.Millisecond)

	if res, err := l.Allow(ctx, key, 1, time.Second); err != nil || !res.Allowed {
		t.Fatalf("Allow() after window slide = %+v, %v, want allow", res, err)
	}
}

func TestConcurrentAllowNeverExceedsLimit(t *testing.T) {
	const limit = 50
	const callers = 200

	l := newTestLimiter(t)
	ctx := context.Background()
	key := uniqueKey(t)

	var mu sync.Mutex
	allowed, denied := 0, 0
	var wg sync.WaitGroup
	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			res, err := l.Allow(ctx, key, limit, time.Second)
			if err != nil {
				t.Errorf("Allow() error = %v", err)
				return
			}
			mu.Lock()
			defer mu.Unlock()
			if res.Allowed {
				allowed++
			} else {
				denied++
			}
		}()
	}
	wg.Wait()

	if allowed != limit {
		t.Fatalf("allowed = %d, want exactly %d (no over-admit, no lost tokens)", allowed, limit)
	}
	if allowed+denied != callers {
		t.Fatalf("allowed+denied = %d, want %d (every call gets a decision)", allowed+denied, callers)
	}
}

func TestConfigRoundtrip(t *testing.T) {
	l := newTestLimiter(t)
	ctx := context.Background()
	k1 := uniqueKey(t)
	k2 := uniqueKey(t)

	cfg1 := config.LimitConfig{Requests: 10, Window: time.Second}
	cfg2 := config.LimitConfig{Requests: 20, Window: time.Minute}
	if err := l.SetConfig(ctx, k1, cfg1); err != nil {
		t.Fatalf("SetConfig(k1) error = %v", err)
	}
	if err := l.SetConfig(ctx, k2, cfg2); err != nil {
		t.Fatalf("SetConfig(k2) error = %v", err)
	}

	got, err := l.LoadConfigs(ctx)
	if err != nil {
		t.Fatalf("LoadConfigs() error = %v", err)
	}
	if len(got) < 2 {
		t.Fatalf("LoadConfigs() = %d entries, want >= 2", len(got))
	}
	if got[k1] != cfg1 || got[k2] != cfg2 {
		t.Fatalf("LoadConfigs() = %+v, want k1=%+v k2=%+v", got, cfg1, cfg2)
	}

	// Перезапись лимита.
	cfg1.Requests = 33
	if err := l.SetConfig(ctx, k1, cfg1); err != nil {
		t.Fatal(err)
	}
	if got, _ := l.LoadConfigs(ctx); got[k1].Requests != 33 {
		t.Fatalf("after overwrite requests = %d, want 33", got[k1].Requests)
	}
}

func TestP99LatencyUnder5ms(t *testing.T) {
	l := newTestLimiter(t)
	ctx := context.Background()
	key := uniqueKey(t)

	measure := func(goroutines, perGoroutine int) []time.Duration {
		durs := make([]time.Duration, 0, goroutines*perGoroutine)
		var mu sync.Mutex
		var wg sync.WaitGroup
		for g := 0; g < goroutines; g++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 0; i < perGoroutine; i++ {
					start := time.Now()
					_, err := l.Allow(ctx, key, 1<<30, time.Second)
					mu.Lock()
					durs = append(durs, time.Since(start))
					mu.Unlock()
					if err != nil {
						t.Errorf("Allow() error = %v", err)
						return
					}
				}
			}()
		}
		wg.Wait()
		sort.Slice(durs, func(i, j int) bool { return durs[i] < durs[j] })
		return durs
	}

	p99 := func(d []time.Duration) time.Duration {
		return d[int(float64(len(d))*0.99)]
	}

	for name, d := range map[string][]time.Duration{
		"sequential":             measure(1, 2000),
		"parallel(8 goroutines)": measure(8, 500),
	} {
		p := p99(d)
		t.Logf("%s: p50=%v p99=%v max=%v", name, d[len(d)/2], p, d[len(d)-1])
		if p > 5*time.Millisecond {
			t.Fatalf("%s p99 = %v, want < 5ms", name, p)
		}
	}
}

func BenchmarkCheck(b *testing.B) {
	l := New(redisAddr(), "", 1)
	defer l.Close()
	ctx := context.Background()
	key := uniqueKey(b)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := l.Allow(ctx, key, 1<<30, time.Second); err != nil {
			b.Fatal(err)
		}
	}
}
