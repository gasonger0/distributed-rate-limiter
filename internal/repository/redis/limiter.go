package redis

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"github.com/gasonger0/distributed-rate-limiter/internal/config"
	"github.com/gasonger0/distributed-rate-limiter/internal/repository"
)

// configHash — Redis-хэш с персистентной конфигурацией лимитов
// (field "tenant:route", value "requests:window_ms").
const configHash = "rl:config"

// allowScript — sliding window log. Одна атомарная операция: чистка
// истёкших записей, подсчёт, добавление. Возвращает
// {allowed, remaining, retry_after_ms}.
var allowScript = goredis.NewScript(`
local now = tonumber(ARGV[1])
local window = tonumber(ARGV[2])
redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', now - window)
local count = redis.call('ZCARD', KEYS[1])
if count >= tonumber(ARGV[3]) then
  local retry = window
  local oldest = redis.call('ZRANGE', KEYS[1], 0, 0, 'WITHSCORES')
  if #oldest > 0 then
    retry = tonumber(oldest[2]) + window - now
  end
  return {0, 0, retry}
end
redis.call('ZADD', KEYS[1], now, ARGV[4])
redis.call('PEXPIRE', KEYS[1], window)
return {1, tonumber(ARGV[3]) - count - 1, window}
`)

// windowKey — ключ zset окна для (tenant, route).
func windowKey(key config.LimitKey) string {
	return fmt.Sprintf("rl:window:%d:%s", key.TenantID, key.Route)
}

// Allow атомарно потребляет один токен в sliding window по ключу.
func (l *Limiter) Allow(ctx context.Context, key config.LimitKey, limit int64, window time.Duration) (repository.AllowResult, error) {
	now := time.Now().UnixMilli()
	res, err := allowScript.Run(ctx, l.client, []string{windowKey(key)},
		now, window.Milliseconds(), limit, uniqueMember(now)).Int64Slice()
	if err != nil {
		return repository.AllowResult{}, err
	}
	return repository.AllowResult{
		Allowed:    res[0] == 1,
		Remaining:  res[1],
		RetryAfter: time.Duration(res[2]) * time.Millisecond,
	}, nil
}

// uniqueMember — уникальный элемент zset: два вызова в одну миллисекунду
// не должны слиться в одну запись.
func uniqueMember(nowMs int64) string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return strconv.FormatInt(nowMs, 10) + "-" + hex.EncodeToString(b[:])
}

// SetConfig сохраняет лимит по ключу в Redis.
func (l *Limiter) SetConfig(ctx context.Context, key config.LimitKey, lc config.LimitConfig) error {
	field := fmt.Sprintf("%d:%s", key.TenantID, key.Route)
	value := fmt.Sprintf("%d:%d", lc.Requests, lc.Window.Milliseconds())
	return l.client.HSet(ctx, configHash, field, value).Err()
}

// LoadConfigs загружает все сохранённые лимиты.
func (l *Limiter) LoadConfigs(ctx context.Context) (map[config.LimitKey]config.LimitConfig, error) {
	pairs, err := l.client.HGetAll(ctx, configHash).Result()
	if err != nil {
		return nil, err
	}
	out := make(map[config.LimitKey]config.LimitConfig, len(pairs))
	for field, value := range pairs {
		f := strings.SplitN(field, ":", 2)
		v := strings.SplitN(value, ":", 2)
		if len(f) != 2 || len(v) != 2 {
			return nil, fmt.Errorf("malformed config entry %s=%s", field, value)
		}
		tenant, err := strconv.ParseInt(f[0], 10, 32)
		if err != nil {
			return nil, fmt.Errorf("malformed config entry %s=%s: %w", field, value, err)
		}
		requests, err := strconv.ParseInt(v[0], 10, 64)
		if err != nil {
			return nil, fmt.Errorf("malformed config entry %s=%s: %w", field, value, err)
		}
		windowMs, err := strconv.ParseInt(v[1], 10, 64)
		if err != nil {
			return nil, fmt.Errorf("malformed config entry %s=%s: %w", field, value, err)
		}
		out[config.LimitKey{TenantID: int32(tenant), Route: f[1]}] = config.LimitConfig{
			Requests: requests,
			Window:   time.Duration(windowMs) * time.Millisecond,
		}
	}
	return out, nil
}
