// Package repository — интерфейс хранилища состояния лимитов.
package repository

import (
	"context"
	"time"

	"github.com/gasonger0/distributed-rate-limiter/internal/config"
)

// AllowResult — решение хранилища по одному запросу.
type AllowResult struct {
	Allowed    bool
	Remaining  int64
	RetryAfter time.Duration
}

// Limiter — хранилище состояния лимитов. Единственная реализация — Redis;
// интерфейс позволяет подменить хранилище в тестах сервиса.
type Limiter interface {
	// Allow атомарно потребляет один токен в sliding window по ключу.
	Allow(ctx context.Context, key config.LimitKey, limit int64, window time.Duration) (AllowResult, error)

	// SetConfig сохраняет лимит по ключу в Redis (переживает рестарт сервиса).
	SetConfig(ctx context.Context, key config.LimitKey, lc config.LimitConfig) error

	// LoadConfigs загружает все сохранённые лимиты.
	LoadConfigs(ctx context.Context) (map[config.LimitKey]config.LimitConfig, error)

	// Ping проверяет доступность хранилища.
	Ping(ctx context.Context) error

	// Close закрывает подключение.
	Close() error
}
