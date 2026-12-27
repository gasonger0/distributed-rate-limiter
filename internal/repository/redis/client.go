// Package redis — реализация repository.Limiter поверх Redis.
package redis

import (
	"context"
	"time"

	goredis "github.com/redis/go-redis/v9"
)

// Limiter — реализация repository.Limiter поверх Redis.
type Limiter struct {
	client *goredis.Client
}

// New создаёт клиент Redis. Не падает при недоступном Redis: сервис
// стартует в fail-open, доступность проверяется через Ping/health.
func New(addr, password string, db int) *Limiter {
	return &Limiter{client: goredis.NewClient(&goredis.Options{
		Addr:         addr,
		Password:     password,
		DB:           db,
		DialTimeout:  2 * time.Second,
		ReadTimeout:  100 * time.Millisecond,
		WriteTimeout: 100 * time.Millisecond,
	})}
}

// Ping проверяет доступность Redis.
func (l *Limiter) Ping(ctx context.Context) error {
	return l.client.Ping(ctx).Err()
}

// Close закрывает подключение.
func (l *Limiter) Close() error {
	return l.client.Close()
}
