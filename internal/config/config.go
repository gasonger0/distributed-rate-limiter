// Package config — загрузка, валидация и хранение конфигурации лимитов.
package config

import (
	"fmt"
	"time"

	"gopkg.in/yaml.v3"
)

// LimitKey — ключ лимитирования: тенант + маршрут.
type LimitKey struct {
	TenantID int32
	Route    string
}

// LimitConfig — лимит по ключу: N запросов на окно.
type LimitConfig struct {
	Requests int64
	Window   time.Duration
}

// ServerConfig — адреса gRPC и HTTP /metrics.
type ServerConfig struct {
	GRPCAddr    string `yaml:"grpc_addr"`
	MetricsAddr string `yaml:"metrics_addr"`
}

// RedisConfig — подключение к Redis.
type RedisConfig struct {
	Addr     string `yaml:"addr"`
	Password string `yaml:"password"`
	DB       int    `yaml:"db"`
}

// Config — конфигурация сервиса из YAML-файла + env-оверрайдов.
type Config struct {
	Server ServerConfig
	Redis  RedisConfig
	Limits map[LimitKey]LimitConfig
}

// UnmarshalYAML разбирает YAML-представление (лимиты списком) в map по ключу.
func (c *Config) UnmarshalYAML(node *yaml.Node) error {
	var raw struct {
		Server ServerConfig `yaml:"server"`
		Redis  RedisConfig  `yaml:"redis"`
		Limits []limitEntry `yaml:"limits"`
	}
	if err := node.Decode(&raw); err != nil {
		return err
	}
	c.Server, c.Redis = raw.Server, raw.Redis
	c.Limits = make(map[LimitKey]LimitConfig, len(raw.Limits))
	for _, l := range raw.Limits {
		key := LimitKey{TenantID: l.TenantID, Route: l.Route}
		if _, dup := c.Limits[key]; dup {
			return fmt.Errorf("duplicate limit for %d:%s", l.TenantID, l.Route)
		}
		c.Limits[key] = LimitConfig{Requests: l.Requests, Window: time.Duration(l.Window)}
	}
	return nil
}

// limitEntry — YAML-представление лимита по ключу.
type limitEntry struct {
	TenantID int32    `yaml:"tenant_id"`
	Route    string   `yaml:"route"`
	Requests int64    `yaml:"requests"`
	Window   Duration `yaml:"window"`
}

// Duration — time.Duration с YAML-разбором строк вида "1s", "500ms".
type Duration time.Duration

// UnmarshalYAML разбирает duration-строку.
func (d *Duration) UnmarshalYAML(unmarshal func(any) error) error {
	var s string
	if err := unmarshal(&s); err != nil {
		return fmt.Errorf("window: %w", err)
	}
	v, err := time.ParseDuration(s)
	if err != nil {
		return fmt.Errorf("window: %w", err)
	}
	*d = Duration(v)
	return nil
}

// validate проверяет конфигурацию; сервис не стартует при ошибке.
func (c *Config) validate() error {
	if c.Server.GRPCAddr == "" {
		return fmt.Errorf("server.grpc_addr is required")
	}
	if c.Server.MetricsAddr == "" {
		return fmt.Errorf("server.metrics_addr is required")
	}
	if c.Redis.Addr == "" {
		return fmt.Errorf("redis.addr is required")
	}
	return ValidateLimits(c.Limits)
}

// ValidateLimits проверяет лимиты по ключам. Используется и для
// конфигурации, загруженной из Redis при старте.
func ValidateLimits(limits map[LimitKey]LimitConfig) error {
	for key, lc := range limits {
		if key.TenantID <= 0 {
			return fmt.Errorf("limit tenant_id must be > 0, got %d", key.TenantID)
		}
		if key.Route == "" {
			return fmt.Errorf("limit route is required for tenant %d", key.TenantID)
		}
		if lc.Requests <= 0 {
			return fmt.Errorf("limit requests must be > 0 for %d:%s", key.TenantID, key.Route)
		}
		if lc.Window < time.Second {
			return fmt.Errorf("limit window must be >= 1s for %d:%s", key.TenantID, key.Route)
		}
	}
	return nil
}
