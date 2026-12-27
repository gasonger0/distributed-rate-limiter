package config

import (
	"fmt"
	"os"
	"sync"

	"gopkg.in/yaml.v3"
)

// Load читает YAML-файл, применяет env-оверрайды и валидирует.
// При невалидной конфигурации возвращает ошибку — сервис не поднимается.
func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config %s: %w", path, err)
	}
	var cfg Config
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("parse config %s: %w", path, err)
	}
	applyEnv(&cfg)
	if err := cfg.validate(); err != nil {
		return nil, fmt.Errorf("invalid config %s: %w", path, err)
	}
	return &cfg, nil
}

// applyEnv — точечные оверрайды для деплоя; YAML остаётся основным источником.
func applyEnv(c *Config) {
	if v := os.Getenv("REDIS_ADDR"); v != "" {
		c.Redis.Addr = v
	}
	if v := os.Getenv("GRPC_ADDR"); v != "" {
		c.Server.GRPCAddr = v
	}
	if v := os.Getenv("METRICS_ADDR"); v != "" {
		c.Server.MetricsAddr = v
	}
}

// Store — потокобезопасное хранилище лимитов; обновляется через gRPC без
// перезапуска (hot reload).
type Store struct {
	mu     sync.RWMutex
	limits map[LimitKey]LimitConfig
}

// NewStore создаёт store с начальными лимитами из файла.
func NewStore(cfg *Config) *Store {
	return &Store{limits: cfg.Limits}
}

// Get возвращает лимит по ключу и признак наличия.
func (s *Store) Get(key LimitKey) (LimitConfig, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	lc, ok := s.limits[key]
	return lc, ok
}

// Set устанавливает лимит по ключу.
func (s *Store) Set(key LimitKey, lc LimitConfig) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.limits == nil {
		s.limits = make(map[LimitKey]LimitConfig)
	}
	s.limits[key] = lc
}

// Snapshot возвращает копию всех лимитов (для метрик и синка в Redis).
func (s *Store) Snapshot() map[LimitKey]LimitConfig {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make(map[LimitKey]LimitConfig, len(s.limits))
	for k, v := range s.limits {
		out[k] = v
	}
	return out
}
