// Package observability — Prometheus-метрики и структурные логи.
package observability

import "github.com/prometheus/client_golang/prometheus"

// Metrics — метрики сервиса на собственном registry
// (по одному экземпляру на процесс; в тестах — на каждый тест).
type Metrics struct {
	reg *prometheus.Registry

	// ChecksTotal — решения по тенантам, пишется в transport.
	ChecksTotal *prometheus.CounterVec

	// CheckDuration — латентность вызова Check, пишется в interceptor.
	CheckDuration *prometheus.HistogramVec

	// RedisErrorsTotal — ошибки Redis (fail-open и отклонённые обновления).
	RedisErrorsTotal prometheus.Counter

	// ConfigKeys — текущее число сконфигурированных ключей.
	ConfigKeys prometheus.Gauge

	// ConfigUpdatesTotal — число успешных обновлений конфигурации.
	ConfigUpdatesTotal prometheus.Counter
}

// NewMetrics регистрирует все метрики на свежем registry.
func NewMetrics() *Metrics {
	reg := prometheus.NewRegistry()
	m := &Metrics{
		reg: reg,
		ChecksTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "rate_limiter",
			Name:      "checks_total",
			Help:      "Check calls by tenant and decision.",
		}, []string{"tenant_id", "decision"}),
		CheckDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: "rate_limiter",
			Name:      "check_duration_seconds",
			Help:      "Latency of Check calls.",
			Buckets:   []float64{.0005, .001, .0025, .005, .01, .025, .05, .1},
		}, []string{"tenant_id"}),
		RedisErrorsTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "rate_limiter",
			Name:      "redis_errors_total",
			Help:      "Redis errors (fail-open decisions and rejected limit updates).",
		}),
		ConfigKeys: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "rate_limiter",
			Name:      "config_keys",
			Help:      "Current number of configured limit keys.",
		}),
		ConfigUpdatesTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "rate_limiter",
			Name:      "config_updates_total",
			Help:      "Successful limit config updates.",
		}),
	}
	reg.MustRegister(m.ChecksTotal, m.CheckDuration, m.RedisErrorsTotal, m.ConfigKeys, m.ConfigUpdatesTotal)
	return m
}

// Registry возвращает registry для /metrics и тестов.
func (m *Metrics) Registry() *prometheus.Registry { return m.reg }
