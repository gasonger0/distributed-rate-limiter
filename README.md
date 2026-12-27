# Distributed Rate Limiter

Инфраструктурный gRPC-сервис: по ключу `(tenant_id, route)` отвечает `allow` или
`deny` на входящий запрос. Другие сервисы вызывают его перед обработкой трафика.

Стек: Go 1.26, gRPC/protobuf (генерация через buf), Redis (атомарный Lua-скрипт),
Prometheus, slog, Docker.

p99 вызова проверки: 283 мкс последовательно, 410 мкс при 8 параллельных горутинах
(замер тестом, порог падения 5 мс). 200 конкурентных горутин при лимите 50 дают
ровно 50 allow. Бизнес-логика покрыта unit-тестами, работа с Redis — интеграционными,
всё гоняется с race detector.

## Решения

**Sliding window log.** Состояние окна хранится в sorted set Redis; каждый вызов
`Check` исполняет один Lua-скрипт: удалить истёкшие записи, посчитать оставшиеся,
добавить новую. Скрипт атомарен, поэтому параллельные вызовы с одного ключа не могут
потерять или надуть счётчик, а повторный вызов не съедает лишний токен сверх
алгоритма.

Из альтернатив: fixed window (INCR + EXPIRE) допускает двойной burst на границе окна;
token bucket/GCRA сглаживает трафик, а конфигурация здесь задана как «N запросов на
окно», что и есть семантика sliding window. Плата за точность — память O(запросов в
окне); для больших лимитов в проде стоит смотреть на sliding window counter.

**Fail-open при отказе Redis.** Если Redis недоступен, `Check` возвращает `ALLOW`
(с `limit=0`, «неизвестно») и инкрементит `rate_limiter_redis_errors_total`;
`UpdateLimits` отвечает `UNAVAILABLE`; health уходит в `NOT_SERVING`. Сервис не
падает, даже если Redis лёг до старта. Логика простая: лимитер защищает от
перегрузки, и его собственный отказ не должен останавливать защищаемые сервисы.
В проде режим стоит сделать настройкой.

**Конфигурация живёт в Redis, память — кэш.** `UpdateLimits` сначала пишет в Redis,
потом применяет в памяти. После рестарта сервис поднимает конфигурацию из Redis
(YAML используется как seed). Если Redis лежит, обновление отклоняется: лучше не
принять изменение, чем разойтись с источником правды.

**Контракт версионирован.** proto-пакет `ratelimiter.v1`, генерация через buf с
линтом и проверкой breaking-изменений; сгенерированный код лежит в `api/` и не
смешивается с бизнес-логикой.

**Слои.** transport/grpc (валидация входа, маппинг ошибок в статусы) → service
(алгоритм, fail-open) → repository (интерфейс, Redis за ним). Интерфейс хранилища
позволяет тестировать service на fake без Redis.

**Ошибки отдаются статусами.** `INVALID_ARGUMENT` для битого входа, `NOT_FOUND` если
ключ не настроен, `UNAVAILABLE` если Redis недоступен, `INTERNAL` на остальное.
Клиенту не нужно парсить текст ошибки.

**Таймауты.** Каждый вызов Redis ограничен 200 мс, так что fail-open срабатывает
быстро. Graceful shutdown по SIGTERM, health привязан к реальной доступности Redis.

## Тесты

- unit: валидация конфига; service (fail-open, not found, hot reload); transport
  через bufconn (настоящий gRPC, маппинг статусов);
- интеграционные с реальным Redis из docker compose: семантика окна, сдвиг окна,
  персистентность конфигурации, конкуренция (200 горутин, ровно 50 allow при
  лимите 50);
- тест на p99: падает, если p99 выше 5 мс (сейчас 283/410 мкс);
  BenchmarkCheck: 21.5k вызовов/с, 111 мкс на вызов;
- `make test` поднимает Redis сам и гоняет всё с `-race`.

## Запуск

```bash
# redis + сервис из чистого окружения
docker compose -f deployments/docker-compose.yml up -d --build

# проверка лимита (ключ 1:/api/v1/users описан в example-конфиге)
grpcurl -plaintext -d '{"tenant_id":1,"route":"/api/v1/users"}' \
  localhost:9090 ratelimiter.v1.RateLimiterService/Check

# hot reload: новый ключ без перезапуска
grpcurl -plaintext -d '{"tenant_id":42,"route":"/api/v1/orders","config":{"requests":10,"window":"5s"}}' \
  localhost:9090 ratelimiter.v1.RateLimiterService/UpdateLimits

# health (отражает доступность Redis) и метрики
grpcurl -plaintext -d '{}' localhost:9090 grpc.health.v1.Health/Check
curl localhost:9091/metrics
```

Ключ 42 создаётся вызовом `UpdateLimits` и после рестарта сервиса подхватывается из
Redis.

Локальная разработка: `make run` (Redis в docker, сервис через `go run`), `make
test`, `make proto`, `make lint`. Конфигурация — `configs/config.example.yaml` плюс
env `CONFIG_PATH`, `REDIS_ADDR`, `GRPC_ADDR`, `METRICS_ADDR`, `LOG_LEVEL`. Невалидный
конфиг не даёт сервису стартовать.

## Архитектура

```
┌──────────────┐   gRPC    ┌─────────────────────┐   Redis   ┌────────┐
│  Client      │ ────────► │  Rate Limiter       │ ────────► │ Redis  │
│  (сервис-    │           │  Service            │           │        │
│  потребитель)│           │                     │           └────────┘
└──────────────┘           │  ┌───────────────┐  │
                           │  │ gRPC layer    │  │  валидация входа, статусы
                           │  ├───────────────┤  │
                           │  │ Service layer │  │  алгоритм, fail-open, конфиг
                           │  ├───────────────┤  │
                           │  │ Repository    │  │  Lua-скрипт, изоляция Redis
                           │  └───────────────┘  │
                           └────────────────────┘
                                    │
                                    ▼
                              /metrics (Prometheus)
```

```
api/                        # ratelimiter.proto + сгенерированный код (buf)
cmd/rate-limiter/           # точка входа: wiring, graceful shutdown, health-цикл
internal/
  config/                   # загрузка/валидация конфига, потокобезопасный store лимитов
  service/                  # бизнес-логика: sliding window, fail-open, hot reload
  repository/ + redis/      # интерфейс хранилища и реализация на Redis (Lua)
  transport/grpc/           # handler, интерсепторы логирования и метрик
  observability/            # Prometheus-метрики, структурные логи slog
deployments/                # Dockerfile, docker-compose
configs/                    # example-конфиг
```

## API

- `Check`: на вход `tenant_id` и `route`, в ответ `decision`, `limit`, `remaining`
  (остаток окна после вызова) и `retry_after` (для `DENY` — время до освобождения
  токена, для `ALLOW` — до выхода текущей записи из окна). Каждый вызов потребляет
  ровно один токен; идемпотентность сетевых ретраев обеспечивает клиентский
  интерсептор (см. ниже).
- `UpdateLimits`: меняет лимит по ключу без перезапуска, возвращает применённую
  конфигурацию.
- Health: стандартный `grpc.health.v1`, `SERVING` только при доступном Redis.

| Ситуация | Статус |
|---|---|
| `tenant_id <= 0`, пустой `route`, `requests <= 0`, `window < 1s` | `INVALID_ARGUMENT` |
| Ключ не сконфигурирован | `NOT_FOUND` |
| Redis недоступен при `UpdateLimits` | `UNAVAILABLE` |
| Прочее | `INTERNAL` |

## Метрики

`rate_limiter_checks_total{tenant_id,decision}`,
`rate_limiter_check_duration_seconds{tenant_id}` (гистограмма),
`rate_limiter_redis_errors_total`, `rate_limiter_config_keys`,
`rate_limiter_config_updates_total`. Отдаются на `:9091/metrics`.

## Интеграция с клиентом

Клиентская сторона в проект не входит. Предполагается unary-интерсептор: перед
вызовом спросить `Check`, на `DENY` вернуть `ResourceExhausted`. При ошибке вызова
`Check` трафик можно пропускать, потому что сам лимитер в этот момент fail-open.
Ретраить `Check` не стоит: каждый вызов потребляет токен, решение лучше кэшировать
на длину окна.

## Ограничения

1. Конфигурация не синхронизируется между репликами на лету: каждая реплика читает
   Redis при старте и держит копию в памяти. Для нескольких реплик нужна подписка на
   Redis keyspace/канал.
2. `UpdateLimits` доступен без авторизации; в проде нужен mTLS или токен.
3. Память окна растёт с числом запросов (sorted set). Для больших лимитов лучше
   sliding window counter или GCRA.
4. Fail-open зашит, а не конфигурируется; алертов на `redis_errors_total` и динамику
   `DENY` нет.
5. История изменений конфигурации не ведётся.
6. PostgreSQL, Kafka, RabbitMQ не используются и не нужны: единственное состояние
   сервиса — счётчики окон и конфиг, Redis покрывает это целиком.
