COMPOSE = docker compose -f deployments/docker-compose.yml

# buf ставится через `go install github.com/bufbuild/buf/cmd/buf@latest`;
# переопределяется: make proto BUF=/usr/local/bin/buf
BUF ?= $(shell go env GOPATH)/bin/buf

.PHONY: run test proto lint

# Локальный запуск (Redis поднимается в docker, сервис — go run).
run:
	$(COMPOSE) up -d redis
	go run ./cmd/rate-limiter

# Юнит-тесты + интеграционные (реальный Redis) с race-детектором.
test:
	$(COMPOSE) up -d redis
	@$(COMPOSE) exec -T redis redis-cli ping >/dev/null
	go test -race -tags integration ./...

# Генерация gRPC-кода из proto.
proto:
	$(BUF) generate

# vet + gofmt + линт контракта.
lint:
	go vet ./...
	@test -z "$$(gofmt -l .)" || (echo "gofmt needed on:"; gofmt -l .; exit 1)
	$(BUF) lint
