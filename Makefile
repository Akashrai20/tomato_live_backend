.PHONY: up down migrate test race integration smoke simulate-demo simulate-eval verify-invariants bonus-demo fmt vet build

BASE_URL ?= http://localhost:8080
DATABASE_URL ?= postgres://tomato:tomato@localhost:5432/tomato_live?sslmode=disable
REDIS_URL ?= redis://localhost:6379/0
WEBHOOK_SECRET ?= whsec_aiopen_r2_test

fmt:
	test -z "$$(gofmt -l .)"

vet:
	go vet ./...

build:
	go build -o bin/tomato-server ./cmd/server
	go build -o bin/tomato-simulator ./cmd/simulator

up:
	docker compose up -d --build

down:
	docker compose down

migrate:
	DATABASE_URL="$(DATABASE_URL)" go run ./cmd/server migrate

test:
	go test -v ./internal/...

race:
	go test -race -count=1 ./internal/... ./tests/...

integration:
	INTEGRATION_TEST=1 DATABASE_URL="$(DATABASE_URL)" REDIS_URL="$(REDIS_URL)" WEBHOOK_SECRET="$(WEBHOOK_SECRET)" go test -race -v -timeout 5m ./tests/...

smoke:
	BASE_URL="$(BASE_URL)" WEBHOOK_SECRET="$(WEBHOOK_SECRET)" bash scripts/smoke.sh

simulate-demo:
	go run ./cmd/simulator --profile=demo --base-url="$(BASE_URL)" --webhook-secret="$(WEBHOOK_SECRET)" --seed=42 --out=artifacts/demo_report.json

simulate-eval:
	go run ./cmd/simulator --profile=eval --base-url="$(BASE_URL)" --webhook-secret="$(WEBHOOK_SECRET)" --seed=42 --out=artifacts/eval_report.json

verify-invariants:
	DATABASE_URL="$(DATABASE_URL)" go run ./cmd/server audit

bonus-demo:
	INTEGRATION_TEST=1 DATABASE_URL="$(DATABASE_URL)" REDIS_URL="$(REDIS_URL)" WEBHOOK_SECRET="$(WEBHOOK_SECRET)" go test -v -run TestBonusLive ./tests/...
