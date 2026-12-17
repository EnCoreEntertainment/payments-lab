GO ?= go
COMPOSE ?= docker compose

.PHONY: up down clean logs ps migrate build test cover lint openapi demo check-shutdown

up:
	$(COMPOSE) up -d --build

down:
	$(COMPOSE) down

clean:
	$(COMPOSE) down -v

logs:
	$(COMPOSE) logs -f api worker

ps:
	$(COMPOSE) ps

migrate:
	$(COMPOSE) run --rm migrate

build:
	$(GO) build ./...

test:
	$(GO) test -race ./...

cover:
	$(GO) test -race -coverprofile=coverage.out ./...
	$(GO) tool cover -func=coverage.out | tail -1

lint:
	$(GO) vet ./...
	staticcheck ./...

openapi:
	docker run --rm -v "$(PWD)":/work -w /work node:20-alpine \
		npx --yes @redocly/cli@1.25.0 lint api/openapi.yaml

demo:
	bash scripts/demo.sh

check-shutdown:
	bash scripts/check-shutdown.sh
