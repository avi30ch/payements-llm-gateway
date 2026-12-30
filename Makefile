.PHONY: up down logs test lint gateway-test payments-test control-test bench kind-up kind-smoke kind-down

COMPOSE ?= docker compose

up:
	$(COMPOSE) up --build -d

down:
	$(COMPOSE) down -v

logs:
	$(COMPOSE) logs -f --tail=100

gateway-test:
	cd gateway && go test ./... -race -count=1

payments-test:
	cd payments && go test ./... -race -count=1

control-test:
	cd control-plane && npm test

test: gateway-test payments-test control-test

lint:
	cd gateway && golangci-lint run ./...
	cd payments && gofmt -l . | tee /tmp/payments-gofmt.txt && test ! -s /tmp/payments-gofmt.txt
	cd control-plane && npm run lint && npm run typecheck

bench:
	./scripts/bench.sh

kind-up:
	./scripts/kind-up.sh

kind-smoke:
	./scripts/k8s-smoke.sh

kind-down:
	kind delete cluster --name $${KIND_CLUSTER_NAME:-payments-gateway}
