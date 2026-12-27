.PHONY: build test test-integration up down logs kind-up kind-load kind-apply tf-validate k6-baseline k6-tuned chaos

SHELL := /bin/sh

TARGETS := api publisher worker cli mockreceiver
KIND_CLUSTER := eventrelay
K8S_NS := eventrelay
BASE_URL ?= http://localhost:8080
RATE ?= 200
DURATION ?= 30s
VUS ?= 50

build:
	@for t in $(TARGETS); do \
		echo "Building $$t..."; \
		go build -o bin/$$t ./cmd/$$t; \
	done

test:
	go test -race -v ./internal/... ./cmd/...

test-integration:
	go test -race -tags=integration -v ./tests/...

up:
	docker compose up -d --build

down:
	docker compose down -v

logs:
	docker compose logs -f api publisher worker-1 worker-2 mockreceiver

kind-up:
	kind create cluster --name $(KIND_CLUSTER) --config deploy/kind/kind-config.yaml

kind-load:
	@for t in api publisher worker mockreceiver; do \
		echo "Building & loading eventrelay/$$t:local..."; \
		docker build --build-arg TARGET=$$t -t eventrelay/$$t:local . ; \
		kind load docker-image eventrelay/$$t:local --name $(KIND_CLUSTER) ; \
	done

kind-apply:
	kubectl apply -f deploy/kind/manifests/00-namespace.yaml
	kubectl -n $(K8S_NS) create configmap flyway-migrations --from-file=migrations/ --dry-run=client -o yaml | kubectl apply -f -
	kubectl apply -f deploy/kind/manifests/
	kubectl -n $(K8S_NS) rollout status deployment/postgres --timeout=120s
	kubectl -n $(K8S_NS) rollout status deployment/redis --timeout=120s
	kubectl -n $(K8S_NS) rollout status deployment/kafka --timeout=180s
	kubectl -n $(K8S_NS) wait --for=condition=complete job/flyway-migrate --timeout=120s || true
	kubectl -n $(K8S_NS) rollout status deployment/api --timeout=120s
	kubectl -n $(K8S_NS) rollout status deployment/publisher --timeout=120s
	kubectl -n $(K8S_NS) rollout status deployment/worker --timeout=120s

tf-validate:
	terraform -chdir=deploy/terraform fmt -check -recursive
	terraform -chdir=deploy/terraform init -backend=false
	terraform -chdir=deploy/terraform validate

k6-baseline:
	@echo "Running k6 baseline against $(BASE_URL) (ensure SUBSCRIBER_CACHE_ENABLED=false, WORKER_CONCURRENCY=4)"
	k6 run -e BASE_URL=$(BASE_URL) -e JWT_TOKEN="$(JWT_TOKEN)" -e RATE=$(RATE) -e DURATION=$(DURATION) -e VUS=$(VUS) loadtest/k6_events.js

k6-tuned:
	@echo "Running k6 tuned against $(BASE_URL) (ensure SUBSCRIBER_CACHE_ENABLED=true, WORKER_CONCURRENCY=32)"
	k6 run -e BASE_URL=$(BASE_URL) -e JWT_TOKEN="$(JWT_TOKEN)" -e RATE=$(RATE) -e DURATION=$(DURATION) -e VUS=$(VUS) loadtest/k6_events.js

chaos:
	pwsh -NoProfile -ExecutionPolicy Bypass -File loadtest/chaos_kill_worker.ps1
