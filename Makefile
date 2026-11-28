# Common development tasks. Run `make help` for a list.
GO      ?= go
VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
LDFLAGS := -s -w -X main.version=$(VERSION)

.PHONY: help build run test race cover bench fuzz lint fmt docker compose clean

help: ## Show this help
	@grep -E '^[a-z]+:.*## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*## "}; {printf "  %-8s %s\n", $$1, $$2}'

build: ## Build bin/hookrelay and bin/receiver (static, no CGO)
	CGO_ENABLED=0 $(GO) build -trimpath -ldflags "$(LDFLAGS)" -o bin/hookrelay ./cmd/hookrelay
	CGO_ENABLED=0 $(GO) build -trimpath -o bin/receiver ./examples/receiver

run: ## Run the service locally with SQLite and human-readable logs
	HOOKRELAY_LOG_FORMAT=text $(GO) run ./cmd/hookrelay

test: ## Run all tests
	$(GO) test ./...

race: ## Run all tests with the race detector (needs CGO and a C compiler)
	CGO_ENABLED=1 $(GO) test -race ./...

cover: ## Run tests with coverage and print the total
	$(GO) test -coverprofile=cover.out ./...
	$(GO) tool cover -func=cover.out | tail -n 1

bench: ## Run benchmarks
	$(GO) test -run '^$$' -bench . -benchmem ./...

fuzz: ## Fuzz the signature header parser for 30s
	$(GO) test -run '^$$' -fuzz FuzzParseHeader -fuzztime 30s ./pkg/signature

lint: ## Run go vet and golangci-lint
	$(GO) vet ./...
	golangci-lint run

fmt: ## Format the code
	gofmt -w .

docker: ## Build the container image
	docker build --build-arg VERSION=$(VERSION) -t hookrelay:$(VERSION) .

compose: ## Start hookrelay plus a demo receiver
	docker compose up --build

clean: ## Remove build output
	rm -rf bin cover.out
