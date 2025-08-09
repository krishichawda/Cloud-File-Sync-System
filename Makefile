# Fault-Tolerant Cloud File Sync System Makefile

.PHONY: help build clean test proto docker-build docker-run install-tools

# Default target
help:
	@echo "Available targets:"
	@echo "  build        - Build all binaries"
	@echo "  clean        - Clean build artifacts"
	@echo "  test         - Run unit tests"
	@echo "  test-integration - Run integration tests"
	@echo "  benchmark    - Run benchmarks"
	@echo "  proto        - Generate Protocol Buffer code"
	@echo "  docker-build - Build Docker images"
	@echo "  docker-run   - Run system in Docker"
	@echo "  install-tools - Install required tools"
	@echo "  lint         - Run linter"
	@echo "  fmt          - Format code"

# Build configuration
BINARY_DIR = bin
PROTO_DIR = proto
GENERATED_DIR = proto/generated

# Binary names
METADATA_NODE = metadata-node
STORAGE_NODE = storage-node
LOAD_BALANCER = load-balancer
CLIENT = client

# Build flags
LDFLAGS = -ldflags "-X main.Version=$(shell git describe --tags --always --dirty) -X main.BuildTime=$(shell date -u '+%Y-%m-%d_%H:%M:%S')"

# Install required tools
install-tools:
	@echo "Installing required tools..."
	go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
	go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest
	go install github.com/grpc-ecosystem/grpc-gateway/v2/protoc-gen-grpc-gateway@latest
	go install github.com/grpc-ecosystem/grpc-gateway/v2/protoc-gen-openapi@latest
	go install golang.org/x/tools/cmd/goimports@latest
	go install github.com/golangci/golangci-lint/cmd/golangci-lint@latest

# Generate Protocol Buffer code
proto: install-tools
	@echo "Generating Protocol Buffer code..."
	@mkdir -p $(GENERATED_DIR)
	protoc --go_out=. --go_opt=paths=source_relative \
		--go-grpc_out=. --go-grpc_opt=paths=source_relative \
		--grpc-gateway_out=. --grpc-gateway_opt=paths=source_relative \
		--openapi_out=. \
		$(PROTO_DIR)/*.proto

# Build all binaries
build: proto
	@echo "Building binaries..."
	@mkdir -p $(BINARY_DIR)
	go build $(LDFLAGS) -o $(BINARY_DIR)/$(METADATA_NODE) ./cmd/metadata-node
	go build $(LDFLAGS) -o $(BINARY_DIR)/$(STORAGE_NODE) ./cmd/storage-node
	go build $(LDFLAGS) -o $(BINARY_DIR)/$(LOAD_BALANCER) ./cmd/load-balancer
	go build $(LDFLAGS) -o $(BINARY_DIR)/$(CLIENT) ./cmd/client

# Build individual components
build-metadata: proto
	@echo "Building metadata node..."
	@mkdir -p $(BINARY_DIR)
	go build $(LDFLAGS) -o $(BINARY_DIR)/$(METADATA_NODE) ./cmd/metadata-node

build-storage: proto
	@echo "Building storage node..."
	@mkdir -p $(BINARY_DIR)
	go build $(LDFLAGS) -o $(BINARY_DIR)/$(STORAGE_NODE) ./cmd/storage-node

build-balancer: proto
	@echo "Building load balancer..."
	@mkdir -p $(BINARY_DIR)
	go build $(LDFLAGS) -o $(BINARY_DIR)/$(LOAD_BALANCER) ./cmd/load-balancer

build-client: proto
	@echo "Building client..."
	@mkdir -p $(BINARY_DIR)
	go build $(LDFLAGS) -o $(BINARY_DIR)/$(CLIENT) ./cmd/client

# Clean build artifacts
clean:
	@echo "Cleaning build artifacts..."
	rm -rf $(BINARY_DIR)
	rm -rf $(GENERATED_DIR)
	go clean -cache -testcache

# Run tests
test:
	@echo "Running unit tests..."
	go test -v ./...

# Run tests with coverage
test-coverage:
	@echo "Running tests with coverage..."
	go test -v -coverprofile=coverage.out ./...
	go tool cover -html=coverage.out -o coverage.html
	@echo "Coverage report generated: coverage.html"

# Run integration tests
test-integration:
	@echo "Running integration tests..."
	go test -v -tags=integration ./internal/integration/...

# Run benchmarks
benchmark:
	@echo "Running benchmarks..."
	go test -bench=. -benchmem ./internal/...

# Format code
fmt:
	@echo "Formatting code..."
	go fmt ./...
	goimports -w .

# Run linter
lint:
	@echo "Running linter..."
	golangci-lint run

# Run linter with fix
lint-fix:
	@echo "Running linter with auto-fix..."
	golangci-lint run --fix

# Docker targets
docker-build:
	@echo "Building Docker images..."
	docker build -t filesync/metadata-node -f docker/metadata-node.Dockerfile .
	docker build -t filesync/storage-node -f docker/storage-node.Dockerfile .
	docker build -t filesync/load-balancer -f docker/load-balancer.Dockerfile .
	docker build -t filesync/client -f docker/client.Dockerfile .

docker-run:
	@echo "Running system in Docker..."
	docker-compose up -d

docker-stop:
	@echo "Stopping Docker containers..."
	docker-compose down

# Development targets
dev-setup: install-tools proto
	@echo "Development environment setup complete"

dev-run: build
	@echo "Starting development environment..."
	@echo "Starting metadata nodes..."
	./$(BINARY_DIR)/$(METADATA_NODE) --port=50051 --raft-port=50052 --data-dir=./data/node1 &
	./$(BINARY_DIR)/$(METADATA_NODE) --port=50053 --raft-port=50054 --data-dir=./data/node2 &
	./$(BINARY_DIR)/$(METADATA_NODE) --port=50055 --raft-port=50056 --data-dir=./data/node3 &
	@echo "Starting storage nodes..."
	./$(BINARY_DIR)/$(STORAGE_NODE) --port=60051 --data-dir=./storage/node1 &
	./$(BINARY_DIR)/$(STORAGE_NODE) --port=60052 --data-dir=./storage/node2 &
	./$(BINARY_DIR)/$(STORAGE_NODE) --port=60053 --data-dir=./storage/node3 &
	@echo "Starting load balancer..."
	./$(BINARY_DIR)/$(LOAD_BALANCER) --port=8080 --metadata-nodes=localhost:50051,localhost:50053,localhost:50055 &
	@echo "System started. Load balancer available at localhost:8080"

dev-stop:
	@echo "Stopping development environment..."
	pkill -f $(METADATA_NODE) || true
	pkill -f $(STORAGE_NODE) || true
	pkill -f $(LOAD_BALANCER) || true

# Release targets
release: clean build test
	@echo "Creating release..."
	@mkdir -p release
	tar -czf release/filesync-$(shell git describe --tags --always).tar.gz $(BINARY_DIR)/* README.md LICENSE

# Dependencies
deps:
	@echo "Downloading dependencies..."
	go mod download
	go mod tidy

# Verify dependencies
deps-check:
	@echo "Checking dependencies..."
	go mod verify
	go mod tidy -check

# Security scan
security-scan:
	@echo "Running security scan..."
	go list -json -deps ./... | nancy sleuth

# Performance profiling
profile:
	@echo "Running performance profiling..."
	go test -cpuprofile=cpu.prof -memprofile=mem.prof -bench=. ./internal/...

# Documentation
docs:
	@echo "Generating documentation..."
	godoc -http=:6060 &
	@echo "Documentation available at http://localhost:6060"

# Database operations
db-migrate:
	@echo "Running database migrations..."
	go run cmd/migrate/main.go

db-seed:
	@echo "Seeding database..."
	go run cmd/seed/main.go

# Monitoring
monitor:
	@echo "Starting monitoring..."
	@echo "Metrics available at:"
	@echo "  - Metadata nodes: http://localhost:50051/metrics"
	@echo "  - Storage nodes: http://localhost:60051/metrics"
	@echo "  - Load balancer: http://localhost:8080/metrics"

# Health check
health:
	@echo "Checking system health..."
	curl -f http://localhost:8080/health || echo "Load balancer not responding"
	curl -f http://localhost:50051/health || echo "Metadata node 1 not responding"
	curl -f http://localhost:50053/health || echo "Metadata node 2 not responding"
	curl -f http://localhost:50055/health || echo "Metadata node 3 not responding" 