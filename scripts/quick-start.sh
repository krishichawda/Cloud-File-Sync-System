#!/bin/bash

# FileSync System Quick Start Script
# This script sets up and runs the entire file sync system for development

set -e

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

# Function to print colored output
print_status() {
    echo -e "${BLUE}[INFO]${NC} $1"
}

print_success() {
    echo -e "${GREEN}[SUCCESS]${NC} $1"
}

print_warning() {
    echo -e "${YELLOW}[WARNING]${NC} $1"
}

print_error() {
    echo -e "${RED}[ERROR]${NC} $1"
}

# Check if Go is installed
check_go() {
    if ! command -v go &> /dev/null; then
        print_error "Go is not installed. Please install Go 1.21 or later."
        exit 1
    fi
    
    GO_VERSION=$(go version | awk '{print $3}' | sed 's/go//')
    print_success "Go version $GO_VERSION found"
}

# Check if Protocol Buffers compiler is installed
check_protoc() {
    if ! command -v protoc &> /dev/null; then
        print_warning "Protocol Buffers compiler not found. Installing..."
        
        # Install protoc based on OS
        if [[ "$OSTYPE" == "linux-gnu"* ]]; then
            # Linux
            curl -LO https://github.com/protocolbuffers/protobuf/releases/download/v3.21.12/protoc-3.21.12-linux-x86_64.zip
            unzip protoc-3.21.12-linux-x86_64.zip -d /usr/local
            rm protoc-3.21.12-linux-x86_64.zip
        elif [[ "$OSTYPE" == "darwin"* ]]; then
            # macOS
            brew install protobuf
        else
            print_error "Unsupported OS. Please install protoc manually."
            exit 1
        fi
    fi
    
    print_success "Protocol Buffers compiler found"
}

# Create necessary directories
create_directories() {
    print_status "Creating necessary directories..."
    
    mkdir -p bin
    mkdir -p data/node1 data/node2 data/node3
    mkdir -p storage/node1 storage/node2 storage/node3
    mkdir -p logs
    mkdir -p sync
    mkdir -p configs
    
    print_success "Directories created"
}

# Install Go tools
install_tools() {
    print_status "Installing Go tools..."
    
    go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
    go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest
    go install github.com/grpc-ecosystem/grpc-gateway/v2/protoc-gen-grpc-gateway@latest
    go install github.com/grpc-ecosystem/grpc-gateway/v2/protoc-gen-openapi@latest
    go install golang.org/x/tools/cmd/goimports@latest
    go install github.com/golangci/golangci-lint/cmd/golangci-lint@latest
    
    print_success "Go tools installed"
}

# Generate Protocol Buffer code
generate_proto() {
    print_status "Generating Protocol Buffer code..."
    
    protoc --go_out=. --go_opt=paths=source_relative \
        --go-grpc_out=. --go-grpc_opt=paths=source_relative \
        --grpc-gateway_out=. --grpc-gateway_opt=paths=source_relative \
        --openapi_out=. \
        proto/*.proto
    
    print_success "Protocol Buffer code generated"
}

# Build the project
build_project() {
    print_status "Building the project..."
    
    make build
    
    print_success "Project built successfully"
}

# Start the system
start_system() {
    print_status "Starting the FileSync system..."
    
    # Start metadata nodes
    print_status "Starting metadata nodes..."
    ./bin/metadata-node --port=50051 --raft-port=50052 --data-dir=./data/node1 --peers=localhost:50054,localhost:50056 &
    METADATA_1_PID=$!
    
    ./bin/metadata-node --port=50053 --raft-port=50054 --data-dir=./data/node2 --peers=localhost:50052,localhost:50056 &
    METADATA_2_PID=$!
    
    ./bin/metadata-node --port=50055 --raft-port=50056 --data-dir=./data/node3 --peers=localhost:50052,localhost:50054 &
    METADATA_3_PID=$!
    
    # Wait a moment for metadata nodes to start
    sleep 3
    
    # Start storage nodes
    print_status "Starting storage nodes..."
    ./bin/storage-node --port=60051 --data-dir=./storage/node1 &
    STORAGE_1_PID=$!
    
    ./bin/storage-node --port=60052 --data-dir=./storage/node2 &
    STORAGE_2_PID=$!
    
    ./bin/storage-node --port=60053 --data-dir=./storage/node3 &
    STORAGE_3_PID=$!
    
    # Wait a moment for storage nodes to start
    sleep 2
    
    # Start load balancer
    print_status "Starting load balancer..."
    ./bin/load-balancer --port=8080 --metadata-nodes=localhost:50051,localhost:50053,localhost:50055 --storage-nodes=localhost:60051,localhost:60052,localhost:60053 &
    LOAD_BALANCER_PID=$!
    
    # Wait for load balancer to start
    sleep 3
    
    print_success "FileSync system started successfully!"
    print_status "Load balancer available at: http://localhost:8080"
    print_status "Health check available at: http://localhost:9080/health"
    print_status "Status available at: http://localhost:9080/status"
    
    # Save PIDs for cleanup
    echo $METADATA_1_PID > .pids
    echo $METADATA_2_PID >> .pids
    echo $METADATA_3_PID >> .pids
    echo $STORAGE_1_PID >> .pids
    echo $STORAGE_2_PID >> .pids
    echo $STORAGE_3_PID >> .pids
    echo $LOAD_BALANCER_PID >> .pids
}

# Run tests
run_tests() {
    print_status "Running system tests..."
    
    # Wait a bit more for system to be ready
    sleep 5
    
    # Run the test
    go run test/test_basic.go
    
    print_success "Tests completed"
}

# Cleanup function
cleanup() {
    print_status "Cleaning up..."
    
    if [ -f .pids ]; then
        while read -r pid; do
            if kill -0 $pid 2>/dev/null; then
                kill $pid
            fi
        done < .pids
        rm .pids
    fi
    
    print_success "Cleanup completed"
}

# Main function
main() {
    print_status "FileSync System Quick Start"
    print_status "=========================="
    
    # Check prerequisites
    check_go
    check_protoc
    
    # Setup
    create_directories
    install_tools
    generate_proto
    build_project
    
    # Start system
    start_system
    
    # Run tests if requested
    if [ "$1" = "--test" ]; then
        run_tests
    fi
    
    print_status "System is running. Press Ctrl+C to stop."
    
    # Wait for interrupt
    trap cleanup EXIT
    wait
}

# Handle command line arguments
case "$1" in
    "clean")
        cleanup
        exit 0
        ;;
    "test")
        main --test
        ;;
    "help"|"-h"|"--help")
        echo "FileSync System Quick Start Script"
        echo ""
        echo "Usage: $0 [command]"
        echo ""
        echo "Commands:"
        echo "  (no args)  Start the system"
        echo "  test       Start the system and run tests"
        echo "  clean      Stop all running processes"
        echo "  help       Show this help message"
        echo ""
        echo "Examples:"
        echo "  $0          # Start the system"
        echo "  $0 test     # Start and test the system"
        echo "  $0 clean    # Stop all processes"
        exit 0
        ;;
    *)
        main
        ;;
esac 