# Fault-Tolerant Cloud File Sync System

A distributed file synchronization system built with gRPC, Protobuf, consistent hashing, and a relaxed Raft consensus algorithm for metadata consistency.

## Architecture Overview

### Core Components

1. **gRPC Services**: High-performance RPC communication between clients and servers
2. **Protobuf**: Efficient serialization for network communication
3. **Consistent Hashing**: Distributed data placement across storage nodes
4. **Relaxed Raft**: Metadata consistency with reduced latency requirements
5. **Fault Tolerance**: Automatic failover and data replication

### System Design

```
┌─────────────┐    ┌─────────────┐    ┌─────────────┐
│   Client 1  │    │   Client 2  │    │   Client N  │
└──────┬──────┘    └──────┬──────┘    └──────┬──────┘
       │                  │                  │
       └──────────────────┼──────────────────┘
                          │
              ┌───────────▼───────────┐
              │   Load Balancer       │
              └───────────┬───────────┘
                          │
       ┌──────────────────┼──────────────────┐
       │                  │                  │
┌──────▼──────┐    ┌──────▼──────┐    ┌──────▼──────┐
│  Metadata   │    │  Metadata   │    │  Metadata   │
│   Node 1    │    │   Node 2    │    │   Node N    │
│ (Raft)      │    │  (Raft)     │    │  (Raft)     │
└──────┬──────┘    └──────┬──────┘    └──────┬──────┘
       │                  │                  │
       └──────────────────┼──────────────────┘
                          │
              ┌───────────▼───────────┐
              │  Consistent Hashing   │
              │    Ring Manager       │
              └───────────┬───────────┘
                          │
       ┌──────────────────┼──────────────────┐
       │                  │                  │
┌──────▼──────┐    ┌──────▼──────┐    ┌──────▼──────┐
│  Storage    │    │  Storage    │    │  Storage    │
│   Node 1    │    │   Node 2    │    │   Node N    │
└─────────────┘    └─────────────┘    └─────────────┘
```

## Features

- **Concurrent Client Support**: Multiple clients can sync files simultaneously
- **Automatic Load Balancing**: Requests distributed across available nodes
- **Data Replication**: Files replicated across multiple storage nodes
- **Fault Tolerance**: Automatic failover when nodes go down
- **Consistent Hashing**: Efficient data distribution and rebalancing
- **Relaxed Raft**: Fast metadata operations with eventual consistency
- **File Versioning**: Track file changes and support rollbacks
- **Conflict Resolution**: Handle concurrent file modifications

## Quick Start

### Prerequisites

- Go 1.21+
- Protocol Buffers compiler
- Docker (optional, for containerized deployment)

### Installation

1. Clone the repository:
```bash
git clone <repository-url>
cd filesync
```

2. Install dependencies:
```bash
go mod tidy
```

3. Generate Protobuf code:
```bash
make proto
```

4. Build the project:
```bash
make build
```

### Running the System

1. Start metadata nodes:
```bash
./bin/metadata-node --port=50051 --raft-port=50052 --data-dir=./data/node1
./bin/metadata-node --port=50053 --raft-port=50054 --data-dir=./data/node2
./bin/metadata-node --port=50055 --raft-port=50056 --data-dir=./data/node3
```

2. Start storage nodes:
```bash
./bin/storage-node --port=60051 --data-dir=./storage/node1
./bin/storage-node --port=60052 --data-dir=./storage/node2
./bin/storage-node --port=60053 --data-dir=./storage/node3
```

3. Start the load balancer:
```bash
./bin/load-balancer --port=8080 --metadata-nodes=localhost:50051,localhost:50053,localhost:50055
```

4. Run a client:
```bash
./bin/client --server=localhost:8080 --watch-dir=./sync
```

## Configuration

### Environment Variables

- `METADATA_NODES`: Comma-separated list of metadata node addresses
- `STORAGE_NODES`: Comma-separated list of storage node addresses
- `REPLICATION_FACTOR`: Number of replicas per file (default: 3)
- `CHUNK_SIZE`: File chunk size in bytes (default: 1MB)
- `HEARTBEAT_INTERVAL`: Raft heartbeat interval (default: 100ms)

## API Documentation

The system provides the following gRPC services:

- `FileSyncService`: Core file synchronization operations
- `MetadataService`: Metadata management and consistency
- `StorageService`: File storage and retrieval operations

## Monitoring and Metrics

The system exposes metrics via Prometheus endpoints:

- `/metrics`: System metrics and health checks
- `/health`: Health check endpoint
- `/status`: Cluster status and topology

## Development

### Project Structure

```
filesync/
├── proto/           # Protocol Buffer definitions
├── cmd/            # Application entry points
├── internal/       # Internal packages
│   ├── client/     # Client implementation
│   ├── server/     # Server implementations
│   ├── metadata/   # Metadata management
│   ├── storage/    # Storage operations
│   ├── raft/       # Raft consensus
│   ├── hashing/    # Consistent hashing
│   └── utils/      # Utility functions
├── pkg/            # Public packages
├── scripts/        # Build and deployment scripts
├── configs/        # Configuration files
└── docs/           # Documentation
```

### Testing

Run the test suite:
```bash
make test
```

Run integration tests:
```bash
make test-integration
```

### Performance Testing

Run benchmarks:
```bash
make benchmark
```

## License

MIT License - see LICENSE file for details. 