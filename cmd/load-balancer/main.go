package main

import (
	"context"
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/filesync/internal/metadata"
	"github.com/filesync/internal/server"
	"github.com/filesync/internal/storage"
	"github.com/filesync/proto"
	"github.com/sirupsen/logrus"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/reflection"
)

var (
	port           = flag.Int("port", 8080, "gRPC server port")
	metadataNodes  = flag.String("metadata-nodes", "", "Comma-separated list of metadata node addresses")
	storageNodes   = flag.String("storage-nodes", "", "Comma-separated list of storage node addresses")
	replicationFactor = flag.Int("replication-factor", 3, "Number of replicas per file")
	chunkSize      = flag.Int("chunk-size", 1024*1024, "File chunk size in bytes")
	logLevel       = flag.String("log-level", "info", "Log level (debug, info, warn, error)")
)

type LoadBalancer struct {
	logger            *logrus.Logger
	metadataServices  map[string]proto.MetadataServiceClient
	storageServices   map[string]*storage.Service
	fileSyncService   *server.FileSyncService
	mu                sync.RWMutex
}

func main() {
	flag.Parse()

	// Configure logging
	level, err := logrus.ParseLevel(*logLevel)
	if err != nil {
		logrus.Fatalf("Invalid log level: %v", err)
	}
	logrus.SetLevel(level)
	logrus.SetFormatter(&logrus.TextFormatter{
		FullTimestamp: true,
	})

	logger := logrus.New()
	logger.SetLevel(level)

	logger.Infof("Starting load balancer on port %d", *port)
	logger.Infof("Metadata nodes: %s", *metadataNodes)
	logger.Infof("Storage nodes: %s", *storageNodes)

	// Parse node addresses
	metadataNodeList := parseNodeList(*metadataNodes)
	storageNodeList := parseNodeList(*storageNodes)

	if len(metadataNodeList) == 0 {
		logger.Fatal("No metadata nodes specified")
	}

	if len(storageNodeList) == 0 {
		logger.Fatal("No storage nodes specified")
	}

	// Create load balancer
	lb := &LoadBalancer{
		logger:           logger,
		metadataServices: make(map[string]proto.MetadataServiceClient),
		storageServices:  make(map[string]*storage.Service),
	}

	// Connect to metadata nodes
	if err := lb.connectToMetadataNodes(metadataNodeList); err != nil {
		logger.Fatalf("Failed to connect to metadata nodes: %v", err)
	}

	// Connect to storage nodes
	if err := lb.connectToStorageNodes(storageNodeList); err != nil {
		logger.Fatalf("Failed to connect to storage nodes: %v", err)
	}

	// Create file sync service
	lb.fileSyncService = server.NewFileSyncService(
		nil, // We'll use the load balancer's metadata service
		lb.storageServices,
		*replicationFactor,
		*chunkSize,
	)

	// Create gRPC server
	grpcServer := grpc.NewServer(
		grpc.UnaryInterceptor(lb.loggingInterceptor()),
		grpc.StreamInterceptor(lb.streamLoggingInterceptor()),
	)

	// Register services
	proto.RegisterFileSyncServiceServer(grpcServer, lb.fileSyncService)
	proto.RegisterMetadataServiceServer(grpcServer, lb)
	proto.RegisterStorageServiceServer(grpcServer, lb)

	// Enable reflection for debugging
	reflection.Register(grpcServer)

	// Start gRPC server
	listener, err := net.Listen("tcp", fmt.Sprintf(":%d", *port))
	if err != nil {
		logger.Fatalf("Failed to listen on port %d: %v", *port, err)
	}

	go func() {
		logger.Infof("Starting gRPC server on port %d", *port)
		if err := grpcServer.Serve(listener); err != nil {
			logger.Fatalf("Failed to serve gRPC: %v", err)
		}
	}()

	// Start health check server
	go lb.startHealthServer()

	// Wait for shutdown signal
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	<-sigCh
	logger.Info("Received shutdown signal")

	// Graceful shutdown
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Stop gRPC server
	grpcServer.GracefulStop()

	logger.Info("Load balancer stopped")
}

// parseNodeList parses a comma-separated list of node addresses
func parseNodeList(nodes string) []string {
	if nodes == "" {
		return nil
	}
	
	nodeList := strings.Split(nodes, ",")
	for i, node := range nodeList {
		nodeList[i] = strings.TrimSpace(node)
	}
	return nodeList
}

// connectToMetadataNodes connects to all metadata nodes
func (lb *LoadBalancer) connectToMetadataNodes(nodes []string) error {
	for _, nodeAddr := range nodes {
		conn, err := grpc.Dial(nodeAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return fmt.Errorf("failed to connect to metadata node %s: %v", nodeAddr, err)
		}

		client := proto.NewMetadataServiceClient(conn)
		lb.metadataServices[nodeAddr] = client
		lb.logger.Infof("Connected to metadata node: %s", nodeAddr)
	}

	return nil
}

// connectToStorageNodes connects to all storage nodes
func (lb *LoadBalancer) connectToStorageNodes(nodes []string) error {
	for _, nodeAddr := range nodes {
		// For now, we'll create local storage services
		// In a real system, you would connect to remote storage nodes
		storageService, err := storage.NewService(fmt.Sprintf("./storage/%s", nodeAddr))
		if err != nil {
			return fmt.Errorf("failed to create storage service for node %s: %v", nodeAddr, err)
		}

		lb.storageServices[nodeAddr] = storageService
		lb.logger.Infof("Connected to storage node: %s", nodeAddr)
	}

	return nil
}

// startHealthServer starts a simple HTTP health check server
func (lb *LoadBalancer) startHealthServer() {
	http.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("healthy"))
	})

	http.HandleFunc("/status", func(w http.ResponseWriter, r *http.Request) {
		lb.mu.RLock()
		defer lb.mu.RUnlock()

		status := fmt.Sprintf("Load Balancer Status\n")
		status += fmt.Sprintf("Metadata nodes: %d\n", len(lb.metadataServices))
		status += fmt.Sprintf("Storage nodes: %d\n", len(lb.storageServices))

		w.WriteHeader(http.StatusOK)
		w.Write([]byte(status))
	})

	port := *port + 1000 // Use a different port for HTTP
	lb.logger.Infof("Starting health server on port %d", port)
	if err := http.ListenAndServe(fmt.Sprintf(":%d", port), nil); err != nil {
		lb.logger.Errorf("Health server failed: %v", err)
	}
}

// LoadBalancer implements MetadataServiceServer interface

func (lb *LoadBalancer) UpdateMetadata(ctx context.Context, req *proto.UpdateMetadataRequest) (*proto.UpdateMetadataResponse, error) {
	// Route to a metadata node (simple round-robin for now)
	lb.mu.RLock()
	var client proto.MetadataServiceClient
	for _, c := range lb.metadataServices {
		client = c
		break
	}
	lb.mu.RUnlock()

	if client == nil {
		return nil, fmt.Errorf("no metadata nodes available")
	}

	return client.UpdateMetadata(ctx, req)
}

func (lb *LoadBalancer) GetMetadata(ctx context.Context, req *proto.GetMetadataRequest) (*proto.GetMetadataResponse, error) {
	// Route to a metadata node
	lb.mu.RLock()
	var client proto.MetadataServiceClient
	for _, c := range lb.metadataServices {
		client = c
		break
	}
	lb.mu.RUnlock()

	if client == nil {
		return nil, fmt.Errorf("no metadata nodes available")
	}

	return client.GetMetadata(ctx, req)
}

func (lb *LoadBalancer) DeleteMetadata(ctx context.Context, req *proto.DeleteMetadataRequest) (*proto.DeleteMetadataResponse, error) {
	// Route to a metadata node
	lb.mu.RLock()
	var client proto.MetadataServiceClient
	for _, c := range lb.metadataServices {
		client = c
		break
	}
	lb.mu.RUnlock()

	if client == nil {
		return nil, fmt.Errorf("no metadata nodes available")
	}

	return client.DeleteMetadata(ctx, req)
}

func (lb *LoadBalancer) ListMetadata(ctx context.Context, req *proto.ListMetadataRequest) (*proto.ListMetadataResponse, error) {
	// Route to a metadata node
	lb.mu.RLock()
	var client proto.MetadataServiceClient
	for _, c := range lb.metadataServices {
		client = c
		break
	}
	lb.mu.RUnlock()

	if client == nil {
		return nil, fmt.Errorf("no metadata nodes available")
	}

	return client.ListMetadata(ctx, req)
}

func (lb *LoadBalancer) GetClusterStatus(ctx context.Context, req *proto.GetClusterStatusRequest) (*proto.GetClusterStatusResponse, error) {
	// Route to a metadata node
	lb.mu.RLock()
	var client proto.MetadataServiceClient
	for _, c := range lb.metadataServices {
		client = c
		break
	}
	lb.mu.RUnlock()

	if client == nil {
		return nil, fmt.Errorf("no metadata nodes available")
	}

	return client.GetClusterStatus(ctx, req)
}

// LoadBalancer implements StorageServiceServer interface

func (lb *LoadBalancer) StoreChunk(ctx context.Context, req *proto.StoreChunkRequest) (*proto.StoreChunkResponse, error) {
	// Route to a storage node (simple round-robin for now)
	lb.mu.RLock()
	var storageService *storage.Service
	for _, s := range lb.storageServices {
		storageService = s
		break
	}
	lb.mu.RUnlock()

	if storageService == nil {
		return nil, fmt.Errorf("no storage nodes available")
	}

	return storageService.StoreChunk(ctx, req)
}

func (lb *LoadBalancer) RetrieveChunk(ctx context.Context, req *proto.RetrieveChunkRequest) (*proto.RetrieveChunkResponse, error) {
	// Route to a storage node
	lb.mu.RLock()
	var storageService *storage.Service
	for _, s := range lb.storageServices {
		storageService = s
		break
	}
	lb.mu.RUnlock()

	if storageService == nil {
		return nil, fmt.Errorf("no storage nodes available")
	}

	return storageService.RetrieveChunk(ctx, req)
}

func (lb *LoadBalancer) DeleteChunk(ctx context.Context, req *proto.DeleteChunkRequest) (*proto.DeleteChunkResponse, error) {
	// Route to a storage node
	lb.mu.RLock()
	var storageService *storage.Service
	for _, s := range lb.storageServices {
		storageService = s
		break
	}
	lb.mu.RUnlock()

	if storageService == nil {
		return nil, fmt.Errorf("no storage nodes available")
	}

	return storageService.DeleteChunk(ctx, req)
}

func (lb *LoadBalancer) GetStorageStatus(ctx context.Context, req *proto.GetStorageStatusRequest) (*proto.GetStorageStatusResponse, error) {
	// Route to a storage node
	lb.mu.RLock()
	var storageService *storage.Service
	for _, s := range lb.storageServices {
		storageService = s
		break
	}
	lb.mu.RUnlock()

	if storageService == nil {
		return nil, fmt.Errorf("no storage nodes available")
	}

	return storageService.GetStorageStatus(ctx, req)
}

// Interceptors

func (lb *LoadBalancer) loggingInterceptor() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (interface{}, error) {
		start := time.Now()
		
		lb.logger.Debugf("gRPC request: %s", info.FullMethod)
		
		resp, err := handler(ctx, req)
		
		duration := time.Since(start)
		if err != nil {
			lb.logger.Errorf("gRPC request failed: %s, duration: %v, error: %v", info.FullMethod, duration, err)
		} else {
			lb.logger.Debugf("gRPC request completed: %s, duration: %v", info.FullMethod, duration)
		}
		
		return resp, err
	}
}

func (lb *LoadBalancer) streamLoggingInterceptor() grpc.StreamServerInterceptor {
	return func(srv interface{}, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		start := time.Now()
		
		lb.logger.Debugf("gRPC stream request: %s", info.FullMethod)
		
		err := handler(srv, ss)
		
		duration := time.Since(start)
		if err != nil {
			lb.logger.Errorf("gRPC stream request failed: %s, duration: %v, error: %v", info.FullMethod, duration, err)
		} else {
			lb.logger.Debugf("gRPC stream request completed: %s, duration: %v", info.FullMethod, duration)
		}
		
		return err
	}
} 