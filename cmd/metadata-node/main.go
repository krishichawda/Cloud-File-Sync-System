package main

import (
	"context"
	"flag"
	"fmt"
	"net"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/filesync/internal/metadata"
	"github.com/filesync/internal/raft"
	"github.com/filesync/proto"
	"github.com/sirupsen/logrus"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"
)

var (
	port      = flag.Int("port", 50051, "gRPC server port")
	raftPort  = flag.Int("raft-port", 50052, "Raft consensus port")
	dataDir   = flag.String("data-dir", "./data", "Data directory for Raft logs")
	nodeID    = flag.String("node-id", "", "Node ID (auto-generated if empty)")
	peers     = flag.String("peers", "", "Comma-separated list of peer addresses")
	logLevel  = flag.String("log-level", "info", "Log level (debug, info, warn, error)")
)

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

	// Generate node ID if not provided
	if *nodeID == "" {
		hostname, err := os.Hostname()
		if err != nil {
			logger.Fatalf("Failed to get hostname: %v", err)
		}
		*nodeID = fmt.Sprintf("%s-%d", hostname, *port)
	}

	logger.Infof("Starting metadata node: %s", *nodeID)
	logger.Infof("gRPC port: %d", *port)
	logger.Infof("Raft port: %d", *raftPort)
	logger.Infof("Data directory: %s", *dataDir)

	// Parse peers
	var peerList []string
	if *peers != "" {
		peerList = strings.Split(*peers, ",")
		for i, peer := range peerList {
			peerList[i] = strings.TrimSpace(peer)
		}
	}

	// Create Raft configuration
	raftConfig := &raft.Config{
		NodeID:      *nodeID,
		DataDir:     *dataDir,
		BindAddr:    fmt.Sprintf(":%d", *raftPort),
		Peers:       peerList,
		Heartbeat:   100 * time.Millisecond,
		Election:    1000 * time.Millisecond,
		CommitDelay: 50 * time.Millisecond,
		MaxLogSize:  1024 * 1024, // 1MB
	}

	// Create metadata service
	metadataService, err := metadata.NewService(raftConfig)
	if err != nil {
		logger.Fatalf("Failed to create metadata service: %v", err)
	}

	// Create gRPC server
	grpcServer := grpc.NewServer(
		grpc.UnaryInterceptor(loggingInterceptor(logger)),
		grpc.StreamInterceptor(streamLoggingInterceptor(logger)),
	)

	// Register services
	proto.RegisterMetadataServiceServer(grpcServer, metadataService)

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

	// Stop metadata service
	if err := metadataService.Stop(); err != nil {
		logger.Errorf("Failed to stop metadata service: %v", err)
	}

	logger.Info("Metadata node stopped")
}

// loggingInterceptor logs gRPC requests
func loggingInterceptor(logger *logrus.Logger) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (interface{}, error) {
		start := time.Now()
		
		logger.Debugf("gRPC request: %s", info.FullMethod)
		
		resp, err := handler(ctx, req)
		
		duration := time.Since(start)
		if err != nil {
			logger.Errorf("gRPC request failed: %s, duration: %v, error: %v", info.FullMethod, duration, err)
		} else {
			logger.Debugf("gRPC request completed: %s, duration: %v", info.FullMethod, duration)
		}
		
		return resp, err
	}
}

// streamLoggingInterceptor logs gRPC stream requests
func streamLoggingInterceptor(logger *logrus.Logger) grpc.StreamServerInterceptor {
	return func(srv interface{}, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		start := time.Now()
		
		logger.Debugf("gRPC stream request: %s", info.FullMethod)
		
		err := handler(srv, ss)
		
		duration := time.Since(start)
		if err != nil {
			logger.Errorf("gRPC stream request failed: %s, duration: %v, error: %v", info.FullMethod, duration, err)
		} else {
			logger.Debugf("gRPC stream request completed: %s, duration: %v", info.FullMethod, duration)
		}
		
		return err
	}
} 