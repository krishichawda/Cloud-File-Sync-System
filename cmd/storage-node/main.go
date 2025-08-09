package main

import (
	"context"
	"flag"
	"fmt"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/filesync/internal/storage"
	"github.com/filesync/proto"
	"github.com/sirupsen/logrus"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"
)

var (
	port     = flag.Int("port", 60051, "gRPC server port")
	dataDir  = flag.String("data-dir", "./storage", "Data directory for file chunks")
	nodeID   = flag.String("node-id", "", "Node ID (auto-generated if empty)")
	logLevel = flag.String("log-level", "info", "Log level (debug, info, warn, error)")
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

	logger.Infof("Starting storage node: %s", *nodeID)
	logger.Infof("gRPC port: %d", *port)
	logger.Infof("Data directory: %s", *dataDir)

	// Create storage service
	storageService, err := storage.NewService(*dataDir)
	if err != nil {
		logger.Fatalf("Failed to create storage service: %v", err)
	}

	// Create gRPC server
	grpcServer := grpc.NewServer(
		grpc.UnaryInterceptor(loggingInterceptor(logger)),
		grpc.StreamInterceptor(streamLoggingInterceptor(logger)),
	)

	// Register services
	proto.RegisterStorageServiceServer(grpcServer, storageService)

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

	// Start periodic cleanup
	go periodicCleanup(storageService, logger)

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

	logger.Info("Storage node stopped")
}

// periodicCleanup runs periodic cleanup tasks
func periodicCleanup(storageService *storage.Service, logger *logrus.Logger) {
	ticker := time.NewTicker(1 * time.Hour) // Run every hour
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			logger.Info("Starting periodic cleanup")
			
			// Cleanup orphaned chunks
			if err := storageService.CleanupOrphanedChunks(); err != nil {
				logger.Errorf("Failed to cleanup orphaned chunks: %v", err)
			}

			// Log storage statistics
			stats := storageService.GetStorageStats()
			logger.Infof("Storage stats - Total: %d bytes, Used: %d bytes, Available: %d bytes, Chunks: %d",
				stats.TotalSpace, stats.UsedSpace, stats.AvailableSpace, stats.ChunkCount)
		}
	}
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