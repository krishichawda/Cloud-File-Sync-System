package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/filesync/proto"
	"github.com/sirupsen/logrus"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

var (
	serverAddr = flag.String("server", "localhost:8080", "Server address")
	watchDir   = flag.String("watch-dir", "", "Directory to watch for changes")
	logLevel   = flag.String("log-level", "info", "Log level (debug, info, warn, error)")
)

type Client struct {
	conn   *grpc.ClientConn
	client proto.FileSyncServiceClient
	logger *logrus.Logger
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

	// Create client
	client, err := NewClient(*serverAddr, logger)
	if err != nil {
		logger.Fatalf("Failed to create client: %v", err)
	}
	defer client.Close()

	// Parse command line arguments
	args := flag.Args()
	if len(args) == 0 {
		printUsage()
		return
	}

	command := args[0]
	switch command {
	case "upload":
		if len(args) < 2 {
			logger.Fatal("upload command requires a file path")
		}
		filePath := args[1]
		if err := client.UploadFile(filePath); err != nil {
			logger.Fatalf("Failed to upload file: %v", err)
		}

	case "download":
		if len(args) < 3 {
			logger.Fatal("download command requires file path and destination")
		}
		filePath := args[1]
		destPath := args[2]
		if err := client.DownloadFile(filePath, destPath); err != nil {
			logger.Fatalf("Failed to download file: %v", err)
		}

	case "delete":
		if len(args) < 2 {
			logger.Fatal("delete command requires a file path")
		}
		filePath := args[1]
		if err := client.DeleteFile(filePath); err != nil {
			logger.Fatalf("Failed to delete file: %v", err)
		}

	case "list":
		dirPath := "/"
		if len(args) > 1 {
			dirPath = args[1]
		}
		if err := client.ListFiles(dirPath); err != nil {
			logger.Fatalf("Failed to list files: %v", err)
		}

	case "info":
		if len(args) < 2 {
			logger.Fatal("info command requires a file path")
		}
		filePath := args[1]
		if err := client.GetFileInfo(filePath); err != nil {
			logger.Fatalf("Failed to get file info: %v", err)
		}

	case "watch":
		if *watchDir == "" {
			logger.Fatal("watch command requires --watch-dir flag")
		}
		if err := client.WatchFiles(*watchDir); err != nil {
			logger.Fatalf("Failed to watch files: %v", err)
		}

	case "sync":
		if len(args) < 3 {
			logger.Fatal("sync command requires local and remote paths")
		}
		localPath := args[1]
		remotePath := args[2]
		if err := client.SyncDirectory(localPath, remotePath); err != nil {
			logger.Fatalf("Failed to sync directory: %v", err)
		}

	default:
		logger.Fatalf("Unknown command: %s", command)
	}
}

// NewClient creates a new client
func NewClient(serverAddr string, logger *logrus.Logger) (*Client, error) {
	conn, err := grpc.Dial(serverAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, fmt.Errorf("failed to connect to server: %v", err)
	}

	client := proto.NewFileSyncServiceClient(conn)

	return &Client{
		conn:   conn,
		client: client,
		logger: logger,
	}, nil
}

// Close closes the client connection
func (c *Client) Close() error {
	return c.conn.Close()
}

// UploadFile uploads a file to the server
func (c *Client) UploadFile(filePath string) error {
	c.logger.Infof("Uploading file: %s", filePath)

	// Read file
	fileData, err := os.ReadFile(filePath)
	if err != nil {
		return fmt.Errorf("failed to read file: %v", err)
	}

	// Create metadata
	metadata := &proto.FileMetadata{
		FilePath: filePath,
		FileName: filepath.Base(filePath),
		FileSize: int64(len(fileData)),
	}

	// Upload file
	req := &proto.UploadFileRequest{
		FilePath: filePath,
		FileData: fileData,
		Metadata: metadata,
		Overwrite: true,
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	resp, err := c.client.UploadFile(ctx, req)
	if err != nil {
		return fmt.Errorf("upload failed: %v", err)
	}

	c.logger.Infof("File uploaded successfully: %s", resp.FileId)
	c.logger.Infof("Storage nodes: %v", resp.StorageNodes)

	return nil
}

// DownloadFile downloads a file from the server
func (c *Client) DownloadFile(filePath, destPath string) error {
	c.logger.Infof("Downloading file: %s to %s", filePath, destPath)

	// Download file
	req := &proto.DownloadFileRequest{
		FilePath: filePath,
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	resp, err := c.client.DownloadFile(ctx, req)
	if err != nil {
		return fmt.Errorf("download failed: %v", err)
	}

	// Write file
	if err := os.WriteFile(destPath, resp.FileData, 0644); err != nil {
		return fmt.Errorf("failed to write file: %v", err)
	}

	c.logger.Infof("File downloaded successfully: %s", destPath)
	c.logger.Infof("File size: %d bytes", resp.Metadata.FileSize)

	return nil
}

// DeleteFile deletes a file from the server
func (c *Client) DeleteFile(filePath string) error {
	c.logger.Infof("Deleting file: %s", filePath)

	req := &proto.DeleteFileRequest{
		FilePath: filePath,
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	resp, err := c.client.DeleteFile(ctx, req)
	if err != nil {
		return fmt.Errorf("delete failed: %v", err)
	}

	c.logger.Infof("File deleted successfully: %s", resp.Message)

	return nil
}

// ListFiles lists files in a directory
func (c *Client) ListFiles(dirPath string) error {
	c.logger.Infof("Listing files in: %s", dirPath)

	req := &proto.ListFilesRequest{
		DirectoryPath: dirPath,
		Recursive:     false,
		Limit:         100,
		Offset:        0,
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	resp, err := c.client.ListFiles(ctx, req)
	if err != nil {
		return fmt.Errorf("list failed: %v", err)
	}

	fmt.Printf("Files in %s:\n", dirPath)
	fmt.Printf("Total: %d files\n\n", resp.TotalCount)

	for _, file := range resp.Files {
		fmt.Printf("%s (%d bytes) - %s\n", file.FileName, file.FileSize, file.ModifiedAt.AsTime().Format(time.RFC3339))
	}

	return nil
}

// GetFileInfo gets information about a file
func (c *Client) GetFileInfo(filePath string) error {
	c.logger.Infof("Getting file info: %s", filePath)

	req := &proto.GetFileMetadataRequest{
		FilePath: filePath,
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	resp, err := c.client.GetFileMetadata(ctx, req)
	if err != nil {
		return fmt.Errorf("get file info failed: %v", err)
	}

	metadata := resp.Metadata
	fmt.Printf("File: %s\n", metadata.FileName)
	fmt.Printf("Path: %s\n", metadata.FilePath)
	fmt.Printf("Size: %d bytes\n", metadata.FileSize)
	fmt.Printf("Type: %s\n", metadata.ContentType)
	fmt.Printf("Hash: %s\n", metadata.ContentHash)
	fmt.Printf("Created: %s\n", metadata.CreatedAt.AsTime().Format(time.RFC3339))
	fmt.Printf("Modified: %s\n", metadata.ModifiedAt.AsTime().Format(time.RFC3339))
	fmt.Printf("Accessed: %s\n", metadata.AccessedAt.AsTime().Format(time.RFC3339))
	fmt.Printf("Replication: %d\n", metadata.ReplicationFactor)
	fmt.Printf("Storage nodes: %v\n", metadata.StorageNodes)

	return nil
}

// WatchFiles watches for file changes
func (c *Client) WatchFiles(watchDir string) error {
	c.logger.Infof("Watching directory: %s", watchDir)

	req := &proto.WatchFilesRequest{
		Directories: []string{watchDir},
		Recursive:   true,
	}

	ctx, cancel := context.WithTimeout(context.Background(), 24*time.Hour) // Watch for 24 hours
	defer cancel()

	stream, err := c.client.WatchFiles(ctx, req)
	if err != nil {
		return fmt.Errorf("watch failed: %v", err)
	}

	c.logger.Info("Watching for file changes... (press Ctrl+C to stop)")

	for {
		event, err := stream.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			return fmt.Errorf("failed to receive event: %v", err)
		}

		fmt.Printf("[%s] %s: %s\n", 
			event.Timestamp.AsTime().Format(time.RFC3339),
			event.ChangeType.String(),
			event.FilePath)
	}

	return nil
}

// SyncDirectory syncs a directory
func (c *Client) SyncDirectory(localPath, remotePath string) error {
	c.logger.Infof("Syncing directory: %s -> %s", localPath, remotePath)

	req := &proto.SyncDirectoryRequest{
		LocalPath:    localPath,
		RemotePath:   remotePath,
		Bidirectional: false,
		DeleteRemote:  false,
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Minute)
	defer cancel()

	stream, err := c.client.SyncDirectory(ctx, req)
	if err != nil {
		return fmt.Errorf("sync failed: %v", err)
	}

	for {
		progress, err := stream.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			return fmt.Errorf("failed to receive progress: %v", err)
		}

		fmt.Printf("[%s] %s: %s (%d%%)\n",
			progress.Timestamp.AsTime().Format(time.RFC3339),
			progress.Status.String(),
			progress.Message,
			progress.ProgressPercent)
	}

	return nil
}

// printUsage prints usage information
func printUsage() {
	fmt.Println("FileSync Client")
	fmt.Println()
	fmt.Println("Usage:")
	fmt.Println("  client [flags] <command> [arguments]")
	fmt.Println()
	fmt.Println("Commands:")
	fmt.Println("  upload <file>                    Upload a file")
	fmt.Println("  download <file> <destination>    Download a file")
	fmt.Println("  delete <file>                    Delete a file")
	fmt.Println("  list [directory]                 List files in directory")
	fmt.Println("  info <file>                      Get file information")
	fmt.Println("  watch                            Watch for file changes (requires --watch-dir)")
	fmt.Println("  sync <local> <remote>            Sync a directory")
	fmt.Println()
	fmt.Println("Flags:")
	fmt.Println("  --server <address>               Server address (default: localhost:8080)")
	fmt.Println("  --watch-dir <directory>          Directory to watch for changes")
	fmt.Println("  --log-level <level>              Log level (debug, info, warn, error)")
	fmt.Println()
	fmt.Println("Examples:")
	fmt.Println("  client upload document.txt")
	fmt.Println("  client download /documents/file.txt ./local-file.txt")
	fmt.Println("  client list /documents")
	fmt.Println("  client watch --watch-dir ./sync")
} 