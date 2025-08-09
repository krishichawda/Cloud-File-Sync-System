package server

import (
	"context"
	"crypto/md5"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/filesync/proto"
	"github.com/filesync/internal/hashing"
	"github.com/filesync/internal/metadata"
	"github.com/filesync/internal/storage"
	"github.com/sirupsen/logrus"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// FileSyncService implements the FileSyncService gRPC interface
type FileSyncService struct {
	proto.UnimplementedFileSyncServiceServer
	logger            *logrus.Logger
	metadataService   *metadata.Service
	storageServices   map[string]*storage.Service
	hashRing          *hashing.Ring
	chunkSize         int
	replicationFactor int
	mu                sync.RWMutex
}

// NewFileSyncService creates a new file sync service
func NewFileSyncService(
	metadataService *metadata.Service,
	storageServices map[string]*storage.Service,
	replicationFactor int,
	chunkSize int,
) *FileSyncService {
	// Create consistent hash ring
	hashRing := hashing.NewRing(100) // 100 virtual nodes per physical node

	// Add storage nodes to the ring
	for nodeID, storageService := range storageServices {
		node := &hashing.Node{
			ID:       nodeID,
			Address:  nodeID, // In a real system, this would be the actual address
			Weight:   1,
			Metadata: make(map[string]string),
		}
		hashRing.AddNode(node)
	}

	service := &FileSyncService{
		logger:            logrus.New(),
		metadataService:   metadataService,
		storageServices:   storageServices,
		hashRing:          hashRing,
		chunkSize:         chunkSize,
		replicationFactor: replicationFactor,
	}

	return service
}

// UploadFile uploads a file to the system
func (s *FileSyncService) UploadFile(ctx context.Context, req *proto.UploadFileRequest) (*proto.UploadFileResponse, error) {
	s.logger.Infof("UploadFile called for file: %s", req.FilePath)

	// Validate request
	if req.FilePath == "" {
		return nil, status.Error(codes.InvalidArgument, "file path is required")
	}

	if len(req.FileData) == 0 {
		return nil, status.Error(codes.InvalidArgument, "file data is required")
	}

	// Generate file ID if not provided
	fileID := req.Metadata.GetFileId()
	if fileID == "" {
		fileID = s.generateFileID(req.FilePath, req.FileData)
	}

	// Calculate file hash
	fileHash := s.calculateHash(req.FileData)

	// Create or update metadata
	metadata := &proto.FileMetadata{
		FileId:           fileID,
		FilePath:         req.FilePath,
		FileName:         filepath.Base(req.FilePath),
		FileSize:         int64(len(req.FileData)),
		ContentHash:      fileHash,
		ContentType:      s.detectContentType(req.FilePath),
		CreatedAt:        timestamppb.Now(),
		ModifiedAt:       timestamppb.Now(),
		AccessedAt:       timestamppb.Now(),
		ReplicationFactor: int32(s.replicationFactor),
		Tags:             req.Metadata.GetTags(),
		Attributes:       req.Metadata.GetAttributes(),
	}

	// Split file into chunks
	chunks := s.splitIntoChunks(req.FileData, fileID)
	storageNodes := make([]string, 0)

	// Store chunks with replication
	for i, chunk := range chunks {
		chunkID := fmt.Sprintf("%s-chunk-%d", fileID, i)
		
		// Get storage nodes for this chunk
		nodes := s.hashRing.GetNodesForFile(chunkID, s.replicationFactor)
		if len(nodes) == 0 {
			return nil, status.Errorf(codes.Internal, "no storage nodes available for chunk %s", chunkID)
		}

		// Store chunk on multiple nodes
		successCount := 0
		for _, node := range nodes {
			storageService, exists := s.storageServices[node.ID]
			if !exists {
				s.logger.Warnf("Storage service not found for node: %s", node.ID)
				continue
			}

			// Store chunk
			storeReq := &proto.StoreChunkRequest{
				ChunkId:    chunkID,
				ChunkData:  chunk,
				FileId:     fileID,
				ChunkIndex: int32(i),
				TotalChunks: int32(len(chunks)),
			}

			_, err := storageService.StoreChunk(ctx, storeReq)
			if err != nil {
				s.logger.Warnf("Failed to store chunk %s on node %s: %v", chunkID, node.ID, err)
				continue
			}

			successCount++
			storageNodes = append(storageNodes, node.Address)
		}

		if successCount == 0 {
			return nil, status.Errorf(codes.Internal, "failed to store chunk %s on any node", chunkID)
		}
	}

	// Update metadata with storage nodes
	metadata.StorageNodes = storageNodes

	// Save metadata
	updateReq := &proto.UpdateMetadataRequest{
		Metadata:         metadata,
		CreateIfNotExists: true,
	}

	_, err := s.metadataService.UpdateMetadata(ctx, updateReq)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "failed to update metadata: %v", err)
	}

	return &proto.UploadFileResponse{
		FileId:       fileID,
		Status:       "success",
		Message:      "File uploaded successfully",
		StorageNodes: storageNodes,
	}, nil
}

// DownloadFile downloads a file from the system
func (s *FileSyncService) DownloadFile(ctx context.Context, req *proto.DownloadFileRequest) (*proto.DownloadFileResponse, error) {
	s.logger.Infof("DownloadFile called for file: %s", req.FilePath)

	// Validate request
	if req.FilePath == "" && req.FileId == "" {
		return nil, status.Error(codes.InvalidArgument, "either file path or file ID is required")
	}

	// Get file metadata
	var metadata *proto.FileMetadata
	var err error

	if req.FileId != "" {
		getReq := &proto.GetMetadataRequest{FileId: req.FileId}
		resp, err := s.metadataService.GetMetadata(ctx, getReq)
		if err != nil {
			return nil, status.Errorf(codes.NotFound, "metadata not found: %v", err)
		}
		metadata = resp.Metadata
	} else {
		getReq := &proto.GetMetadataRequest{FilePath: req.FilePath}
		resp, err := s.metadataService.GetMetadata(ctx, getReq)
		if err != nil {
			return nil, status.Errorf(codes.NotFound, "metadata not found: %v", err)
		}
		metadata = resp.Metadata
	}

	// Calculate number of chunks
	numChunks := (metadata.FileSize + int64(s.chunkSize) - 1) / int64(s.chunkSize)
	fileData := make([]byte, 0, metadata.FileSize)

	// Retrieve chunks
	for i := int32(0); i < numChunks; i++ {
		chunkID := fmt.Sprintf("%s-chunk-%d", metadata.FileId, i)
		
		// Try to retrieve chunk from any available storage node
		var chunkData []byte
		var retrieveErr error

		for _, nodeAddr := range metadata.StorageNodes {
			storageService, exists := s.storageServices[nodeAddr]
			if !exists {
				continue
			}

			retrieveReq := &proto.RetrieveChunkRequest{
				ChunkId:    chunkID,
				FileId:     metadata.FileId,
				ChunkIndex: i,
			}

			resp, err := storageService.RetrieveChunk(ctx, retrieveReq)
			if err != nil {
				retrieveErr = err
				continue
			}

			chunkData = resp.ChunkData
			break
		}

		if chunkData == nil {
			return nil, status.Errorf(codes.Internal, "failed to retrieve chunk %s: %v", chunkID, retrieveErr)
		}

		fileData = append(fileData, chunkData...)
	}

	// Verify file hash
	calculatedHash := s.calculateHash(fileData)
	if calculatedHash != metadata.ContentHash {
		return nil, status.Error(codes.DataLoss, "file hash mismatch")
	}

	// Update access time
	metadata.AccessedAt = timestamppb.Now()
	updateReq := &proto.UpdateMetadataRequest{Metadata: metadata}
	s.metadataService.UpdateMetadata(ctx, updateReq)

	return &proto.DownloadFileResponse{
		FileData: fileData,
		Metadata: metadata,
		Status:   "success",
		Message:  "File downloaded successfully",
	}, nil
}

// DeleteFile deletes a file from the system
func (s *FileSyncService) DeleteFile(ctx context.Context, req *proto.DeleteFileRequest) (*proto.DeleteFileResponse, error) {
	s.logger.Infof("DeleteFile called for file: %s", req.FilePath)

	// Validate request
	if req.FilePath == "" && req.FileId == "" {
		return nil, status.Error(codes.InvalidArgument, "either file path or file ID is required")
	}

	// Get file metadata
	var metadata *proto.FileMetadata
	var err error

	if req.FileId != "" {
		getReq := &proto.GetMetadataRequest{FileId: req.FileId}
		resp, err := s.metadataService.GetMetadata(ctx, getReq)
		if err != nil {
			return nil, status.Errorf(codes.NotFound, "metadata not found: %v", err)
		}
		metadata = resp.Metadata
	} else {
		getReq := &proto.GetMetadataRequest{FilePath: req.FilePath}
		resp, err := s.metadataService.GetMetadata(ctx, getReq)
		if err != nil {
			return nil, status.Errorf(codes.NotFound, "metadata not found: %v", err)
		}
		metadata = resp.Metadata
	}

	// Calculate number of chunks
	numChunks := (metadata.FileSize + int64(s.chunkSize) - 1) / int64(s.chunkSize)

	// Delete chunks from all storage nodes
	for i := int32(0); i < numChunks; i++ {
		chunkID := fmt.Sprintf("%s-chunk-%d", metadata.FileId, i)
		
		for _, nodeAddr := range metadata.StorageNodes {
			storageService, exists := s.storageServices[nodeAddr]
			if !exists {
				continue
			}

			deleteReq := &proto.DeleteChunkRequest{
				ChunkId: chunkID,
				FileId:  metadata.FileId,
			}

			_, err := storageService.DeleteChunk(ctx, deleteReq)
			if err != nil {
				s.logger.Warnf("Failed to delete chunk %s from node %s: %v", chunkID, nodeAddr, err)
			}
		}
	}

	// Delete metadata
	deleteReq := &proto.DeleteMetadataRequest{
		FilePath: metadata.FilePath,
		FileId:   metadata.FileId,
	}

	_, err = s.metadataService.DeleteMetadata(ctx, deleteReq)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "failed to delete metadata: %v", err)
	}

	return &proto.DeleteFileResponse{
		Status:  "success",
		Message: "File deleted successfully",
	}, nil
}

// ListFiles lists files in a directory
func (s *FileSyncService) ListFiles(ctx context.Context, req *proto.ListFilesRequest) (*proto.ListFilesResponse, error) {
	s.logger.Infof("ListFiles called for directory: %s", req.DirectoryPath)

	// Validate request
	if req.DirectoryPath == "" {
		return nil, status.Error(codes.InvalidArgument, "directory path is required")
	}

	// List metadata with prefix
	listReq := &proto.ListMetadataRequest{
		Prefix: req.DirectoryPath,
		Limit:  req.Limit,
		Offset: req.Offset,
	}

	resp, err := s.metadataService.ListMetadata(ctx, listReq)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "failed to list metadata: %v", err)
	}

	// Convert metadata to file info
	files := make([]*proto.FileInfo, 0, len(resp.MetadataList))
	for _, metadata := range resp.MetadataList {
		fileInfo := &proto.FileInfo{
			FileId:      metadata.FileId,
			FilePath:    metadata.FilePath,
			FileName:    metadata.FileName,
			FileSize:    metadata.FileSize,
			IsDirectory: false, // For now, we don't support directories
			ModifiedAt:  metadata.ModifiedAt,
			ContentHash: metadata.ContentHash,
		}
		files = append(files, fileInfo)
	}

	return &proto.ListFilesResponse{
		Files:      files,
		Status:     "success",
		Message:    "Files listed successfully",
		TotalCount: resp.TotalCount,
	}, nil
}

// GetFileMetadata retrieves file metadata
func (s *FileSyncService) GetFileMetadata(ctx context.Context, req *proto.GetFileMetadataRequest) (*proto.GetFileMetadataResponse, error) {
	s.logger.Infof("GetFileMetadata called for file: %s", req.FilePath)

	// Validate request
	if req.FilePath == "" && req.FileId == "" {
		return nil, status.Error(codes.InvalidArgument, "either file path or file ID is required")
	}

	// Get metadata
	getReq := &proto.GetMetadataRequest{
		FilePath: req.FilePath,
		FileId:   req.FileId,
	}

	resp, err := s.metadataService.GetMetadata(ctx, getReq)
	if err != nil {
		return nil, status.Errorf(codes.NotFound, "metadata not found: %v", err)
	}

	return &proto.GetFileMetadataResponse{
		Metadata: resp.Metadata,
		Status:   "success",
		Message:  "Metadata retrieved successfully",
	}, nil
}

// WatchFiles watches for file changes (streaming)
func (s *FileSyncService) WatchFiles(req *proto.WatchFilesRequest, stream proto.FileSyncService_WatchFilesServer) error {
	s.logger.Infof("WatchFiles called for paths: %v", req.FilePaths)

	// This is a simplified implementation
	// In a real system, you would implement proper file watching with inotify/fsevents
	
	// For now, we'll just send a single event
	event := &proto.FileChangeEvent{
		FilePath:    "example.txt",
		ChangeType:  proto.FileChangeType_FILE_CHANGE_TYPE_CREATED,
		Timestamp:   timestamppb.Now(),
	}

	if err := stream.Send(event); err != nil {
		return status.Errorf(codes.Internal, "failed to send event: %v", err)
	}

	return nil
}

// SyncDirectory syncs a directory (streaming)
func (s *FileSyncService) SyncDirectory(req *proto.SyncDirectoryRequest, stream proto.FileSyncService_SyncDirectoryServer) error {
	s.logger.Infof("SyncDirectory called for local: %s, remote: %s", req.LocalPath, req.RemotePath)

	// This is a simplified implementation
	// In a real system, you would implement proper directory synchronization
	
	// Send progress updates
	progress := &proto.SyncProgress{
		FilePath:        "example.txt",
		Status:          proto.SyncStatus_SYNC_STATUS_IN_PROGRESS,
		ProgressPercent: 50,
		Message:         "Syncing files...",
		Timestamp:       timestamppb.Now(),
	}

	if err := stream.Send(progress); err != nil {
		return status.Errorf(codes.Internal, "failed to send progress: %v", err)
	}

	// Send completion
	progress.Status = proto.SyncStatus_SYNC_STATUS_COMPLETED
	progress.ProgressPercent = 100
	progress.Message = "Sync completed"
	progress.Timestamp = timestamppb.Now()

	if err := stream.Send(progress); err != nil {
		return status.Errorf(codes.Internal, "failed to send completion: %v", err)
	}

	return nil
}

// Helper methods

func (s *FileSyncService) generateFileID(filePath string, data []byte) string {
	// Generate a unique file ID based on path and content
	content := fmt.Sprintf("%s-%d-%s", filePath, len(data), s.calculateHash(data))
	hash := md5.Sum([]byte(content))
	return hex.EncodeToString(hash[:])
}

func (s *FileSyncService) calculateHash(data []byte) string {
	hash := md5.Sum(data)
	return hex.EncodeToString(hash[:])
}

func (s *FileSyncService) detectContentType(filePath string) string {
	ext := strings.ToLower(filepath.Ext(filePath))
	
	contentTypes := map[string]string{
		".txt":  "text/plain",
		".pdf":  "application/pdf",
		".jpg":  "image/jpeg",
		".jpeg": "image/jpeg",
		".png":  "image/png",
		".gif":  "image/gif",
		".mp4":  "video/mp4",
		".mp3":  "audio/mpeg",
		".zip":  "application/zip",
		".tar":  "application/x-tar",
		".gz":   "application/gzip",
	}

	if contentType, exists := contentTypes[ext]; exists {
		return contentType
	}
	
	return "application/octet-stream"
}

func (s *FileSyncService) splitIntoChunks(data []byte, fileID string) [][]byte {
	var chunks [][]byte
	
	for i := 0; i < len(data); i += s.chunkSize {
		end := i + s.chunkSize
		if end > len(data) {
			end = len(data)
		}
		chunks = append(chunks, data[i:end])
	}
	
	return chunks
} 