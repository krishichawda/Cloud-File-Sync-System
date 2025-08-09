package metadata

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/filesync/proto"
	"github.com/filesync/internal/raft"
	"github.com/sirupsen/logrus"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// Service implements the MetadataService gRPC interface
type Service struct {
	proto.UnimplementedMetadataServiceServer
	raft     *raft.RelaxedRaft
	logger   *logrus.Logger
	mu       sync.RWMutex
	metadata map[string]*proto.FileMetadata
	index    map[string]string // file_path -> file_id mapping
}

// NewService creates a new metadata service
func NewService(raftConfig *raft.Config) (*Service, error) {
	relaxedRaft, err := raft.NewRelaxedRaft(raftConfig)
	if err != nil {
		return nil, fmt.Errorf("failed to create relaxed raft: %w", err)
	}

	service := &Service{
		raft:     relaxedRaft,
		logger:   logrus.New(),
		metadata: make(map[string]*proto.FileMetadata),
		index:    make(map[string]string),
	}

	if err := relaxedRaft.Start(); err != nil {
		return nil, fmt.Errorf("failed to start raft: %w", err)
	}

	return service, nil
}

// UpdateMetadata creates or updates file metadata
func (s *Service) UpdateMetadata(ctx context.Context, req *proto.UpdateMetadataRequest) (*proto.UpdateMetadataResponse, error) {
	s.logger.Infof("UpdateMetadata called for file: %s", req.Metadata.FilePath)

	// Validate request
	if req.Metadata == nil {
		return nil, status.Error(codes.InvalidArgument, "metadata is required")
	}

	if req.Metadata.FilePath == "" {
		return nil, status.Error(codes.InvalidArgument, "file path is required")
	}

	// Check if we're the leader
	if !s.raft.IsLeader() {
		leader := s.raft.GetLeader()
		return nil, status.Errorf(codes.FailedPrecondition, "not leader, current leader: %s", leader)
	}

	// Prepare the command
	command := &MetadataCommand{
		Type:     "update_metadata",
		Metadata: req.Metadata,
		CreateIfNotExists: req.CreateIfNotExists,
	}

	commandBytes, err := json.Marshal(command)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "failed to marshal command: %v", err)
	}

	// Apply to Raft
	result, err := s.raft.Apply(commandBytes, 5*time.Second)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "failed to apply command: %v", err)
	}

	// Update local state
	s.mu.Lock()
	s.metadata[req.Metadata.FileId] = req.Metadata
	s.index[req.Metadata.FilePath] = req.Metadata.FileId
	s.mu.Unlock()

	response := &proto.UpdateMetadataResponse{
		Status:  "success",
		Message: "Metadata updated successfully",
		FileId:  req.Metadata.FileId,
	}

	if result != nil {
		if fileID, ok := result.(string); ok {
			response.FileId = fileID
		}
	}

	return response, nil
}

// GetMetadata retrieves metadata for a file
func (s *Service) GetMetadata(ctx context.Context, req *proto.GetMetadataRequest) (*proto.GetMetadataResponse, error) {
	s.logger.Infof("GetMetadata called for file: %s", req.FilePath)

	// Validate request
	if req.FilePath == "" && req.FileId == "" {
		return nil, status.Error(codes.InvalidArgument, "either file path or file ID is required")
	}

	s.mu.RLock()
	defer s.mu.RUnlock()

	var metadata *proto.FileMetadata
	var found bool

	if req.FileId != "" {
		metadata, found = s.metadata[req.FileId]
	} else {
		fileID, exists := s.index[req.FilePath]
		if exists {
			metadata, found = s.metadata[fileID]
		}
	}

	if !found {
		return nil, status.Error(codes.NotFound, "metadata not found")
	}

	return &proto.GetMetadataResponse{
		Metadata: metadata,
		Status:   "success",
		Message:  "Metadata retrieved successfully",
	}, nil
}

// DeleteMetadata deletes metadata for a file
func (s *Service) DeleteMetadata(ctx context.Context, req *proto.DeleteMetadataRequest) (*proto.DeleteMetadataResponse, error) {
	s.logger.Infof("DeleteMetadata called for file: %s", req.FilePath)

	// Validate request
	if req.FilePath == "" && req.FileId == "" {
		return nil, status.Error(codes.InvalidArgument, "either file path or file ID is required")
	}

	// Check if we're the leader
	if !s.raft.IsLeader() {
		leader := s.raft.GetLeader()
		return nil, status.Errorf(codes.FailedPrecondition, "not leader, current leader: %s", leader)
	}

	// Prepare the command
	command := &MetadataCommand{
		Type:     "delete_metadata",
		FilePath: req.FilePath,
		FileId:   req.FileId,
	}

	commandBytes, err := json.Marshal(command)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "failed to marshal command: %v", err)
	}

	// Apply to Raft
	_, err = s.raft.Apply(commandBytes, 5*time.Second)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "failed to apply command: %v", err)
	}

	// Update local state
	s.mu.Lock()
	if req.FileId != "" {
		delete(s.metadata, req.FileId)
	} else {
		if fileID, exists := s.index[req.FilePath]; exists {
			delete(s.metadata, fileID)
			delete(s.index, req.FilePath)
		}
	}
	s.mu.Unlock()

	return &proto.DeleteMetadataResponse{
		Status:  "success",
		Message: "Metadata deleted successfully",
	}, nil
}

// ListMetadata lists metadata with optional filtering
func (s *Service) ListMetadata(ctx context.Context, req *proto.ListMetadataRequest) (*proto.ListMetadataResponse, error) {
	s.logger.Infof("ListMetadata called with prefix: %s", req.Prefix)

	s.mu.RLock()
	defer s.mu.RUnlock()

	var metadataList []*proto.FileMetadata
	count := 0

	for _, metadata := range s.metadata {
		// Apply prefix filter if specified
		if req.Prefix != "" {
			if !startsWith(metadata.FilePath, req.Prefix) {
				continue
			}
		}

		// Apply offset and limit
		if count < int(req.Offset) {
			count++
			continue
		}

		if req.Limit > 0 && len(metadataList) >= int(req.Limit) {
			break
		}

		metadataList = append(metadataList, metadata)
		count++
	}

	return &proto.ListMetadataResponse{
		MetadataList: metadataList,
		Status:       "success",
		Message:      "Metadata listed successfully",
		TotalCount:   int32(len(s.metadata)),
	}, nil
}

// GetClusterStatus returns the current cluster status
func (s *Service) GetClusterStatus(ctx context.Context, req *proto.GetClusterStatusRequest) (*proto.GetClusterStatusResponse, error) {
	s.logger.Info("GetClusterStatus called")

	peers := s.raft.GetPeers()
	nodes := make([]*proto.NodeInfo, 0, len(peers))

	for _, peer := range peers {
		nodeInfo := &proto.NodeInfo{
			NodeId:        peer.ID,
			Address:       peer.Address,
			Role:          getRoleString(peer.State),
			Status:        "healthy", // Simplified status
			LastHeartbeat: timestamppb.New(peer.LastSeen),
			Metadata:      make(map[string]string),
		}
		nodes = append(nodes, nodeInfo)
	}

	clusterStatus := &proto.ClusterStatus{
		Status:        "healthy",
		TotalNodes:    int32(len(nodes)),
		HealthyNodes:  int32(len(nodes)),
		UnhealthyNodes: 0,
		LastUpdated:   timestamppb.Now(),
	}

	return &proto.GetClusterStatusResponse{
		Status:   clusterStatus,
		Nodes:    nodes,
		LeaderId: s.raft.GetLeader(),
		Term:     uint32(s.raft.GetTerm()),
	}, nil
}

// ApplyCommand applies a metadata command (called by Raft)
func (s *Service) ApplyCommand(command *MetadataCommand) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	switch command.Type {
	case "update_metadata":
		if command.Metadata != nil {
			s.metadata[command.Metadata.FileId] = command.Metadata
			s.index[command.Metadata.FilePath] = command.Metadata.FileId
		}

	case "delete_metadata":
		if command.FileId != "" {
			delete(s.metadata, command.FileId)
		}
		if command.FilePath != "" {
			if fileID, exists := s.index[command.FilePath]; exists {
				delete(s.metadata, fileID)
				delete(s.index, command.FilePath)
			}
		}

	default:
		return fmt.Errorf("unknown command type: %s", command.Type)
	}

	return nil
}

// GetMetadataByPath retrieves metadata by file path
func (s *Service) GetMetadataByPath(filePath string) (*proto.FileMetadata, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	fileID, exists := s.index[filePath]
	if !exists {
		return nil, false
	}

	metadata, found := s.metadata[fileID]
	return metadata, found
}

// GetMetadataByID retrieves metadata by file ID
func (s *Service) GetMetadataByID(fileID string) (*proto.FileMetadata, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	metadata, found := s.metadata[fileID]
	return metadata, found
}

// ListMetadataByPrefix lists metadata with a specific prefix
func (s *Service) ListMetadataByPrefix(prefix string) []*proto.FileMetadata {
	s.mu.RLock()
	defer s.mu.RUnlock()

	var result []*proto.FileMetadata
	for _, metadata := range s.metadata {
		if startsWith(metadata.FilePath, prefix) {
			result = append(result, metadata)
		}
	}
	return result
}

// Stop stops the metadata service
func (s *Service) Stop() error {
	return s.raft.Stop()
}

// MetadataCommand represents a command to be applied to the metadata store
type MetadataCommand struct {
	Type             string                `json:"type"`
	Metadata         *proto.FileMetadata   `json:"metadata,omitempty"`
	FilePath         string                `json:"file_path,omitempty"`
	FileId           string                `json:"file_id,omitempty"`
	CreateIfNotExists bool                 `json:"create_if_not_exists,omitempty"`
}

// Helper functions

func startsWith(s, prefix string) bool {
	return len(s) >= len(prefix) && s[:len(prefix)] == prefix
}

func getRoleString(state raft.State) string {
	switch state {
	case raft.Follower:
		return "follower"
	case raft.Candidate:
		return "candidate"
	case raft.Leader:
		return "leader"
	default:
		return "unknown"
	}
} 