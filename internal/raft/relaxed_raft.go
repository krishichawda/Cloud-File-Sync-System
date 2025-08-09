package raft

import (
	"context"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/hashicorp/raft"
	"github.com/sirupsen/logrus"
)

// RelaxedRaft represents a relaxed Raft consensus implementation
type RelaxedRaft struct {
	raft        *raft.Raft
	config      *Config
	logger      *logrus.Logger
	mu          sync.RWMutex
	state       State
	leaderID    string
	term        uint64
	peers       map[string]*Peer
	commitIndex uint64
	lastApplied uint64
	nextIndex   map[string]uint64
	matchIndex  map[string]uint64
	stopCh      chan struct{}
}

// Config holds the configuration for RelaxedRaft
type Config struct {
	NodeID      string
	DataDir     string
	BindAddr    string
	Peers       []string
	Heartbeat   time.Duration
	Election    time.Duration
	CommitDelay time.Duration
	MaxLogSize  int
}

// State represents the current state of the node
type State int

const (
	Follower State = iota
	Candidate
	Leader
)

// Peer represents a peer node in the cluster
type Peer struct {
	ID      string
	Address string
	State   State
	LastSeen time.Time
}

// LogEntry represents a log entry in the Raft log
type LogEntry struct {
	Term    uint64
	Index   uint64
	Command []byte
	Type    string
}

// NewRelaxedRaft creates a new RelaxedRaft instance
func NewRelaxedRaft(config *Config) (*RelaxedRaft, error) {
	r := &RelaxedRaft{
		config:      config,
		logger:      logrus.New(),
		state:       Follower,
		peers:       make(map[string]*Peer),
		nextIndex:   make(map[string]uint64),
		matchIndex:  make(map[string]uint64),
		stopCh:      make(chan struct{}),
		commitIndex: 0,
		lastApplied: 0,
	}

	// Initialize peers
	for _, peerAddr := range config.Peers {
		peerID := extractNodeID(peerAddr)
		r.peers[peerID] = &Peer{
			ID:      peerID,
			Address: peerAddr,
			State:   Follower,
			LastSeen: time.Now(),
		}
	}

	// Initialize Raft configuration
	raftConfig := &raft.Config{
		ProtocolVersion:    raft.ProtocolVersionMax,
		HeartbeatTimeout:   config.Heartbeat,
		ElectionTimeout:    config.Election,
		CommitTimeout:      config.CommitDelay,
		MaxAppendEntries:   64,
		BatchApplyCh:       true,
		ShutdownOnRemove:   true,
		TrailingLogs:       10240,
		SnapshotInterval:   120 * time.Second,
		SnapshotThreshold:  8192,
		LeaderLeaseTimeout: 500 * time.Millisecond,
	}

	// Create Raft instance
	raftInstance, err := raft.NewRaft(raftConfig, r, r, r, r, r)
	if err != nil {
		return nil, fmt.Errorf("failed to create raft: %w", err)
	}

	r.raft = raftInstance
	return r, nil
}

// Start starts the RelaxedRaft instance
func (r *RelaxedRaft) Start() error {
	r.logger.Info("Starting RelaxedRaft node")
	
	// Start background goroutines
	go r.heartbeatLoop()
	go r.electionLoop()
	go r.commitLoop()
	
	return nil
}

// Stop stops the RelaxedRaft instance
func (r *RelaxedRaft) Stop() error {
	r.logger.Info("Stopping RelaxedRaft node")
	close(r.stopCh)
	
	if r.raft != nil {
		return r.raft.Shutdown().Error()
	}
	return nil
}

// Apply applies a command to the Raft log
func (r *RelaxedRaft) Apply(command []byte, timeout time.Duration) (interface{}, error) {
	if r.raft == nil {
		return nil, fmt.Errorf("raft not initialized")
	}

	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	future := r.raft.Apply(command, timeout)
	if err := future.Error(); err != nil {
		return nil, fmt.Errorf("failed to apply command: %w", err)
	}

	return future.Response(), nil
}

// GetState returns the current state of the node
func (r *RelaxedRaft) GetState() State {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.state
}

// IsLeader checks if the current node is the leader
func (r *RelaxedRaft) IsLeader() bool {
	return r.raft != nil && r.raft.State() == raft.Leader
}

// GetLeader returns the current leader ID
func (r *RelaxedRaft) GetLeader() string {
	if r.raft == nil {
		return ""
	}
	return string(r.raft.Leader())
}

// GetTerm returns the current term
func (r *RelaxedRaft) GetTerm() uint64 {
	if r.raft == nil {
		return 0
	}
	return r.raft.Stats()["term"]
}

// GetPeers returns all peers in the cluster
func (r *RelaxedRaft) GetPeers() map[string]*Peer {
	r.mu.RLock()
	defer r.mu.RUnlock()
	
	peers := make(map[string]*Peer)
	for id, peer := range r.peers {
		peers[id] = peer
	}
	return peers
}

// AddPeer adds a new peer to the cluster
func (r *RelaxedRaft) AddPeer(peerID, peerAddr string) error {
	if r.raft == nil {
		return fmt.Errorf("raft not initialized")
	}

	future := r.raft.AddVoter(raft.ServerID(peerID), raft.ServerAddress(peerAddr), 0, 0)
	return future.Error()
}

// RemovePeer removes a peer from the cluster
func (r *RelaxedRaft) RemovePeer(peerID string) error {
	if r.raft == nil {
		return fmt.Errorf("raft not initialized")
	}

	future := r.raft.RemoveServer(raft.ServerID(peerID), 0, 0)
	return future.Error()
}

// heartbeatLoop sends periodic heartbeats to followers
func (r *RelaxedRaft) heartbeatLoop() {
	ticker := time.NewTicker(r.config.Heartbeat / 2)
	defer ticker.Stop()

	for {
		select {
		case <-r.stopCh:
			return
		case <-ticker.C:
			if r.IsLeader() {
				r.sendHeartbeats()
			}
		}
	}
}

// electionLoop handles leader election
func (r *RelaxedRaft) electionLoop() {
	ticker := time.NewTicker(r.config.Election)
	defer ticker.Stop()

	for {
		select {
		case <-r.stopCh:
			return
		case <-ticker.C:
			if !r.IsLeader() && r.shouldStartElection() {
				r.startElection()
			}
		}
	}
}

// commitLoop applies committed entries
func (r *RelaxedRaft) commitLoop() {
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-r.stopCh:
			return
		case <-ticker.C:
			r.applyCommittedEntries()
		}
	}
}

// sendHeartbeats sends heartbeats to all followers
func (r *RelaxedRaft) sendHeartbeats() {
	r.mu.RLock()
	peers := make(map[string]*Peer)
	for id, peer := range r.peers {
		peers[id] = peer
	}
	r.mu.RUnlock()

	for peerID, peer := range peers {
		if peerID == r.config.NodeID {
			continue
		}

		go func(p *Peer) {
			if err := r.sendHeartbeat(p); err != nil {
				r.logger.Warnf("Failed to send heartbeat to %s: %v", p.ID, err)
			}
		}(peer)
	}
}

// sendHeartbeat sends a heartbeat to a specific peer
func (r *RelaxedRaft) sendHeartbeat(peer *Peer) error {
	// This is a simplified heartbeat implementation
	// In a real system, you would send actual Raft AppendEntries RPCs
	
	r.mu.Lock()
	peer.LastSeen = time.Now()
	r.mu.Unlock()
	
	return nil
}

// shouldStartElection checks if the node should start an election
func (r *RelaxedRaft) shouldStartElection() bool {
	r.mu.RLock()
	defer r.mu.RUnlock()

	// Check if we haven't received a heartbeat recently
	for _, peer := range r.peers {
		if time.Since(peer.LastSeen) > r.config.Election {
			return true
		}
	}
	return false
}

// startElection starts a leader election
func (r *RelaxedRaft) startElection() {
	r.logger.Info("Starting leader election")
	
	r.mu.Lock()
	r.state = Candidate
	r.term++
	currentTerm := r.term
	r.mu.Unlock()

	// Request votes from all peers
	votes := make(chan bool, len(r.peers))
	
	for peerID, peer := range r.peers {
		if peerID == r.config.NodeID {
			continue
		}

		go func(p *Peer) {
			vote, err := r.requestVote(p, currentTerm)
			if err != nil {
				r.logger.Warnf("Failed to request vote from %s: %v", p.ID, err)
				votes <- false
				return
			}
			votes <- vote
		}(peer)
	}

	// Count votes
	voteCount := 1 // Vote for self
	for i := 0; i < len(r.peers)-1; i++ {
		if <-votes {
			voteCount++
		}
	}

	// Check if we won the election
	if voteCount > len(r.peers)/2 {
		r.becomeLeader()
	} else {
		r.mu.Lock()
		r.state = Follower
		r.mu.Unlock()
	}
}

// requestVote requests a vote from a peer
func (r *RelaxedRaft) requestVote(peer *Peer, term uint64) (bool, error) {
	// This is a simplified vote request
	// In a real system, you would send actual Raft RequestVote RPCs
	
	// Simulate network delay
	time.Sleep(10 * time.Millisecond)
	
	// For demo purposes, randomly grant votes
	// In reality, this would be based on Raft rules
	return true, nil
}

// becomeLeader transitions the node to leader state
func (r *RelaxedRaft) becomeLeader() {
	r.logger.Info("Became leader")
	
	r.mu.Lock()
	r.state = Leader
	r.leaderID = r.config.NodeID
	
	// Initialize leader state
	for peerID := range r.peers {
		if peerID != r.config.NodeID {
			r.nextIndex[peerID] = r.commitIndex + 1
			r.matchIndex[peerID] = 0
		}
	}
	r.mu.Unlock()
}

// applyCommittedEntries applies committed log entries
func (r *RelaxedRaft) applyCommittedEntries() {
	r.mu.Lock()
	defer r.mu.Unlock()

	// This is a simplified implementation
	// In a real system, you would iterate through the log and apply entries
	
	if r.commitIndex > r.lastApplied {
		r.lastApplied = r.commitIndex
	}
}

// extractNodeID extracts node ID from address
func extractNodeID(addr string) string {
	// Simple implementation - in reality you might have a more complex scheme
	return addr
}

// Raft interface implementations (simplified)

func (r *RelaxedRaft) ApplyLog(entry *raft.Log) interface{} {
	// Apply the log entry
	r.logger.Debugf("Applying log entry: term=%d, index=%d", entry.Term, entry.Index)
	return nil
}

func (r *RelaxedRaft) Snapshot() (raft.FSMSnapshot, error) {
	// Create a snapshot
	return &RelaxedRaftSnapshot{}, nil
}

func (r *RelaxedRaft) Restore(rc io.ReadCloser) error {
	// Restore from snapshot
	return nil
}

// RelaxedRaftSnapshot represents a snapshot
type RelaxedRaftSnapshot struct{}

func (s *RelaxedRaftSnapshot) Persist(sink raft.SnapshotSink) error {
	// Persist snapshot
	return sink.Close()
}

func (s *RelaxedRaftSnapshot) Release() {
	// Release snapshot resources
} 