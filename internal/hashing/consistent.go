package hashing

import (
	"crypto/md5"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"sort"
	"sync"
)

// Node represents a storage node in the consistent hash ring
type Node struct {
	ID       string
	Address  string
	Weight   int
	Metadata map[string]string
}

// Ring represents a consistent hash ring
type Ring struct {
	nodes    map[string]*Node
	keys     []uint32
	replicas int
	mu       sync.RWMutex
}

// NewRing creates a new consistent hash ring
func NewRing(replicas int) *Ring {
	return &Ring{
		nodes:    make(map[string]*Node),
		keys:     make([]uint32, 0),
		replicas: replicas,
	}
}

// AddNode adds a node to the hash ring
func (r *Ring) AddNode(node *Node) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.nodes[node.ID] = node

	// Add virtual nodes (replicas)
	for i := 0; i < r.replicas*node.Weight; i++ {
		key := r.hash(fmt.Sprintf("%s-%d", node.ID, i))
		r.keys = append(r.keys, key)
	}

	// Sort keys for binary search
	sort.Slice(r.keys, func(i, j int) bool {
		return r.keys[i] < r.keys[j]
	})
}

// RemoveNode removes a node from the hash ring
func (r *Ring) RemoveNode(nodeID string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	node, exists := r.nodes[nodeID]
	if !exists {
		return
	}

	delete(r.nodes, nodeID)

	// Remove virtual nodes
	newKeys := make([]uint32, 0)
	for _, key := range r.keys {
		// Check if this key belongs to the node being removed
		isNodeKey := false
		for i := 0; i < r.replicas*node.Weight; i++ {
			if key == r.hash(fmt.Sprintf("%s-%d", nodeID, i)) {
				isNodeKey = true
				break
			}
		}
		if !isNodeKey {
			newKeys = append(newKeys, key)
		}
	}
	r.keys = newKeys
}

// GetNode returns the node responsible for a given key
func (r *Ring) GetNode(key string) *Node {
	r.mu.RLock()
	defer r.mu.RUnlock()

	if len(r.keys) == 0 {
		return nil
	}

	hash := r.hash(key)
	idx := sort.Search(len(r.keys), func(i int) bool {
		return r.keys[i] >= hash
	})

	if idx == len(r.keys) {
		idx = 0
	}

	// Find the actual node for this virtual node
	virtualKey := r.keys[idx]
	for _, node := range r.nodes {
		for i := 0; i < r.replicas*node.Weight; i++ {
			if r.hash(fmt.Sprintf("%s-%d", node.ID, i)) == virtualKey {
				return node
			}
		}
	}

	return nil
}

// GetNodes returns multiple nodes for a given key (for replication)
func (r *Ring) GetNodes(key string, count int) []*Node {
	r.mu.RLock()
	defer r.mu.RUnlock()

	if len(r.keys) == 0 {
		return nil
	}

	hash := r.hash(key)
	idx := sort.Search(len(r.keys), func(i int) bool {
		return r.keys[i] >= hash
	})

	if idx == len(r.keys) {
		idx = 0
	}

	nodes := make([]*Node, 0, count)
	seen := make(map[string]bool)

	for i := 0; i < len(r.keys) && len(nodes) < count; i++ {
		currentIdx := (idx + i) % len(r.keys)
		virtualKey := r.keys[currentIdx]

		for _, node := range r.nodes {
			for j := 0; j < r.replicas*node.Weight; j++ {
				if r.hash(fmt.Sprintf("%s-%d", node.ID, j)) == virtualKey {
					if !seen[node.ID] {
						nodes = append(nodes, node)
						seen[node.ID] = true
						break
					}
				}
			}
			if len(nodes) >= count {
				break
			}
		}
	}

	return nodes
}

// GetNodesForFile returns storage nodes for a file based on its path
func (r *Ring) GetNodesForFile(filePath string, replicationFactor int) []*Node {
	return r.GetNodes(filePath, replicationFactor)
}

// GetAllNodes returns all nodes in the ring
func (r *Ring) GetAllNodes() []*Node {
	r.mu.RLock()
	defer r.mu.RUnlock()

	nodes := make([]*Node, 0, len(r.nodes))
	for _, node := range r.nodes {
		nodes = append(nodes, node)
	}
	return nodes
}

// GetNodeCount returns the number of nodes in the ring
func (r *Ring) GetNodeCount() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.nodes)
}

// GetKeyCount returns the number of virtual keys in the ring
func (r *Ring) GetKeyCount() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.keys)
}

// hash computes the hash of a key
func (r *Ring) hash(key string) uint32 {
	// Use CRC32 for fast hashing
	return crc32.ChecksumIEEE([]byte(key))
}

// hashMD5 computes MD5 hash of a key (alternative hashing method)
func (r *Ring) hashMD5(key string) uint32 {
	hash := md5.Sum([]byte(key))
	return binary.BigEndian.Uint32(hash[:4])
}

// Rebalance redistributes data when nodes are added or removed
func (r *Ring) Rebalance() map[string][]string {
	r.mu.RLock()
	defer r.mu.RUnlock()

	// This is a simplified rebalancing algorithm
	// In a real system, you would track which files are stored on which nodes
	// and redistribute them based on the new ring topology

	rebalanceMap := make(map[string][]string)
	
	// For each node, calculate which files should be moved
	for nodeID, node := range r.nodes {
		// This is a placeholder - in reality you would:
		// 1. Get all files currently stored on this node
		// 2. Check if they should be moved to other nodes
		// 3. Return the mapping of files to move
		rebalanceMap[nodeID] = []string{}
	}

	return rebalanceMap
}

// GetNodeLoad returns the load distribution across nodes
func (r *Ring) GetNodeLoad() map[string]float64 {
	r.mu.RLock()
	defer r.mu.RUnlock()

	load := make(map[string]float64)
	totalVirtualNodes := len(r.keys)

	if totalVirtualNodes == 0 {
		return load
	}

	for nodeID, node := range r.nodes {
		virtualNodeCount := r.replicas * node.Weight
		load[nodeID] = float64(virtualNodeCount) / float64(totalVirtualNodes)
	}

	return load
}

// IsBalanced checks if the ring is reasonably balanced
func (r *Ring) IsBalanced() bool {
	load := r.GetNodeLoad()
	if len(load) == 0 {
		return true
	}

	var totalLoad float64
	for _, l := range load {
		totalLoad += l
	}

	avgLoad := totalLoad / float64(len(load))
	tolerance := 0.2 // 20% tolerance

	for _, l := range load {
		if l > avgLoad*(1+tolerance) || l < avgLoad*(1-tolerance) {
			return false
		}
	}

	return true
}

// String returns a string representation of the ring
func (r *Ring) String() string {
	r.mu.RLock()
	defer r.mu.RUnlock()

	result := fmt.Sprintf("Ring with %d nodes, %d virtual keys:\n", len(r.nodes), len(r.keys))
	for _, node := range r.nodes {
		result += fmt.Sprintf("  Node: %s (%s), Weight: %d\n", node.ID, node.Address, node.Weight)
	}
	return result
} 