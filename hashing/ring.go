package hashing

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"sort"
)

// computes a 64-bit hash value for a key
func HashToRing(key string) uint32 {
	h := sha256.Sum256([]byte(key))
	return uint32(binary.BigEndian.Uint64(h[:8]) % 1024)
}

// RingNode represents a node on the consistent hashing ring
// RingID: The node's position on the ring (hash of IP:Port:Timestamp)
type RingNode struct {
	RingID   uint32 // Position on the consistent hashing ring
	MemberID uint32 // Membership ID (nodeID)
	IP       string
	Port     int
}

type Ring struct {
	nodes []RingNode // This should be sorted by RingID (ring position)
}

// creates a new ring
func NewRing() *Ring {
	return &Ring{
		nodes: make([]RingNode, 0),
	}
}

// adds a node to the ring
func (r *Ring) AddNode(node RingNode) {
	r.nodes = append(r.nodes, node)
	r.sortNodes()
}

// sortNodes ensures the nodes are sorted by RingID
func (r *Ring) sortNodes() {
	sort.Slice(r.nodes, func(i, j int) bool {
		return r.nodes[i].RingID < r.nodes[j].RingID
	})
}

// removes a node from the ring by MemberID
func (r *Ring) RemoveNode(memberID uint32) {
	for i, node := range r.nodes {
		if node.MemberID == memberID {
			r.nodes = append(r.nodes[:i], r.nodes[i+1:]...)
			return
		}
	}
}

// calculates the ring ID for a node given its member ID, IP, port, and timestamp
func GetNodeRingID(memberID uint32, ip string, port int, id uint32) uint32 {
	nodeKey := fmt.Sprintf("%s:%d:%d", ip, port, id)
	return HashToRing(nodeKey) // uses HashToRing to calculate the ring ID
}

// // calculates the ring ID for a file given its filename
// func GetFileRingID(filename string) uint32 {
// 	return HashToRing(filename) // uses HashToRing to calculate the ring ID. This is similar to the ring ID.
// }

// finds the first n successor nodes on the ring for a given fileID. This is clockwise order and it should start from the first node after fileID.
func (r *Ring) FindSuccessors(fileID uint32, n int) []RingNode {
	if len(r.nodes) == 0 {
		return []RingNode{}
	}

	// if there is no node found, start from the beginning.
	startIdx := 0
	for i, node := range r.nodes {
		if node.RingID >= fileID {
			startIdx = i
			break
		}
	}

	successors := make([]RingNode, 0, n)
	for i := 0; i < n && i < len(r.nodes); i++ {
		idx := (startIdx + i) % len(r.nodes)
		successors = append(successors, r.nodes[idx])
	}

	return successors
}

// finds the index of a node in the ring by MemberID
func (r *Ring) FindNodePosition(memberID uint32) int {
	for i, node := range r.nodes {
		if node.MemberID == memberID {
			return i
		}
	}
	return -1
}

// returns all alivenodes on the ring
func (r *Ring) GetAliveNodes() []RingNode {
	result := make([]RingNode, len(r.nodes))
	copy(result, r.nodes)
	return result
}

// GetNodes returns a copy of the nodes in the ring
func (r *Ring) GetNodes() []RingNode {
	return r.nodes
}

// gets the number of nodes on the ring
func (r *Ring) Size() int {
	return len(r.nodes)
}

// func (r *Ring) String() string {
// 	if len(r.nodes) == 0 {
// 		return "Ring: (empty)"
// 	}
// 	result := "Ring:\n"
// 	for _, node := range r.nodes {
// 		result += fmt.Sprintf("  RingID: %d, MemberID: %d, %s:%d\n",
// 			node.RingID, node.MemberID, node.IP, node.Port)
// 	}
// 	return result
// }
