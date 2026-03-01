package node

import (
	"rainstorm/hashing"
	"rainstorm/membership"
	"rainstorm/storage"
)

type Node struct {
	ID             uint32                    `json:"id"`
	IP             string                    `json:"ip"`
	Port           int                       `json:"port"`
	RingID         uint32                    `json:"ring_id"`
	Ring           *hashing.Ring             `json:"ring"`
	MembershipList membership.MembershipList `json:"membership_list"`
	FileStorage    storage.FileStorage       `json:"file_storage"`
	IsLeader       bool                      `json:"is_leader"`
	// SuspectTimeout   time.Duration  `json:"suspect_timeout"`
	// DetectionTimeout time.Duration  `json:"detection_timeout"`
	// DeletionTimeout  time.Duration  `json:"deletion_timeout"`
	// Protocol         string         `json:"protocol"`
	// SuspiciousMode   string         `json:"suspicious_mode"`
}

func NewNode(id uint32, ip string, port int, ringID uint32) *Node {
	return &Node{
		ID:             id,
		IP:             ip,
		Port:           port,
		RingID:         ringID,
		Ring:           hashing.NewRing(),
		MembershipList: *membership.NewMembershipList(id, ip, port),
		FileStorage:    *storage.NewFileStorage(id, ringID),
		IsLeader:       id == 0, // Introducer is always the leader
		// SuspectTimeout:   1250 * time.Millisecond,
		// DetectionTimeout: 1250 * time.Millisecond,
		// DeletionTimeout:  1000 * time.Millisecond,
		// Protocol:         "gossip",         // "gossip" or "pingack"
		// SuspiciousMode:   "non-suspicious", // "suspicious" or "non-suspicious"
	}
}

func (n *Node) AddRingNode(ringNode hashing.RingNode) {
	n.Ring.AddNode(ringNode)
}

func (n *Node) RemoveRingNode(memberID uint32) {
	n.Ring.RemoveNode(memberID)
}

func (n *Node) GetRingID() uint32 {
	return n.RingID
}

func (n *Node) GetRing() *hashing.Ring {
	return n.Ring
}

func (n *Node) UpdateRingID(ringID uint32) {
	n.RingID = ringID
	n.FileStorage.SetRingID(ringID)
}
