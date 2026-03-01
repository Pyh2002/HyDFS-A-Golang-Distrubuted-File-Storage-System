package leader_worker

import (
	"log"
	"rainstorm/membership"
	"sync"
)

const (
	LeaderID = uint32(0)
)

// information about the current leader
type LeaderInfo struct {
	ID   uint32
	IP   string
	Port int
}

var (
	leaderInfo     *LeaderInfo
	leaderInfoLock sync.RWMutex
)

// will select the introducer as the leader because the introducer never fails just like a leader never fails as stated in the mp4 instructions.
func InitLeader(ml *membership.MembershipList) {
	leaderInfoLock.Lock()
	defer leaderInfoLock.Unlock()

	// Find the introducer (ID = 0) in membership list
	for _, member := range ml.Members {
		if member.ID == LeaderID && member.Status == "alive" {
			leaderInfo = &LeaderInfo{
				ID:   member.ID,
				IP:   member.IP,
				Port: member.Port,
			}
			log.Printf("[LEADER] Initialized leader: ID=%d, %s:%d", leaderInfo.ID, leaderInfo.IP, leaderInfo.Port)
			return
		}
	}

	// // fallback
	// log.Printf("[LEADER] Warning: Introducer (ID=0) not found in membership list, using default")
	// leaderInfo = &LeaderInfo{
	// 	ID:   LeaderID,
	// 	IP:   ml.IP,
	// 	Port: ml.Port,
	// }
}

// updates the leader info from the membership list, this should be called when the membership list changes
func UpdateLeader(ml *membership.MembershipList) {
	leaderInfoLock.Lock()
	defer leaderInfoLock.Unlock()

	// find the introducer (ID = 0) as leader
	for _, member := range ml.Members {
		if member.ID == LeaderID && member.Status == "alive" {
			if leaderInfo == nil || leaderInfo.ID != member.ID || leaderInfo.IP != member.IP || leaderInfo.Port != member.Port {
				leaderInfo = &LeaderInfo{
					ID:   member.ID,
					IP:   member.IP,
					Port: member.Port,
				}
				log.Printf("[LEADER] Updated leader: ID=%d, %s:%d", leaderInfo.ID, leaderInfo.IP, leaderInfo.Port)
			}
			return
		}
	}

	// // fallback
	// if leaderInfo == nil {
	// 	log.Printf("[LEADER] Warning: Introducer not found, leader info not initialized")
	// }
}

// returns the current leader information
func GetLeader() *LeaderInfo {
	leaderInfoLock.RLock()
	defer leaderInfoLock.RUnlock()

	if leaderInfo == nil {
		return nil
	}

	// return a copy to prevent modifications
	return &LeaderInfo{
		ID:   leaderInfo.ID,
		IP:   leaderInfo.IP,
		Port: leaderInfo.Port,
	}
}

// checks if the given node ID is the leader
func IsLeaderID(nodeID uint32) bool {
	leaderInfoLock.RLock()
	defer leaderInfoLock.RUnlock()

	return leaderInfo != nil && leaderInfo.ID == nodeID
}

// checks if the given IP:Port corresponds to the leader
// useful for validating incoming connections where you don't have the ID yet
func IsLeaderAddr(ip string, port int) bool {
	leaderInfoLock.RLock()
	defer leaderInfoLock.RUnlock()

	return leaderInfo != nil && leaderInfo.IP == ip && leaderInfo.Port == port
}
