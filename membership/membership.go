package membership

import (
	"log"
	"time"
)

const (
	ProtocolGossip              = "gossip"
	ProtocolPingAck             = "pingack"
	SuspiciousModeSuspicious    = "suspicious"
	SuspiciousModeNonSuspicious = "non-suspicious"
	DeletionTimeout             = 1000 * time.Millisecond
	DetectionTimeout            = 1000 * time.Millisecond
	SuspectTimeout              = 1000 * time.Millisecond
)

type Member struct {
	ID          uint32    `json:"id"`
	IP          string    `json:"ip"`
	Port        int       `json:"port"`
	CreatedAt   time.Time `json:"ts"`           // Time of generation of the node
	Status      string    `json:"status"`       // "alive", "suspect", "dead"
	Incarnation int       `json:"incarnation"`  // Incarnation of the node
	LastUpdated time.Time `json:"last_updated"` // Time of last update of the node
}

func NewMember(id uint32, ip string, port int) *Member {
	return &Member{
		ID:          id,
		IP:          ip,
		Port:        port,
		CreatedAt:   time.Now(),
		Status:      "alive",
		Incarnation: 0,
		LastUpdated: time.Now(),
	}
}

// type PendingAck struct {
// 	PingID     string
// 	TargetID   uint32
// 	TargetIP   string
// 	TargetPort int
// 	SentAt     time.Time
// 	Timeout    time.Duration
// }

type MembershipList struct {
	ID      uint32   `json:"id"`
	IP      string   `json:"ip"`
	Port    int      `json:"port"`
	Members []Member `json:"members"`
	// PendingAcks []PendingAck   `json:"-"`
	MissedAcks map[uint32]int `json:"-"`
}

func NewMembershipList(id uint32, ip string, port int) *MembershipList {
	return &MembershipList{
		ID:      id,
		IP:      ip,
		Port:    port,
		Members: []Member{},
		// PendingAcks: []PendingAck{},
		MissedAcks: make(map[uint32]int),
	}
}

func (ml *MembershipList) CopyIncomingMembershipList(incomingMembershipList *MembershipList) {
	ml.Members = []Member{}
	for _, incomingMember := range incomingMembershipList.Members {
		ml.AddMember(incomingMember)
	}
}

func (ml *MembershipList) AcceptIncomingMembershipList(incomingMembershipList *MembershipList) {
	// fmt.Println("Accepting incoming membership list")
	// fmt.Println("Incoming membership list: ", incomingMembershipList.Members)
	// fmt.Println("Self membership list: ", ml.Members)
	for _, incomingMember := range incomingMembershipList.Members {
		for i, selfMember := range ml.Members {
			if selfMember.ID == incomingMember.ID {

				// Print the incomingmember timestamp and the self member timestamp
				// fmt.Println("Incoming member timestamp: ", incomingMember.Timestamp, " Self member timestamp: ", selfMember.Timestamp)

				if selfMember.Status == "dead" {
					break
				} else if incomingMember.ID == ml.ID {
					if incomingMember.Status == "dead" {
						log.Printf("[CONFLICT] Node %d considered myself dead", incomingMembershipList.ID)
						break
					}
					if incomingMember.Status == "suspect" {
						selfMember.Incarnation = incomingMember.Incarnation + 1
						selfMember.Status = "alive"
						log.Printf("[REBUTTAL] Node %d is rebutted to alive by itself.", selfMember.ID)
					}
				} else if incomingMember.Status == "dead" {
					if selfMember.Status != "dead" {
						log.Printf("[DEAD] Node %d is considered dead by node %d because of incoming membership list by node %d.", incomingMember.ID, ml.ID, incomingMembershipList.ID)
					}
					selfMember.Status = "dead"
				} else if incomingMember.Incarnation > selfMember.Incarnation {
					if incomingMember.Status == "alive" && selfMember.Status == "suspect" {
						log.Printf("[ALIVE] Node %d is considered alive by node %d because incoming membership list by node %d has higher incarnation.", incomingMember.ID, ml.ID, incomingMembershipList.ID)
					}
					if incomingMember.Status == "suspect" && selfMember.Status == "alive" {
						log.Printf("[SUSPECT] Node %d is considered suspect by node %d because incoming membership list by node %d has higher incarnation.", incomingMember.ID, ml.ID, incomingMembershipList.ID)
					}
					selfMember.Incarnation = incomingMember.Incarnation
					selfMember.Status = incomingMember.Status

				} else if incomingMember.Incarnation == selfMember.Incarnation && incomingMember.Status == "suspect" && selfMember.Status == "alive" {
					log.Printf("[SUSPECT] Node %d is considered suspect by node %d because incoming membership list by node %d has same incarnation and status is suspect.", incomingMember.ID, ml.ID, incomingMembershipList.ID)
					selfMember.Status = "suspect"
				}
				if incomingMember.LastUpdated.After(selfMember.LastUpdated) {
					selfMember.LastUpdated = incomingMember.LastUpdated
				}

				ml.Members[i] = selfMember

				break
			}
		}
	}
}

func (ml *MembershipList) UpdateSelfMembershipList() []uint32 {
	// Have a list of the id of the dead nodes
	deletedNodes := []uint32{}

	for i := 0; i < len(ml.Members); i++ {
		member := &ml.Members[i]

		if member.ID == ml.ID {
			if member.Status == "suspect" {
				log.Printf("[ALIVE] Node %d is considered alive by node %d due to self Update", member.ID, ml.ID)
			}
			member.Status = "alive"
			member.LastUpdated = time.Now()
			continue
		}

		if member.Status == "dead" {
			if time.Since(member.LastUpdated) > DeletionTimeout {
				log.Printf("[DELETION] Node %d is removed in membership list by node %d because of membership list timeout.", member.ID, ml.ID)
				id := member.ID
				ml.RemoveMember(id)
				deletedNodes = append(deletedNodes, id)
				i--
			}
			continue
		}

		// if self.SuspiciousMode == "suspicious" {
		// 	since := time.Since(member.LastUpdated)
		// 	if member.Status == "suspect" && since > self.DetectionTimeout {
		// 		log.Printf("[DEAD] Node %d is considered dead by node %d because of membership list timeout.", member.ID, ml.ID)
		// 		member.Status = "dead"
		// 		member.LastUpdated = time.Now()
		// 	}
		// 	if member.Status == "alive" && since > self.SuspectTimeout {
		// 		log.Printf("[SUSPECT] Node %d is considered suspect by node %d because of membership list timeout.", member.ID, ml.ID)
		// 		member.Status = "suspect"
		// 		member.LastUpdated = time.Now()
		// 	}
		// }

		// if self.SuspiciousMode == "non-suspicious" {
		if time.Since(member.LastUpdated) > SuspectTimeout+DetectionTimeout {
			log.Printf("[DEAD] Node %d is considered dead by node %d because of membership list timeout.", member.ID, ml.ID)
			member.Status = "dead"
		}
		// }
	}
	return deletedNodes
}

func (ml *MembershipList) RemoveMember(id uint32) {
	for i, member := range ml.Members {
		if member.ID == id {
			ml.Members = append(ml.Members[:i], ml.Members[i+1:]...)
			break
		}
	}
}

func (ml *MembershipList) AddMember(member Member) {
	ml.Members = append(ml.Members, member)
}
