package failture_detection

import (
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"net"
	"rainstorm/hashing"
	"rainstorm/leader_worker"
	"rainstorm/membership"
	"rainstorm/messages"
	"rainstorm/node"
	"strconv"
	"time"
)

// ----- Sender -----

func SendJSONOverUDP(ip string, port int, v any) error {
	addr := &net.UDPAddr{
		IP:   net.ParseIP(ip),
		Port: port,
	}
	conn, err := net.DialUDP("udp", nil, addr)
	if err != nil {
		return err
	}
	defer conn.Close()

	data, err := json.Marshal(v)
	if err != nil {
		return err
	}
	_, err = conn.Write(data)
	return err
}

// func sendJSONOverTCP(ip string, port int, v any) error {
// 	addr := net.JoinHostPort(ip, strconv.Itoa(port))
// 	conn, err := net.Dial("tcp", addr)
// 	if err != nil {
// 		return err
// 	}
// 	defer conn.Close()

// 	data, err := json.Marshal(v)
// 	if err != nil {
// 		return err
// 	}
// 	if _, err := conn.Write(data); err != nil {
// 		return err
// 	}
// 	return nil
// }

// func HandleIncomingProtocolSwitch(msg *messages.Message, ml *membership.MembershipList, self *membership.Node) {
// 	if msg == nil || ml == nil || self == nil {
// 		return
// 	}
// 	if msg.Protocol == "" || msg.SuspiciousMode == "" {
// 		return
// 	}
// 	log.Printf("[PROTOCOL] Switching to protocol=%s, mode=%s", msg.Protocol, msg.SuspiciousMode)
// 	self.Protocol = msg.Protocol
// 	self.SuspiciousMode = msg.SuspiciousMode
// 	ml.MissedAcks = make(map[uint32]int)
// }

// func BroadcastProtocolSwitch(ml *membership.MembershipList, protocol string, suspiciousMode string) error {
// 	if ml == nil {
// 		return fmt.Errorf("membership list is nil")
// 	}
// 	msg := messages.Message{
// 		Type:           messages.MsgProtocolSwitch,
// 		Protocol:       protocol,
// 		SuspiciousMode: suspiciousMode,
// 		MessageSentAt:  time.Now(),
// 	}
// 	for _, m := range ml.Members {
// 		if m.IP == ml.IP && m.Port == ml.Port {
// 			continue
// 		}
// 		if err := sendJSONOverTCP(m.IP, m.Port, msg); err != nil {
// 			log.Printf("failed to send protocol switch to %s:%d: %v", m.IP, m.Port, err)
// 		}
// 	}
// 	return nil
// }

// // ----- Parse helper -----

// func ParseIncomingMessage(data []byte) (*messages.Message, error) {
// 	var msg messages.Message
// 	err := json.Unmarshal(data, &msg)
// 	if err != nil {
// 		return nil, err
// 	}
// 	return &msg, nil
// }

// ----- Join -----

func SendJoin(introducerIP string, introducerPort int, selfIP string, selfPort int) error {
	addr, err := net.ResolveUDPAddr("udp", net.JoinHostPort(introducerIP, strconv.Itoa(introducerPort)))
	if err != nil {
		return err
	}
	conn, err := net.DialUDP("udp", nil, addr)
	if err != nil {
		return err
	}
	defer conn.Close()

	msg := messages.Message{
		Type:          messages.MsgJoin,
		IP:            selfIP,
		Port:          selfPort,
		MessageSentAt: time.Now(),
	}
	data, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	_, err = conn.Write(data)
	return err
}

func HandleIncomingJoin(remote *net.UDPAddr, msg *messages.Message,
	ml *membership.MembershipList, self *node.Node, nextID *uint32) error {

	// print("protocol: ", self.Protocol)
	// print("suspicious mode: ", self.SuspiciousMode)

	joinIP := msg.IP
	if joinIP == "" {
		joinIP = remote.IP.String()
	}
	joinPort := msg.Port
	if joinPort == 0 {
		return fmt.Errorf("JOIN from %s missing service port", remote.String())
	}
	newID := *nextID
	*nextID++
	newRingID := hashing.HashToRing(fmt.Sprintf("%s:%d:%d", joinIP, msg.Port, newID))

	newMember := membership.Member{
		ID:          newID,
		IP:          joinIP,
		Port:        joinPort,
		CreatedAt:   time.Now(),
		Status:      "alive",
		Incarnation: 0,
		LastUpdated: time.Now(),
	}

	ml.AddMember(newMember)
	log.Printf("[JOIN] Introducer: JOIN accepted %s:%d → assigned ID %d (members=%d)",
		joinIP, msg.Port, newID, len(ml.Members))

	// 1) Reply JOIN_OK with the full membership
	reply := messages.Message{
		Type:           messages.MsgJoinOK,
		ID:             self.ID,
		IP:             self.IP,
		Port:           self.Port,
		RingID:         self.RingID,
		MembershipList: *ml,
		MessageSentAt:  time.Now(),
		// Protocol:       self.Protocol,
		// SuspiciousMode: self.SuspiciousMode,
	}
	if err := SendJSONOverUDP(joinIP, joinPort, reply); err != nil {
		log.Printf("Introducer: failed to send JOIN_OK to %s:%d: %v", joinIP, joinPort, err)
	}

	// 2) Notify other nodes about the new member
	notify := messages.Message{
		Type:           messages.MsgNewNode,
		ID:             newID,
		IP:             joinIP,
		Port:           joinPort,
		RingID:         newRingID,
		MembershipList: *ml, // include full list for fast convergence
		MessageSentAt:  time.Now(),
	}
	for _, m := range ml.Members {
		if (m.IP == self.IP && m.Port == self.Port) || (m.IP == joinIP && m.Port == msg.Port) {
			continue
		}
		_ = SendJSONOverUDP(m.IP, m.Port, notify)
	}

	// 3) Add the new node to the ring
	self.Ring.AddNode(hashing.RingNode{
		RingID:   newRingID,
		MemberID: newID,
		IP:       joinIP,
		Port:     joinPort,
	})

	return nil
}

func HandleIncomingJoinOK(msg *messages.Message, ml *membership.MembershipList, self *node.Node) {
	if len(msg.MembershipList.Members) > 0 {
		// fmt.Println("Received membership from NodeID", msg.MembershipList.ID)
		ml.CopyIncomingMembershipList(&msg.MembershipList)
	}
	// Learn assigned ID if present
	for _, m := range ml.Members {
		if m.IP == self.IP && m.Port == self.Port && m.ID != 0 {
			// if self.ID != m.ID {
			// 	self.ID = m.ID
			// 	self.RingID = msg.RingID
			// 	ml.ID = m.ID
			// }
			log.Printf("[JOIN_OK] Node learned assigned ID: %d", m.ID)

			self.ID = m.ID
			ml.ID = m.ID
			self.UpdateRingID(hashing.HashToRing(fmt.Sprintf("%s:%d:%d", m.IP, m.Port, m.ID)))
			break
		}
	}
	// Update the protocol if present
	// self.Protocol = msg.Protocol
	// self.SuspiciousMode = msg.SuspiciousMode

	// Add Self to the ring
	self.AddRingNode(hashing.RingNode{
		RingID:   self.RingID,
		MemberID: self.ID,
		IP:       self.IP,
		Port:     self.Port,
	})

	// Add Introducer to the ring
	self.AddRingNode(hashing.RingNode{
		RingID:   msg.RingID,
		MemberID: msg.ID,
		IP:       msg.IP,
		Port:     msg.Port,
	})

	// update leader info when membership list is updated
	leader_worker.UpdateLeader(ml)

	// log.Printf("[JOIN_OK] Node updated protocol to: %s", self.Protocol)
}

func HandleIncomingNewNode(msg *messages.Message, ml *membership.MembershipList, self *node.Node) {
	ml.AddMember(membership.Member{
		ID:          msg.ID,
		IP:          msg.IP,
		Port:        msg.Port,
		CreatedAt:   msg.MessageSentAt,
		Status:      "alive",
		Incarnation: 0,
		LastUpdated: msg.MessageSentAt,
	})

	// Add the new node to the ring
	self.Ring.AddNode(hashing.RingNode{
		RingID:   msg.RingID,
		MemberID: msg.ID,
		IP:       msg.IP,
		Port:     msg.Port,
	})

	log.Printf("[NEW_NODE] Node learned new node: %s:%d", msg.IP, msg.Port)

	// Send the ringID of myself to the new node
	ringIDMsg := messages.Message{
		Type:          messages.MsgRingID,
		ID:            self.ID,
		IP:            self.IP,
		Port:          self.Port,
		RingID:        self.RingID,
		MessageSentAt: time.Now(),
	}
	_ = SendJSONOverUDP(msg.IP, msg.Port, ringIDMsg)
}

func HandleIncomingRingID(msg *messages.Message, ml *membership.MembershipList, self *node.Node) {
	self.Ring.AddNode(hashing.RingNode{
		RingID:   msg.RingID,
		MemberID: msg.ID,
		IP:       msg.IP,
		Port:     msg.Port,
	})
	log.Printf("[RING_ID] Node learned ring ID: %d", msg.RingID)
}

// ----- Leave -----

func SendLeave(ml *membership.MembershipList, self *node.Node) {
	if ml == nil || self == nil {
		return
	}
	leaveMsg := messages.Message{
		Type:           messages.MsgLeave,
		ID:             self.ID,
		IP:             self.IP,
		Port:           self.Port,
		MembershipList: *ml,
		MessageSentAt:  time.Now(),
	}
	for _, m := range ml.Members {
		if m.IP == self.IP && m.Port == self.Port {
			continue
		}
		_ = SendJSONOverUDP(m.IP, m.Port, leaveMsg)
	}
}

func HandleIncomingLeave(msg *messages.Message, ml *membership.MembershipList, self *node.Node) {
	ml.RemoveMember(msg.ID)
	self.Ring.RemoveNode(msg.ID)
	log.Printf("[LEAVE] Node %d left the network", msg.ID)
}

// ----- Gossip -----

func SendGossip(targetIP string, targetPort int, ml *membership.MembershipList) error {
	addr := net.JoinHostPort(targetIP, strconv.Itoa(targetPort))
	udpAddr, err := net.ResolveUDPAddr("udp", addr)
	if err != nil {
		return fmt.Errorf("failed to resolve address %s: %w", addr, err)
	}

	conn, err := net.DialUDP("udp", nil, udpAddr)
	if err != nil {
		return fmt.Errorf("failed to dial UDP %s: %w", addr, err)
	}
	defer conn.Close()

	msg := messages.Message{
		ID:             ml.ID,
		IP:             ml.IP,
		Port:           ml.Port,
		Type:           messages.MsgHeartbeat,
		MembershipList: *ml,
		MessageSentAt:  time.Now(),
	}

	data, err := json.Marshal(msg)
	if err != nil {
		return fmt.Errorf("failed to marshal message: %w", err)
	}

	_, err = conn.Write(data)
	if err != nil {
		return fmt.Errorf("failed to send message to %s: %w", addr, err)
	}

	return nil
}

func HandleOutgoingGossip(ml *membership.MembershipList, k int) {
	if k <= 0 {
		return
	}

	// Build the set of eligible peers (exclude self).
	eligible := make([]membership.Member, 0, len(ml.Members))
	for _, member := range ml.Members {
		if member.IP == ml.IP && member.Port == ml.Port {
			continue
		}
		eligible = append(eligible, member)
	}
	if len(eligible) == 0 {
		return
	}

	if k > len(eligible) {
		k = len(eligible)
	}

	selected := make(map[int]struct{}, k)
	for len(selected) < k {
		index := rand.Intn(len(eligible))
		if _, exists := selected[index]; exists {
			continue
		}
		selected[index] = struct{}{}
		member := eligible[index]

		// fmt.Println("Sending gossip to: ", member.IP, member.Port)
		// fmt.Println("Membership list of the node: ", ml.Members)

		if err := SendGossip(member.IP, member.Port, ml); err != nil {
			log.Printf("Failed to send gossip to %s:%d: %v", member.IP, member.Port, err)
		}
	}
}

func HandleIncomingGossip(msg *messages.Message, ml *membership.MembershipList, dropRate float64) {
	if rand.Float64() < dropRate {
		// log.Printf("[DROP] Dropping gossip message from %s:%d", msg.IP, msg.Port)
		return
	}
	if len(msg.MembershipList.Members) > 0 {
		ml.AcceptIncomingMembershipList(&msg.MembershipList)
	}
}

// // ----- PING & ACK -----

// func SendPing(target membership.Member, ml *membership.MembershipList, timeout time.Duration) (string, error) {
// 	if ml == nil {
// 		return "", fmt.Errorf("membership list is nil")
// 	}

// 	addr := net.JoinHostPort(target.IP, strconv.Itoa(target.Port))
// 	udpAddr, err := net.ResolveUDPAddr("udp", addr)
// 	if err != nil {
// 		return "", fmt.Errorf("failed to resolve address %s: %w", addr, err)
// 	}

// 	conn, err := net.DialUDP("udp", nil, udpAddr)
// 	if err != nil {
// 		return "", fmt.Errorf("failed to dial UDP %s: %w", addr, err)
// 	}
// 	defer conn.Close()

// 	sentAt := time.Now()
// 	pingID := fmt.Sprintf("%d-%d-%d", ml.ID, target.ID, sentAt.UnixNano()+int64(rand.Intn(1<<16)))

// 	msg := messages.Message{
// 		ID:            ml.ID,
// 		IP:            ml.IP,
// 		Port:          ml.Port,
// 		Type:          messages.MsgPing,
// 		PingID:        pingID,
// 		MessageSentAt: sentAt,
// 	}

// 	data, err := json.Marshal(msg)
// 	if err != nil {
// 		return "", fmt.Errorf("failed to marshal message: %w", err)
// 	}

// 	if _, err = conn.Write(data); err != nil {
// 		return "", fmt.Errorf("failed to send message to %s: %w", addr, err)
// 	}

// 	addPendingAck(ml, pingID, target, timeout)
// 	return pingID, nil
// }

// func addPendingAck(ml *membership.MembershipList, pingID string, target membership.Member, timeout time.Duration) {
// 	if ml == nil {
// 		return
// 	}
// 	entry := membership.PendingAck{
// 		PingID:     pingID,
// 		TargetID:   target.ID,
// 		TargetIP:   target.IP,
// 		TargetPort: target.Port,
// 		SentAt:     time.Now(),
// 		Timeout:    timeout,
// 	}
// 	ml.PendingAcks = append(ml.PendingAcks, entry)
// }

// func removePendingAck(ml *membership.MembershipList, pingID string) {
// 	if ml == nil {
// 		return
// 	}
// 	for i := 0; i < len(ml.PendingAcks); i++ {
// 		if ml.PendingAcks[i].PingID == pingID {
// 			targetID := ml.PendingAcks[i].TargetID
// 			ml.PendingAcks = append(ml.PendingAcks[:i], ml.PendingAcks[i+1:]...)
// 			if ml.MissedAcks != nil {
// 				ml.MissedAcks[targetID] = 0
// 			}
// 			return
// 		}
// 	}
// }

// func HandleOutgoingPing(ml *membership.MembershipList, k int, timeout time.Duration) {
// 	if k <= 0 || ml == nil {
// 		return
// 	}

// 	eligible := make([]membership.Member, 0, len(ml.Members))
// 	for _, member := range ml.Members {
// 		if member.IP == ml.IP && member.Port == ml.Port {
// 			continue
// 		}
// 		eligible = append(eligible, member)
// 	}
// 	if len(eligible) == 0 {
// 		return
// 	}

// 	if k > len(eligible) {
// 		k = len(eligible)
// 	}

// 	selected := make(map[int]struct{}, k)
// 	for len(selected) < k {
// 		index := rand.Intn(len(eligible))
// 		if _, exists := selected[index]; exists {
// 			continue
// 		}
// 		selected[index] = struct{}{}
// 		member := eligible[index]

// 		// fmt.Println("Sending ping to: ", member.IP, member.Port)

// 		if _, err := SendPing(member, ml, timeout); err != nil {
// 			log.Printf("Failed to send ping to %s:%d: %v", member.IP, member.Port, err)
// 		}
// 	}
// }

// func HandleIncomingPing(msg *messages.Message, ml *membership.MembershipList, dropRate float64) {
// 	if rand.Float64() < dropRate {
// 		// log.Printf("[DROP] Dropping ping message from %s:%d", msg.IP, msg.Port)
// 		return
// 	}
// 	if ml == nil || msg == nil {
// 		return
// 	}
// 	ack := messages.Message{
// 		Type:           messages.MsgAck,
// 		ID:             ml.ID,
// 		IP:             ml.IP,
// 		Port:           ml.Port,
// 		PingID:         msg.PingID,
// 		MembershipList: *ml,
// 		MessageSentAt:  time.Now(),
// 	}

// 	if err := SendJSONOverUDP(msg.IP, msg.Port, ack); err != nil {
// 		log.Printf("failed to send ACK for ping %s to %s:%d: %v", msg.PingID, msg.IP, msg.Port, err)
// 	}
// }

// func HandleIncomingAck(msg *messages.Message, ml *membership.MembershipList, dropRate float64) {
// 	if rand.Float64() < dropRate {
// 		// log.Printf("[DROP] Dropping ACK message from %s:%d", msg.IP, msg.Port)
// 		return
// 	}
// 	if ml == nil || msg == nil {
// 		return
// 	}
// 	if msg.PingID == "" {
// 		return
// 	}
// 	removePendingAck(ml, msg.PingID)
// 	if len(msg.MembershipList.Members) > 0 {
// 		ml.AcceptIncomingMembershipList(&msg.MembershipList)
// 	}
// }

// func ProcessExpiredPings(ml *membership.MembershipList, suspectTimeout, detectionTimeout time.Duration, mode string) []membership.PendingAck {
// 	if ml == nil || len(ml.PendingAcks) == 0 {
// 		return nil
// 	}
// 	expired := make([]membership.PendingAck, 0)
// 	now := time.Now()
// 	i := 0
// 	for i < len(ml.PendingAcks) {
// 		ack := ml.PendingAcks[i]
// 		if now.Sub(ack.SentAt) >= ack.Timeout {
// 			expired = append(expired, ack)
// 			ml.PendingAcks = append(ml.PendingAcks[:i], ml.PendingAcks[i+1:]...)
// 			if ml.MissedAcks != nil {
// 				ml.MissedAcks[ack.TargetID]++
// 			}
// 			MarkMemberSuspect(ml, ack.TargetID, suspectTimeout, mode)
// 			continue
// 		}
// 		i++
// 	}
// 	return expired
// }

// func MarkMemberSuspect(ml *membership.MembershipList, id uint32, suspectTimeout time.Duration, mode string) {
// 	if ml == nil {
// 		return
// 	}
// 	const requiredMisses = 3
// 	for i := range ml.Members {
// 		if ml.Members[i].ID != id {
// 			continue
// 		}

// 		if ml.Members[i].Status == "dead" {
// 			continue
// 		}

// 		switch mode {
// 		case "suspicious":
// 			switch ml.Members[i].Status {
// 			case "alive":
// 				log.Printf("[SUSPECT] Node %d is considered suspect by node %d because of ping timeout.", ml.Members[i].ID, ml.ID)
// 				ml.Members[i].Incarnation++
// 				ml.Members[i].Status = "suspect"
// 			case "suspect":
// 				if time.Since(ml.Members[i].LastUpdated) > suspectTimeout {
// 					log.Printf("[DEAD] Node %d is considered dead by node %d because of ping timeout.", ml.Members[i].ID, ml.ID)
// 					ml.Members[i].Status = "dead"
// 				}
// 			}
// 		case "non-suspicious":
// 			misses := 0
// 			if ml.MissedAcks != nil {
// 				misses = ml.MissedAcks[id]
// 			}
// 			if misses >= requiredMisses {
// 				log.Printf("[DEAD] Node %d is considered dead by node %d after %d consecutive ping timeouts.", ml.Members[i].ID, ml.ID, misses)
// 				ml.Members[i].Status = "dead"
// 			} else {
// 				log.Printf("[MissedAck] Node %d missed %d consecutive pings", ml.Members[i].ID, misses)
// 			}
// 		}
// 		break
// 	}
// }
