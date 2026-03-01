package network

import (
	"encoding/json"
	"log"
	"net"
	"rainstorm/failture_detection"
	"rainstorm/file_operations"
	"rainstorm/membership"
	"rainstorm/messages"
	"rainstorm/node"
	rainstorm "rainstorm/streaming"
	"strconv"
)

// ----- VM IPs -----

var ServerIps = []string{
	"172.22.159.9",
	"172.22.95.195",
	"172.22.155.10",
	"172.22.159.10",
	"172.22.95.196",
	"172.22.155.11",
	"172.22.159.11",
	"172.22.95.197",
	"172.22.155.12",
	"172.22.159.12",
}

// var ServerIps = []string{
// 	"127.0.0.1",
// 	"127.0.0.1",
// 	"127.0.0.1",
// 	"127.0.0.1",
// 	"127.0.0.1",
// 	"127.0.0.1",
// 	"127.0.0.1",
// 	"127.0.0.1",
// }

// ----- Roles -----

const (
	RoleIntroducer = "introducer"
	RoleNode       = "node"
)

// ----- Listener -----
func ListenAndDispatchUDP(ip string, port int, role string,
	ml *membership.MembershipList, self *node.Node, nextID *uint32, dropRate float64) {

	addr := net.JoinHostPort(ip, strconv.Itoa(port))
	udpAddr, err := net.ResolveUDPAddr("udp", addr)
	if err != nil {
		log.Fatalf("Failed to resolve address %s: %v", addr, err)
	}

	conn, err := net.ListenUDP("udp", udpAddr)
	if err != nil {
		log.Fatalf("Failed to listen on %s: %v", addr, err)
	}
	defer conn.Close()

	log.Printf("UDP listener up on %s (role=%s)", addr, role)

	buf := make([]byte, 64*1024)
	for {
		n, remoteAddr, err := conn.ReadFromUDP(buf)
		if err != nil {
			log.Printf("ReadFromUDP error: %v", err)
			continue
		}
		var msg messages.Message
		if err := json.Unmarshal(buf[:n], &msg); err != nil {
			log.Printf("Ignoring malformed packet from %s: %v", remoteAddr.String(), err)
			continue
		}

		switch msg.Type {
		case messages.MsgJoin:
			if role != RoleIntroducer {
				log.Printf("JOIN received at non-introducer; ignoring (from %s)", remoteAddr.String())
				continue
			}
			if nextID == nil {
				log.Printf("JOIN received but nextID is nil (introducer misconfigured)")
				continue
			}
			// print("protocol: ", self.Protocol)
			// print("suspicious mode: ", self.SuspiciousMode)
			if err := failture_detection.HandleIncomingJoin(remoteAddr, &msg, ml, self, nextID); err != nil {
				log.Printf("HandleIncomingJoin error: %v", err)
			}

		case messages.MsgJoinOK:
			failture_detection.HandleIncomingJoinOK(&msg, ml, self)

		case messages.MsgNewNode:
			failture_detection.HandleIncomingNewNode(&msg, ml, self)

		case messages.MsgRingID:
			failture_detection.HandleIncomingRingID(&msg, ml, self)

		case messages.MsgHeartbeat:
			failture_detection.HandleIncomingGossip(&msg, ml, dropRate)

		// case messages.MsgPing:
		// 	HandleIncomingPing(&msg, ml, dropRate)

		// case messages.MsgAck:
		// 	HandleIncomingAck(&msg, ml, dropRate)

		case messages.MsgLeave:
			failture_detection.HandleIncomingLeave(&msg, ml, self)

		default:
			log.Printf("Unknown message type %v from %s", msg.Type, remoteAddr.String())
		}
	}
}

func ListenAndDispatchTCP(ip string, port int, role string, ml *membership.MembershipList, self *node.Node) {
	addr := net.JoinHostPort(ip, strconv.Itoa(port))
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		log.Fatalf("Failed to listen on %s: %v", addr, err)
	}
	log.Printf("TCP listener up on %s (protocol switch + file operations)", addr)
	defer listener.Close()

	for {
		conn, err := listener.Accept()
		if err != nil {
			log.Printf("TCP accept error on %s: %v", addr, err)
			continue
		}
		go func(c net.Conn) {
			defer c.Close()
			var msg messages.Message
			if err := json.NewDecoder(c).Decode(&msg); err != nil {
				log.Printf("Failed to decode TCP message from %s: %v", c.RemoteAddr(), err)
				return
			}
			var response *messages.Message
			switch msg.Type {
			case messages.MsgCreateFileRequest:
				response = file_operations.HandleIncomingCreateFile(&msg, self)
			case messages.MsgGetFileRequest:
				response = file_operations.HandleGetFile(&msg, self)
			case messages.MsgAppendFileRequest:
				response = file_operations.HandleAppendFile(&msg, self)
			case messages.MsgMulticastAppendRequest:
				response = file_operations.HandleMulticastAppend(&msg, self)
			case messages.MsgMergeFileRequest:
				response = file_operations.HandleMergeFileRequest(&msg, self)
			case messages.MsgMergeWriteRequest:
				response = file_operations.HandleMergeWrite(&msg, self)
			case messages.MsgReplicateFileRequest:
				response = file_operations.HandleReplicateFile(&msg, self)

			// Leader-Worker communication
			case messages.MsgTaskAssign:
				response = rainstorm.HandleAssignTask(&msg, self)
			case messages.MsgTaskAssignAck:
				rainstorm.HandleTaskAssignAck(&msg)
			case messages.MsgIncomingTuple:
				rainstorm.HandleIncomingTuple(&msg, self)
			case messages.MsgTaskResult:
				rainstorm.HandleTaskResult(&msg, self)
			case messages.MsgTaskKill:
				rainstorm.HandleTaskKill(&msg, self)

			default:
				log.Printf("Unknown message type %v from %s", msg.Type, c.RemoteAddr())
			}
			if response != nil {
				if err := json.NewEncoder(c).Encode(response); err != nil {
					log.Printf("Failed to send TCP response to %s: %v", c.RemoteAddr(), err)
				}
			}
		}(conn)
	}
}
