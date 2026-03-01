package utilities

import (
	"fmt"
	"log"
	"rainstorm/hashing"
	"rainstorm/membership"
	"rainstorm/node"
	"rainstorm/storage"
)

// ListMem lists the current elements in the membership list, with id, ip, port, and the members listed in it.
func ListMem(membershipList []membership.Member) {
	fmt.Println("ID\tIP\tPort\tStatus\tIncarnation\tLastUpdated")
	for _, member := range membershipList {
		log.Printf("%d\t%s\t%d\t%s\t%d\t%s\n", member.ID, member.IP, member.Port, member.Status, member.Incarnation, member.LastUpdated)
	}
}

// // lists the membership list and also prints the ring ID for each node, sorted by nodeID
// func ListMemIDs(membershipList []membership.Member) {
// 	// sorts by ID for consistent output
// 	sorted := make([]membership.Member, len(membershipList))
// 	copy(sorted, membershipList)
// 	sort.Slice(sorted, func(i, j int) bool {
// 		return sorted[i].ID < sorted[j].ID
// 	})

// 	fmt.Println("ID\tRingID\t\t\t\tIP\tPort\tStatus\tIncarnation\tLastUpdated")
// 	for _, member := range sorted {
// 		log.Printf("%d\t%d\t%s\t%d\t%s\t%d\t%s\n",
// 			member.ID, member.RingID, member.IP, member.Port,
// 			member.Status, member.Incarnation, member.LastUpdated)
// 	}
// }

// List shows the current id, ip, port
func List(currentMember membership.Member) {
	log.Printf("ID: %d, IP: %s, Port: %d\n", currentMember.ID, currentMember.IP, currentMember.Port)
}

// DisplaySuspects displays the suspected nodes in the membership list
func DisplaySuspects(suspects []membership.Member) {
	fmt.Println("Suspected Nodes:")
	for _, suspect := range suspects {
		log.Printf("ID: %d, IP: %s, Port: %d\n", suspect.ID, suspect.IP, suspect.Port)
	}
}

// DisplayProtocol displays a pair that is <{gossip, ping}, {suspect, nosuspect}>
func DisplayProtocol(protocolType string, suspectStatus string) {
	log.Printf("Protocol: <%s, %s>\n", protocolType, suspectStatus)
}

func DisplayRing(ring *hashing.Ring) {
	fmt.Println("Ring:")
	for _, node := range ring.GetNodes() {
		fmt.Printf("Node: %d, RingID: %d, IP: %s, Port: %d\n", node.MemberID, node.RingID, node.IP, node.Port)
	}
}

func DisplayFileStorage(self *node.Node) {
	fmt.Printf("File Storage at node %d, RingID: %d:\n", self.ID, self.RingID)
	for _, file := range self.FileStorage.ListFiles() {
		fmt.Printf("File: %s, FileID: %d, Size: %d, ReplicaIndex: %d\n", file.Filename, file.FileID, file.Size, file.ReplicaIndex)
	}
}

func ListrainstormFiles(self *node.Node, filename string) {
	fileID := hashing.HashToRing(filename)
	successors := self.Ring.FindSuccessors(fileID, storage.ReplicationNumber)
	fmt.Printf("Replicas for file %s (FileID: %d):\n", filename, fileID)
	for i, node := range successors {
		fmt.Printf("Replica %d: Node: %d, RingID: %d, IP: %s, Port: %d\n", i, node.MemberID, node.RingID, node.IP, node.Port)
	}
}

func PrintHelp() {
	fmt.Println("Commands:")
	fmt.Println("  list        - show introducer id/ip/port")
	fmt.Println("  members     - list membership entries")
	fmt.Println("  list_mem_ids - list membership entries with ring IDs (sorted by nodeID)")
	fmt.Println("  protocol    - show <gossip|ping, suspicious|non-suspicious>")
	fmt.Println("  suspects    - list currently suspected nodes")
	fmt.Println("  help        - show this help")
	fmt.Println("  quit        - exit")
}
