package file_operations

import (
	"encoding/json"
	"fmt"
	"log"
	"net"
	"os"
	"path/filepath"
	"rainstorm/hashing"
	"rainstorm/messages"
	"rainstorm/node"
	"sort"
	"strconv"
	"sync"
	"time"
)

const (
	ReplicationNumber  = 3 // Number of replicas for each file
	TCPTimeout         = 10 * time.Second
	ReplicationRetries = 3 // number of retries for replication
)

var fileAppendLocks sync.Map // key: filename -> *sync.Mutex

func getFileLock(name string) *sync.Mutex {
	if v, ok := fileAppendLocks.Load(name); ok {
		return v.(*sync.Mutex)
	}
	m := &sync.Mutex{}
	actual, _ := fileAppendLocks.LoadOrStore(name, m)
	return actual.(*sync.Mutex)
}

func sendTCPMessage(ip string, port int, msg *messages.Message, timeout time.Duration) (*messages.Message, error) {
	addr := net.JoinHostPort(ip, strconv.Itoa(port))
	conn, err := net.DialTimeout("tcp", addr, timeout)
	if err != nil {
		return nil, err
	}
	defer conn.Close()

	conn.SetDeadline(time.Now().Add(timeout))

	// send message
	encoder := json.NewEncoder(conn)
	if err := encoder.Encode(msg); err != nil {
		return nil, err
	}

	// read response
	decoder := json.NewDecoder(conn)
	var response messages.Message
	if err := decoder.Decode(&response); err != nil {
		return nil, err
	}

	return &response, nil
}

// sends a file to the primary replica for creation
func CreateFile(filename string, localFilePath string, self *node.Node) error {
	// hash the filename to the file ID
	fileID := hashing.HashToRing(filename)
	// Find the primary replica from the Ring
	targetNodes := self.Ring.FindSuccessors(fileID, ReplicationNumber)

	for _, node := range targetNodes {
		log.Printf("target node: %s:%d", node.IP, node.Port)
	}

	if len(targetNodes) < ReplicationNumber {
		// return fmt.Errorf("not enough replicas available for file '%s'", filename)
		log.Printf("not enough replicas available for file '%s'", filename)
	}

	fileData, err := os.ReadFile(localFilePath)
	if err != nil {
		return fmt.Errorf("failed to read local file: %v", err)
	}
	fmt.Printf("File data: %s\n", string(fileData))

	for i, node := range targetNodes {
		msg := &messages.Message{
			Type:         messages.MsgCreateFileRequest,
			Filename:     filename,
			FileID:       fileID,
			FileData:     fileData,
			FileSize:     int64(len(fileData)),
			ReplicaIndex: uint32(i),
		}
		response, err := sendTCPMessage(node.IP, node.Port, msg, TCPTimeout)
		if err != nil {
			return fmt.Errorf("failed to send create file request to replica %d: %v", i, err)
		}
		if response != nil {
			if !response.Success {
				return fmt.Errorf("create file failed on replica %d: %s", i, response.Error)
			}
		}
		fmt.Printf("File '%s' (FileID: %d) created successfully on node %d, RingID: %d\n", filename, response.FileID, response.ID, response.RingID)
	}

	return nil
}

func HandleIncomingCreateFile(msg *messages.Message, self *node.Node) *messages.Message {
	if msg.Filename == "" {
		log.Printf("Failed to create file: missing filename")
		return &messages.Message{
			Type:    messages.MsgCreateFileResponse,
			Success: false,
			Error:   "Filename required",
		}
	}
	// Allow empty data to create an empty file (used by RainStorm when first appending).
	if msg.FileData == nil {
		msg.FileData = []byte{}
	}

	// Check if responsible
	fileID := hashing.HashToRing(msg.Filename)
	successors := self.Ring.FindSuccessors(fileID, ReplicationNumber)
	if !self.FileStorage.IsFileResponsible(msg.Filename, ReplicationNumber, successors) {
		log.Printf("Failed to create file '%s': not responsible on this node", msg.Filename)
		return &messages.Message{
			Type:    messages.MsgCreateFileResponse,
			Success: false,
			Error:   "This node is not responsible for this file",
		}
	}

	// Ensure replica directory exists and write the file
	replicaDir := fmt.Sprintf("replica_%d", self.ID)
	if err := os.MkdirAll(replicaDir, 0755); err != nil {
		log.Printf("Failed to create replica dir: %v", err)
		return &messages.Message{
			Type:    messages.MsgCreateFileResponse,
			Success: false,
			Error:   fmt.Sprintf("Failed to prepare storage: %v", err),
		}
	}

	filePath := filepath.Join(replicaDir, msg.Filename)
	if err := os.WriteFile(filePath, msg.FileData, 0644); err != nil {
		log.Printf("Failed to write file '%s': %v", msg.Filename, err)
		return &messages.Message{
			Type:    messages.MsgCreateFileResponse,
			Success: false,
			Error:   fmt.Sprintf("Failed to write file: %v", err),
		}
	}

	metadata, err := self.FileStorage.AddFile(msg.Filename, filePath, msg.ReplicaIndex)
	if err != nil {
		log.Printf("Failed to add metadata for '%s': %v", msg.Filename, err)
		return &messages.Message{
			Type:    messages.MsgCreateFileResponse,
			Success: false,
			Error:   fmt.Sprintf("Failed to save metadata: %v", err),
		}
	}

	log.Printf("[FILE] Created '%s' (FileID=%d, size=%d bytes, replicaIndex=%d)",
		msg.Filename, fileID, len(msg.FileData), msg.ReplicaIndex)

	return &messages.Message{
		Type:         messages.MsgCreateFileResponse,
		ID:           self.ID,
		RingID:       self.RingID,
		Filename:     msg.Filename,
		FileID:       metadata.FileID,
		FileSize:     metadata.Size,
		ReplicaIndex: msg.ReplicaIndex,
		Success:      true,
	}
}

// retrieves a file from a replica
func GetFile(filename string, localFilePath string, self *node.Node) error {
	if filename == "" {
		return fmt.Errorf("filename required")
	}
	// 1) hash and find primary
	fileID := hashing.HashToRing(filename)
	successors := self.Ring.FindSuccessors(fileID, ReplicationNumber)
	if len(successors) == 0 {
		return fmt.Errorf("no replicas found for '%s'", filename)
	}
	primary := successors[0]

	// 2) send GET_FILE to primary
	msg := &messages.Message{
		Type:     messages.MsgGetFileRequest,
		Filename: filename,
	}
	resp, err := sendTCPMessage(primary.IP, primary.Port, msg, TCPTimeout)
	if err != nil {
		return fmt.Errorf("failed to request file: %v", err)
	}
	if resp == nil || !resp.Success {
		if resp != nil && resp.Error != "" {
			return fmt.Errorf("get failed: %s", resp.Error)
		}
		return fmt.Errorf("get failed: empty/unsuccessful response")
	}

	// 4) save to localFilePath
	if err := os.WriteFile(localFilePath, resp.FileData, 0644); err != nil {
		return fmt.Errorf("failed to write local file: %v", err)
	}
	log.Printf("[FILE] Retrieved '%s' (%d bytes) -> %s", filename, len(resp.FileData), localFilePath)

	return nil
}

// // handles GET_FILE message from client
func HandleGetFile(msg *messages.Message, self *node.Node) *messages.Message {
	if msg.Filename == "" {
		return &messages.Message{
			Type:    messages.MsgGetFileResponse,
			Success: false,
			Error:   "Filename required",
		}
	}
	// Compute path and read from replica storage
	replicaPath := filepath.Join(fmt.Sprintf("replica_%d", self.ID), msg.Filename)
	data, err := os.ReadFile(replicaPath)
	if err != nil {
		return &messages.Message{
			Type:    messages.MsgGetFileResponse,
			Success: false,
			Error:   fmt.Sprintf("Failed to read file: %v", err),
		}
	}
	fileID := hashing.HashToRing(msg.Filename)
	return &messages.Message{
		Type:     messages.MsgGetFileResponse,
		Filename: msg.Filename,
		FileID:   fileID,
		FileData: data,
		FileSize: int64(len(data)),
		Success:  true,
	}
}

// // appends data from a local file to a file in rainstorm
func AppendFile(filename string, localFilePath string, self *node.Node) error {
	if filename == "" || localFilePath == "" {
		return fmt.Errorf("filename and local file path required")
	}
	// Read local file data to append
	appendData, err := os.ReadFile(localFilePath)
	if err != nil {
		return fmt.Errorf("failed to read local file: %v", err)
	}
	// Hash rainstorm filename to fileID and find replicas
	fileID := hashing.HashToRing(filename)
	successors := self.Ring.FindSuccessors(fileID, ReplicationNumber)
	if len(successors) == 0 {
		return fmt.Errorf("no replicas found for '%s'", filename)
	}

	// Log initiation of append
	log.Printf("[APPEND] Initiating append of '%s' (%d bytes) to %d replicas", filename, len(appendData), len(successors))

	// Send append request to each replica (including primary) concurrently
	var wg sync.WaitGroup
	errCh := make(chan error, len(successors))
	for _, n := range successors {
		n := n
		wg.Add(1)
		go func() {
			defer wg.Done()
			msg := &messages.Message{
				Type:     messages.MsgAppendFileRequest,
				Filename: filename,
				FileID:   fileID,
				FileData: appendData,
				FileSize: int64(len(appendData)),
			}
			resp, err := sendTCPMessage(n.IP, n.Port, msg, TCPTimeout)
			if err != nil {
				errCh <- fmt.Errorf("failed to send append request to %s:%d: %v", n.IP, n.Port, err)
				return
			}
			if resp == nil || !resp.Success {
				if resp != nil && resp.Error != "" {
					errCh <- fmt.Errorf("append failed at %s:%d: %s", n.IP, n.Port, resp.Error)
				} else {
					errCh <- fmt.Errorf("append failed at %s:%d: empty/unsuccessful response", n.IP, n.Port)
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for e := range errCh {
		if e != nil {
			return e
		}
	}
	log.Printf("[APPEND] Appended %d bytes to '%s' on %d replicas", len(appendData), filename, len(successors))
	return nil
}

// MulticastAppend sends MULTICAST_APPEND to specified VMs (by MemberID) with their local file paths
func MulticastAppend(rainstormFilename string, vmToLocal map[uint32]string, self *node.Node) error {
	if rainstormFilename == "" || len(vmToLocal) == 0 {
		return fmt.Errorf("filename and at least one target required")
	}
	// Build lookup of memberID -> ring node from ring
	nodes := self.Ring.GetNodes()
	memberToNode := make(map[uint32]hashing.RingNode)
	for _, rn := range nodes {
		memberToNode[rn.MemberID] = rn
	}
	var wg sync.WaitGroup
	errCh := make(chan error, len(vmToLocal))
	for memberID, localPath := range vmToLocal {
		rn, ok := memberToNode[memberID]
		if !ok {
			errCh <- fmt.Errorf("member %d not found in ring", memberID)
			continue
		}
		lp := localPath
		wg.Add(1)
		go func(rn hashing.RingNode) {
			defer wg.Done()
			msg := &messages.Message{
				Type:           messages.MsgMulticastAppendRequest,
				Filename:       rainstormFilename,
				AppendFilename: lp,
			}
			resp, err := sendTCPMessage(rn.IP, rn.Port, msg, TCPTimeout)
			if err != nil {
				errCh <- fmt.Errorf("failed to send multicast append to %s:%d: %v", rn.IP, rn.Port, err)
				return
			}
			if resp == nil || !resp.Success {
				if resp != nil && resp.Error != "" {
					errCh <- fmt.Errorf("multicast append failed at %s:%d: %s", rn.IP, rn.Port, resp.Error)
				} else {
					errCh <- fmt.Errorf("multicast append failed at %s:%d: empty/unsuccessful response", rn.IP, rn.Port)
				}
			}
		}(rn)
	}
	wg.Wait()
	close(errCh)
	for e := range errCh {
		if e != nil {
			return e
		}
	}
	return nil
}

func HandleAppendFile(msg *messages.Message, self *node.Node) *messages.Message {
	if msg.Filename == "" || len(msg.FileData) == 0 {
		return &messages.Message{
			Type:    messages.MsgAppendFileResponse,
			Success: false,
			Error:   "Filename and file data required",
		}
	}
	// Ensure file exists in FileStorage metadata
	if _, exists := self.FileStorage.GetFile(msg.Filename); !exists {
		return &messages.Message{
			Type:    messages.MsgAppendFileResponse,
			Success: false,
			Error:   fmt.Sprintf("File '%s' does not exist on this node", msg.Filename),
		}
	}
	// Log receipt of append on a VM that stores the file
	log.Printf("[APPEND] VM storing file is appending '%s' (incoming %d bytes)", msg.Filename, len(msg.FileData))
	// Append data to replica/filename with per-file lock
	lock := getFileLock(msg.Filename)
	lock.Lock()
	defer lock.Unlock()

	replicaPath := filepath.Join(fmt.Sprintf("replica_%d", self.ID), msg.Filename)
	existing, err := os.ReadFile(replicaPath)
	if err != nil && !os.IsNotExist(err) {
		return &messages.Message{
			Type:    messages.MsgAppendFileResponse,
			Success: false,
			Error:   fmt.Sprintf("Failed to read existing file: %v", err),
		}
	}
	newData := append(existing, msg.FileData...)
	if err := os.WriteFile(replicaPath, newData, 0644); err != nil {
		return &messages.Message{
			Type:    messages.MsgAppendFileResponse,
			Success: false,
			Error:   fmt.Sprintf("Failed to append file: %v", err),
		}
	}
	// Update metadata in FileStorage
	self.FileStorage.UpdateFileSizeAndVersion(msg.Filename, int64(len(newData)))

	return &messages.Message{
		Type:     messages.MsgAppendFileResponse,
		Filename: msg.Filename,
		FileID:   msg.FileID,
		FileSize: int64(len(newData)),
		Success:  true,
	}
}

// HandleMulticastAppend receives a MULTICAST_APPEND and performs a local append (reading the provided local path) via AppendFile
func HandleMulticastAppend(msg *messages.Message, self *node.Node) *messages.Message {
	if msg.Filename == "" || msg.AppendFilename == "" {
		return &messages.Message{
			Type:    messages.MsgMulticastAppendResponse,
			Success: false,
			Error:   "Filename and append filename required",
		}
	}
	// If this VM stores the file, log the activity
	if _, exists := self.FileStorage.GetFile(msg.Filename); exists {
		log.Printf("[APPEND] Received multicast append request for stored file '%s' (source path: %s)", msg.Filename, msg.AppendFilename)
	}
	if _, err := os.Stat(msg.AppendFilename); err != nil {
		return &messages.Message{
			Type:    messages.MsgMulticastAppendResponse,
			Success: false,
			Error:   fmt.Sprintf("append source file not accessible: %v", err),
		}
	}
	if err := AppendFile(msg.Filename, msg.AppendFilename, self); err != nil {
		return &messages.Message{
			Type:    messages.MsgMulticastAppendResponse,
			Success: false,
			Error:   err.Error(),
		}
	}
	return &messages.Message{
		Type:     messages.MsgMulticastAppendResponse,
		Filename: msg.Filename,
		Success:  true,
	}
}

// GetFileFromReplica directly fetches a file from a specific replica (ip:port),
// after verifying that the target is indeed one of the replicas for the file.
func GetFileFromReplica(address string, filename string, localFilePath string, self *node.Node) error {
	if address == "" || filename == "" || localFilePath == "" {
		return fmt.Errorf("address, filename and local file path required")
	}
	host, portStr, err := net.SplitHostPort(address)
	if err != nil {
		return fmt.Errorf("invalid address %q (expected ip:port): %v", address, err)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil {
		return fmt.Errorf("invalid port in address %q: %v", address, err)
	}

	// Verify the target is actually one of the replicas for this file
	fileID := hashing.HashToRing(filename)
	successors := self.Ring.FindSuccessors(fileID, ReplicationNumber)
	found := false
	for _, n := range successors {
		if n.IP == host && n.Port == port {
			found = true
			break
		}
	}
	if !found {
		return fmt.Errorf("target %s is not a replica for '%s'", address, filename)
	}

	// Request the file from the specified replica
	req := &messages.Message{
		Type:     messages.MsgGetFileRequest,
		Filename: filename,
	}
	resp, err := sendTCPMessage(host, port, req, TCPTimeout)
	if err != nil {
		return fmt.Errorf("failed to request file from %s: %v", address, err)
	}
	if resp == nil || !resp.Success {
		if resp != nil && resp.Error != "" {
			return fmt.Errorf("getfromreplica failed: %s", resp.Error)
		}
		return fmt.Errorf("getfromreplica failed: empty/unsuccessful response")
	}

	// Write locally
	if err := os.WriteFile(localFilePath, resp.FileData, 0644); err != nil {
		return fmt.Errorf("failed to write local file: %v", err)
	}
	log.Printf("[GETFR] Retrieved '%s' from %s (%d bytes) -> %s", filename, address, len(resp.FileData), localFilePath)
	return nil
}

// MergeFile sends a merge request to the primary (successor[0]) to unify replicas
func MergeFile(filename string, self *node.Node) error {
	if filename == "" {
		return fmt.Errorf("filename required")
	}
	fileID := hashing.HashToRing(filename)
	successors := self.Ring.FindSuccessors(fileID, ReplicationNumber)
	if len(successors) == 0 {
		return fmt.Errorf("no replicas found for '%s'", filename)
	}
	primary := successors[0]

	msg := &messages.Message{
		Type:     messages.MsgMergeFileRequest,
		Filename: filename,
		FileID:   fileID,
	}
	resp, err := sendTCPMessage(primary.IP, primary.Port, msg, TCPTimeout)
	if err != nil {
		return fmt.Errorf("failed to request merge: %v", err)
	}
	if resp == nil || !resp.Success {
		if resp != nil && resp.Error != "" {
			return fmt.Errorf("merge failed: %s", resp.Error)
		}
		return fmt.Errorf("merge failed: empty/unsuccessful response")
	}
	log.Printf("[MERGE] Completed for '%s' across %d replicas", filename, len(successors))
	return nil
}

// HandleMergeFileRequest runs on the primary. It reads its local replica data and pushes to all other replicas.
func HandleMergeFileRequest(msg *messages.Message, self *node.Node) *messages.Message {
	if msg.Filename == "" {
		return &messages.Message{
			Type:    messages.MsgMergeFileResponse,
			Success: false,
			Error:   "Filename required",
		}
	}
	fileID := hashing.HashToRing(msg.Filename)
	successors := self.Ring.FindSuccessors(fileID, ReplicationNumber)
	if len(successors) == 0 {
		return &messages.Message{
			Type:    messages.MsgMergeFileResponse,
			Success: false,
			Error:   "No replicas found",
		}
	}
	// Verify self is the primary (best-effort; client should target primary)
	if successors[0].RingID != self.RingID {
		return &messages.Message{
			Type:    messages.MsgMergeFileResponse,
			Success: false,
			Error:   "This node is not the primary for the file",
		}
	}

	// Read primary's replica data under per-file lock
	lock := getFileLock(msg.Filename)
	lock.Lock()
	defer lock.Unlock()

	replicaPath := filepath.Join(fmt.Sprintf("replica_%d", self.ID), msg.Filename)
	data, err := os.ReadFile(replicaPath)
	if err != nil {
		return &messages.Message{
			Type:    messages.MsgMergeFileResponse,
			Success: false,
			Error:   fmt.Sprintf("failed to read primary data: %v", err),
		}
	}

	// Push data to all other replicas
	var wg sync.WaitGroup
	errCh := make(chan error, max(0, len(successors)-1))
	for _, rn := range successors[1:] {
		rn := rn
		wg.Add(1)
		go func() {
			defer wg.Done()
			push := &messages.Message{
				Type:     messages.MsgMergeWriteRequest,
				Filename: msg.Filename,
				FileID:   fileID,
				FileData: data,
				FileSize: int64(len(data)),
			}
			resp, err := sendTCPMessage(rn.IP, rn.Port, push, TCPTimeout)
			if err != nil {
				errCh <- fmt.Errorf("send merge write to %s:%d failed: %v", rn.IP, rn.Port, err)
				return
			}
			if resp == nil || !resp.Success {
				if resp != nil && resp.Error != "" {
					errCh <- fmt.Errorf("merge write failed at %s:%d: %s", rn.IP, rn.Port, resp.Error)
				} else {
					errCh <- fmt.Errorf("merge write failed at %s:%d: empty/unsuccessful response", rn.IP, rn.Port)
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for e := range errCh {
		if e != nil {
			return &messages.Message{
				Type:    messages.MsgMergeFileResponse,
				Success: false,
				Error:   e.Error(),
			}
		}
	}

	return &messages.Message{
		Type:     messages.MsgMergeFileResponse,
		Filename: msg.Filename,
		FileID:   fileID,
		Success:  true,
	}
}

// HandleMergeWrite overwrites the local replica with the primary's data
func HandleMergeWrite(msg *messages.Message, self *node.Node) *messages.Message {
	if msg.Filename == "" || len(msg.FileData) == 0 {
		return &messages.Message{
			Type:    messages.MsgMergeWriteResponse,
			Success: false,
			Error:   "Filename and file data required",
		}
	}
	// Ensure file exists as metadata on this node
	if _, exists := self.FileStorage.GetFile(msg.Filename); !exists {
		return &messages.Message{
			Type:    messages.MsgMergeWriteResponse,
			Success: false,
			Error:   fmt.Sprintf("File '%s' does not exist on this node", msg.Filename),
		}
	}

	lock := getFileLock(msg.Filename)
	lock.Lock()
	defer lock.Unlock()

	replicaDir := fmt.Sprintf("replica_%d", self.ID)
	if err := os.MkdirAll(replicaDir, 0755); err != nil {
		return &messages.Message{
			Type:    messages.MsgMergeWriteResponse,
			Success: false,
			Error:   fmt.Sprintf("Failed to prepare storage: %v", err),
		}
	}
	replicaPath := filepath.Join(replicaDir, msg.Filename)
	if err := os.WriteFile(replicaPath, msg.FileData, 0644); err != nil {
		return &messages.Message{
			Type:    messages.MsgMergeWriteResponse,
			Success: false,
			Error:   fmt.Sprintf("Failed to write merged data: %v", err),
		}
	}
	self.FileStorage.UpdateFileSizeAndVersion(msg.Filename, int64(len(msg.FileData)))

	return &messages.Message{
		Type:     messages.MsgMergeWriteResponse,
		Filename: msg.Filename,
		FileID:   msg.FileID,
		Success:  true,
	}
}

// max returns the maximum of two ints
func max(a, b int) int {
	if a > b {
		return a
	}
	return b
}

// HandleReplicateFile receives a request to store a full copy of a file as a replica (used during rebalancing)
func HandleReplicateFile(msg *messages.Message, self *node.Node) *messages.Message {
	if msg.Filename == "" || len(msg.FileData) == 0 {
		return &messages.Message{
			Type:    messages.MsgReplicateFileResponse,
			Success: false,
			Error:   "Filename and file data required",
		}
	}
	replicaDir := fmt.Sprintf("replica_%d", self.ID)
	if err := os.MkdirAll(replicaDir, 0755); err != nil {
		return &messages.Message{
			Type:    messages.MsgReplicateFileResponse,
			Success: false,
			Error:   fmt.Sprintf("Failed to prepare storage: %v", err),
		}
	}
	replicaPath := filepath.Join(replicaDir, msg.Filename)
	if err := os.WriteFile(replicaPath, msg.FileData, 0644); err != nil {
		return &messages.Message{
			Type:    messages.MsgReplicateFileResponse,
			Success: false,
			Error:   fmt.Sprintf("Failed to write file: %v", err),
		}
	}
	// Add or update metadata with provided replica index
	if _, exists := self.FileStorage.GetFile(msg.Filename); !exists {
		if _, err := self.FileStorage.AddFile(msg.Filename, replicaPath, msg.ReplicaIndex); err != nil {
			return &messages.Message{
				Type:    messages.MsgReplicateFileResponse,
				Success: false,
				Error:   fmt.Sprintf("Failed to add metadata: %v", err),
			}
		}
	} else {
		self.FileStorage.SetReplicaIndex(msg.Filename, msg.ReplicaIndex)
		self.FileStorage.UpdateFileSizeAndVersion(msg.Filename, int64(len(msg.FileData)))
	}
	log.Printf("[REBALANCE] Received replicated file '%s' as replicaIndex=%d", msg.Filename, msg.ReplicaIndex)
	return &messages.Message{
		Type:         messages.MsgReplicateFileResponse,
		Filename:     msg.Filename,
		FileID:       msg.FileID,
		ReplicaIndex: msg.ReplicaIndex,
		Success:      true,
	}
}

// BalanceReplication rebalances replicas for files on this node given a deleted member
func BalanceReplication(self *node.Node, deletedMemberID uint32) {
	files := self.FileStorage.ListFiles()
	for _, meta := range files {
		fileID := meta.FileID
		withDel := self.Ring.FindSuccessors(fileID, ReplicationNumber)
		// find index of deleted in current successors
		deletedIdx := -1
		for i, rn := range withDel {
			if rn.MemberID == deletedMemberID {
				deletedIdx = i
				break
			}
		}
		if deletedIdx == -1 {
			continue // this file's replica set unaffected
		}

		// Build successors without the deleted member
		nodes := self.Ring.GetNodes()
		filtered := make([]hashing.RingNode, 0, len(nodes))
		for _, rn := range nodes {
			if rn.MemberID != deletedMemberID {
				filtered = append(filtered, rn)
			}
		}
		without := findSuccessorsInNodes(filtered, fileID, ReplicationNumber)
		if len(without) == 0 {
			continue
		}

		// Update local replica index if needed
		if deletedIdx == 0 {
			// primary removed -> everyone shifts down by 1
			if meta.ReplicaIndex > 0 {
				newIdx := meta.ReplicaIndex - 1
				self.FileStorage.SetReplicaIndex(meta.Filename, newIdx)
				log.Printf("[REBALANCE] Decreased replicaIndex for '%s' from %d to %d (primary removed)", meta.Filename, meta.ReplicaIndex, newIdx)
			}
		} else {
			// non-primary removed -> only those after it shift down by 1
			if meta.ReplicaIndex > uint32(deletedIdx) {
				newIdx := meta.ReplicaIndex - 1
				self.FileStorage.SetReplicaIndex(meta.Filename, newIdx)
				log.Printf("[REBALANCE] Decreased replicaIndex for '%s' from %d to %d (replica %d removed)", meta.Filename, meta.ReplicaIndex, newIdx, deletedIdx)
			}
		}

		// If this node is (new or existing) primary, ensure replication to new tail (replicaIndex = 2)
		isPrimaryNow := without[0].MemberID == self.ID
		if isPrimaryNow {
			// Desired new replica index is always ReplicationNumber-1 (i.e., 2)
			desiredIdx := ReplicationNumber - 1
			if desiredIdx >= 0 && desiredIdx < len(without) {
				target := without[desiredIdx]
				// If target is self (degenerate small ring), skip
				if target.MemberID != self.ID {
					replicaPath := filepath.Join(fmt.Sprintf("replica_%d", self.ID), meta.Filename)
					data, err := os.ReadFile(replicaPath)
					if err != nil {
						log.Printf("[REBALANCE] Failed to read local file '%s' for replication: %v", meta.Filename, err)
						continue
					}
					log.Printf("[REBALANCE] Primary sending replicate for '%s' to %s:%d as replicaIndex=%d",
						meta.Filename, target.IP, target.Port, desiredIdx)
					req := &messages.Message{
						Type:         messages.MsgReplicateFileRequest,
						Filename:     meta.Filename,
						FileID:       fileID,
						FileData:     data,
						FileSize:     int64(len(data)),
						ReplicaIndex: uint32(desiredIdx),
					}
					resp, err := sendTCPMessage(target.IP, target.Port, req, TCPTimeout)
					if err != nil {
						log.Printf("[REBALANCE] Replication to %s:%d failed for '%s': %v", target.IP, target.Port, meta.Filename, err)
						continue
					}
					if resp == nil || !resp.Success {
						if resp != nil && resp.Error != "" {
							log.Printf("[REBALANCE] Replication NACK from %s:%d for '%s': %s", target.IP, target.Port, meta.Filename, resp.Error)
						} else {
							log.Printf("[REBALANCE] Replication NACK/empty from %s:%d for '%s'", target.IP, target.Port, meta.Filename)
						}
						continue
					}
					log.Printf("[REBALANCE] Replica for '%s' stored on %s:%d (ack received)", meta.Filename, target.IP, target.Port)
				}
			}
		}
	}
}

// findSuccessorsInNodes computes successors over an arbitrary nodes slice
func findSuccessorsInNodes(nodes []hashing.RingNode, fileID uint32, n int) []hashing.RingNode {
	if len(nodes) == 0 {
		return []hashing.RingNode{}
	}
	// sort by RingID (copy to avoid mutating original order)
	cp := make([]hashing.RingNode, len(nodes))
	copy(cp, nodes)
	sort.Slice(cp, func(i, j int) bool { return cp[i].RingID < cp[j].RingID })
	// find start idx
	startIdx := 0
	for i, rn := range cp {
		if rn.RingID >= fileID {
			startIdx = i
			break
		}
	}
	result := make([]hashing.RingNode, 0, n)
	for i := 0; i < n && i < len(cp); i++ {
		idx := (startIdx + i) % len(cp)
		result = append(result, cp[idx])
	}
	return result
}
