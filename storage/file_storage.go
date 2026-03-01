package storage

import (
	"fmt"
	"os"
	"path/filepath"
	"rainstorm/hashing"
	"sync"
	"time"
)

const (
	replicaDir        = "replica"
	ReplicationNumber = 3 // Number of replicas for each file
)

type FileMetadata struct {
	Filename     string `json:"filename"`
	FileID       uint32 `json:"file_id"`
	ReplicaIndex uint32 // index of the replica in the target nodes, 0 is the primary replica
	Version      int64  // Version number
	Size         int64  // size in bytes
	CreatedAt    time.Time
	LastUpdated  time.Time
}

type FileStorage struct {
	files  map[string]*FileMetadata // Map from Filename to metadata
	nodeID uint32                   // node's membership ID
	ringID uint32                   // node's ring ID
	mu     sync.RWMutex
}

// creates a new file storage manager
func NewFileStorage(nodeID uint32, ringID uint32) *FileStorage {
	return &FileStorage{
		files:  make(map[string]*FileMetadata),
		nodeID: nodeID,
		ringID: ringID,
	}
}

func (fs *FileStorage) SetRingID(ringID uint32) {
	fs.ringID = ringID
}

// checks if this node is responsible for storing a file
func (fs *FileStorage) IsFileResponsible(filename string, n int, successors []hashing.RingNode) bool {
	for _, successor := range successors {
		if successor.RingID == fs.ringID {
			return true
		}
	}
	return false
}

// AddFile adds a file to storage
func (fs *FileStorage) AddFile(filename string, localFilePath string, replicaIndex uint32) (*FileMetadata, error) {
	fs.mu.Lock()
	defer fs.mu.Unlock()

	fileID := hashing.HashToRing(filename)

	// if file already exists, return the metadata
	if metadata, exists := fs.files[filename]; exists {
		return metadata, nil
	}

	// gets the file size
	fileInfo, err := os.Stat(localFilePath)
	if err != nil {
		return nil, err
	}

	metadata := &FileMetadata{
		FileID:       fileID,
		Filename:     filename,
		Version:      1,
		Size:         fileInfo.Size(),
		ReplicaIndex: replicaIndex,
		CreatedAt:    time.Now(),
		LastUpdated:  time.Now(),
	}

	fs.files[filename] = metadata
	return metadata, nil
}

// retrieves file metadata by FileID
func (fs *FileStorage) GetFile(filename string) (*FileMetadata, bool) {
	fs.mu.RLock()
	defer fs.mu.RUnlock()

	metadata, exists := fs.files[filename]
	if !exists {
		return nil, false
	}
	return metadata, true
}

// retrieves file metadata by filename
func (fs *FileStorage) GetFileByFilename(filename string) (*FileMetadata, bool) {
	return fs.GetFile(filename)
}

// returns all files stored on this node
func (fs *FileStorage) ListFiles() []FileMetadata {
	fs.mu.RLock()
	defer fs.mu.RUnlock()

	files := make([]FileMetadata, 0, len(fs.files))
	for _, metadata := range fs.files {
		files = append(files, *metadata)
	}
	return files
}

// // returns the local path where a file should be stored
// func (fs *FileStorage) GetLocalPath(filename string) string {
// 	fileIDValue := hashing.GetFileRingID(filename)
// 	fileID := fmt.Sprintf("%d", fileIDValue)
// 	return filepath.Join(fs.baseDir, fileID)
// }

// removes a file from storage
func (fs *FileStorage) RemoveFile(filename string) error {
	fs.mu.Lock()
	defer fs.mu.Unlock()

	metadata, exists := fs.files[filename]
	if !exists {
		return nil
	}

	replicaBase := fmt.Sprintf("replica_%d", fs.nodeID)
	if err := os.Remove(filepath.Join(replicaBase, metadata.Filename)); err != nil && !os.IsNotExist(err) {
		return err
	}

	delete(fs.files, filename)
	return nil
}

// updates the version number of a file
func (fs *FileStorage) UpdateFileVersion(rainstormFilename string, version int64) error {
	fs.mu.Lock()
	defer fs.mu.Unlock()

	metadata, exists := fs.files[rainstormFilename]
	if !exists {
		return os.ErrNotExist
	}

	metadata.Version = version
	metadata.LastUpdated = time.Now()
	return nil
}

// // updates both size and version of a file. Kepp it up to date
func (fs *FileStorage) UpdateFileSizeAndVersion(filename string, newSize int64) {
	fs.mu.Lock()
	defer fs.mu.Unlock()

	metadata, exists := fs.files[filename]
	if exists {
		metadata.Size = newSize
		metadata.Version++
		metadata.LastUpdated = time.Now()
	}
}

// SetReplicaIndex updates the replica index for a file
func (fs *FileStorage) SetReplicaIndex(filename string, newIndex uint32) {
	fs.mu.Lock()
	defer fs.mu.Unlock()

	if metadata, exists := fs.files[filename]; exists {
		metadata.ReplicaIndex = newIndex
		metadata.LastUpdated = time.Now()
	}
}

// // getter for node's ID
// func (fs *FileStorage) GetNodeID() uint32 {
// 	return fs.nodeID
// }

// // getter for node's ring ID
// func (fs *FileStorage) GetRingID() uint32 {
// 	return fs.ringID
// }
