package leader_worker

import (
	"fmt"
	"log"
	"rainstorm/membership"
	"sync"
)

type WorkerState struct {
	ID   uint32
	IP   string
	Port int
}

type Manager struct {
	mu       sync.RWMutex
	workers  map[uint32]*WorkerState
	isLeader bool
}

var (
	instance *Manager
	once     sync.Once
)

// Call this on startup to initialize the manager.
func InitManager(isLeader bool) *Manager {
	once.Do(func() {
		instance = &Manager{
			workers:  make(map[uint32]*WorkerState),
			isLeader: isLeader,
		}
		role := "Worker"
		if isLeader {
			role = "Leader"
		}
		log.Printf("[RainStorm-Manager] Initialized as %s", role)
	})
	return instance
}

func GetManager() *Manager {
	return instance
}
func (m *Manager) IsLeader() bool {
	return m.isLeader
}

func GetLeaderAddr() (string, int, error) {
	leader := GetLeader()
	if leader == nil {
		return "", 0, fmt.Errorf("leader not currently elected or known")
	}
	return leader.IP, leader.Port, nil
}

// returns a copy of all active workers
func (m *Manager) GetAvailableWorkers() []*WorkerState {
	m.mu.RLock()
	defer m.mu.RUnlock()

	result := make([]*WorkerState, 0, len(m.workers))
	for _, w := range m.workers {
		result = append(result, &WorkerState{
			ID:   w.ID,
			IP:   w.IP,
			Port: w.Port,
		})
	}
	return result
}

// syncs the workers with the membership list
// returns list of failed worker IDs for recovery
func (m *Manager) SyncWorkers(ml *membership.MembershipList) []uint32 {
	if !m.isLeader {
		return nil
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	aliveMap := make(map[uint32]bool)
	var failedWorkerIDs []uint32

	// Update/Add workers based on Membership List
	for _, member := range ml.Members {
		if member.ID == 0 || member.Status == "dead" {
			continue
		}

		aliveMap[member.ID] = true

		if _, exists := m.workers[member.ID]; !exists {
			m.workers[member.ID] = &WorkerState{
				ID:   member.ID,
				IP:   member.IP,
				Port: member.Port,
			}
			log.Printf("[RainStorm-Manager] Discovered new worker: %d (%s:%d)", member.ID, member.IP, member.Port)
		}
	}

	// Remove workers that are no longer in Membership List
	for id := range m.workers {
		if !aliveMap[id] {
			log.Printf("[RainStorm-Manager] Worker %d detected failure", id)
			failedWorkerIDs = append(failedWorkerIDs, id)
			delete(m.workers, id)
		}
	}

	return failedWorkerIDs
}
