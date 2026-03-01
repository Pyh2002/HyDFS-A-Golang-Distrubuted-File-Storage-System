package rainstorm

import (
	"io"
	"log"
	"os/exec"
	"sync"
)

// ------------------------------------------------------------
// data types
// ------------------------------------------------------------
type Tuple struct {
	TupleID    uint64 // unique ID
	Key        string
	Value      string
	SourceTask string // src
	DestTask   string // dest
	IsEnd      bool
}

// Configuration types
// ------------------------------------------------------------
type OperatorType string

const (
	OperatorTransform      OperatorType = "transform"
	OperatorFilter         OperatorType = "filter"
	OperatorAggregateByKey OperatorType = "aggregate_by_key"
)

type OperatorConfig struct {
	Type    OperatorType // transform, filter, aggregate_by_key
	ExePath string       // path to the executable
	Args    []string     // arguments for the executable
}

type JobConfig struct {
	NStages           int
	NTasksPerStage    int
	Operators         []OperatorConfig
	rainstormSrcDir   string
	rainstormDestFile string
	ExactlyOnce       bool
	AutoscaleEnabled  bool
	InputRate         int // Tuples/sec
	LowWatermark      int
	HighWatermark     int
	JobID             string
}

// ------------------------------------------------------------
// runtime types
type TaskState string

const (
	TaskStatePending TaskState = "pending"
	TaskStateRunning TaskState = "running"
	TaskStateFailed  TaskState = "failed"
	TaskStateStopped TaskState = "stopped"
)

// ------------------------------------------------------------
// task
type Task struct {
	TaskID   string
	Stage    int // 1, 2, 3, ...
	Operator string
	Args     []string
	// Job layout (from assignment message) to assist routing
	TotalStages   int
	TasksPerStage int
	OutputFile    string
	CountMap      map[string]int // used when operator is count
	State         TaskState      // pending, running, failed, stopped
	InputChan     chan *Tuple    // Channel for receiving tuples
	WorkerID      uint32
	Logger        *log.Logger
	LogFilePath   string
	LogHandle     *RainstormFileLogger
	ExactlyOnce   bool
	SeenTupleIDs  map[uint64]struct{}
	JobID         string
	VerboseLog    string
	RecoveryLog   string
	PID           int
	Proc          *exec.Cmd
	ProcStdin     io.WriteCloser
	Killed        bool
	mu            sync.RWMutex
	// End-of-stream bookkeeping
	EndReceived bool
	EndTupleID  uint64
}

// ------------------------------------------------------------
// task manager
type TaskManager struct {
	mu    sync.RWMutex
	tasks map[string]*Task
}

var (
	workerTaskManager *TaskManager
	once              sync.Once
)

func GetTaskManager() *TaskManager {
	once.Do(func() {
		workerTaskManager = &TaskManager{
			tasks: make(map[string]*Task),
		}
	})
	return workerTaskManager
}

// ------------------------------------------------------------
// task manager methods
func (tm *TaskManager) AddTask(task *Task) {
	tm.mu.Lock()
	defer tm.mu.Unlock()
	tm.tasks[task.TaskID] = task
}

func (tm *TaskManager) GetTask(taskID string) *Task {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	return tm.tasks[taskID]
}

func (tm *TaskManager) RemoveTask(taskID string) {
	tm.mu.Lock()
	defer tm.mu.Unlock()
	delete(tm.tasks, taskID)
}

func (tm *TaskManager) GetAllTasks() map[string]*Task {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	result := make(map[string]*Task)
	for k, v := range tm.tasks {
		result[k] = v
	}
	return result
}
