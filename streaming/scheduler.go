package rainstorm

import (
	"bufio"
	"encoding/json"
	"fmt"
	"log"
	"net"
	"os"
	"path/filepath"
	"rainstorm/leader_worker"
	"rainstorm/messages"
	"rainstorm/node"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// ------------------------------------------------------------
// Task location info (leader-side)
// ------------------------------------------------------------

type TaskLocation struct {
	TaskID    string
	Stage     int
	TaskIndex int

	WorkerID    uint32
	WorkerIP    string
	WorkerPort  int
	LogFile     string
	RecoveryLog string
	PID         int
}

type TaskInfo struct {
	TaskID      string
	Stage       int
	WorkerID    uint32
	WorkerIP    string
	WorkerPort  int
	PID         int
	LogFile     string
	RecoveryLog string
}

type pendingMeta struct {
	workerID uint32
	key      string
	value    string
	opArgs   string
}

type queuedSend struct {
	key   string
	value string
	stage int
}

func (s *Scheduler) pickHealthyTask(stage int, tupleID uint64, excludeWorker uint32) string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	tasks := s.StageTasks[stage]
	if len(tasks) == 0 {
		return ""
	}
	taskCount := len(tasks)
	start := int(tupleID % uint64(taskCount))
	for i := 0; i < taskCount; i++ {
		idx := (start + i) % taskCount
		if tasks[idx] == nil {
			continue
		}
		wid := tasks[idx].WorkerID
		if s.failedWorker[wid] || wid == excludeWorker {
			continue
		}
		return tasks[idx].TaskID
	}
	// fallback to any task (even excluded) if none healthy
	for i := 0; i < taskCount; i++ {
		if tasks[i] != nil {
			return tasks[i].TaskID
		}
	}
	return ""
}

// HandleTaskResult is invoked on the leader to collect worker outputs.
func HandleTaskResult(msg *messages.Message, self *node.Node) {
	s := GetScheduler()
	if s == nil || s.jobConfig == nil {
		return
	}
	// Only leader processes results
	if mgr := leader_worker.GetManager(); mgr == nil || !mgr.IsLeader() {
		return
	}
	stage := msg.Stage
	s.ackTuple(stage, msg.TupleID, msg.SourceTaskID)
	s.recordWorkerAck(msg)
	// dedupe on leader: discard duplicate tupleIDs per stage
	if msg.TupleID != 0 {
		s.mu.Lock()
		if s.seenTuples[stage] == nil {
			s.seenTuples[stage] = make(map[uint64]struct{})
		}
		if _, dup := s.seenTuples[stage][msg.TupleID]; dup {
			s.mu.Unlock()
			s.logRun("[RainStorm-Scheduler] DUPLICATE result ignored stage=%d tuple_id=%d from=%s", stage, msg.TupleID, msg.SourceTaskID)
			return
		}
		s.seenTuples[stage][msg.TupleID] = struct{}{}
		// stop timer and clear pending
		if timerMap, ok := s.stageTimers[stage]; ok {
			if t, ok2 := timerMap[msg.TupleID]; ok2 {
				t.Stop()
				delete(timerMap, msg.TupleID)
			}
		}
		if pendMap, ok := s.pending[stage]; ok {
			delete(pendMap, msg.TupleID)
		}
		s.mu.Unlock()
	}
	s.logRun("[RainStorm-Scheduler] Received result: stage=%d isEnd=%v key=%q value=%q from %s",
		stage, msg.IsEnd, msg.Key, msg.Value, msg.SourceTaskID)

	if msg.IsEnd {
		s.logTaskEnd(msg.SourceTaskID, stage, "end-of-stream")
		taskCount := s.getStageTaskCount(stage)
		if taskCount < 1 {
			taskCount = s.jobConfig.NTasksPerStage
		}

		s.mu.Lock()
		s.stageEnds[stage]++
		done := s.stageEnds[stage]
		// free worker for this task
		if loc, ok := s.TaskLocations[msg.SourceTaskID]; ok {
			delete(s.assignedWorkers, loc.WorkerID)
		}
		s.mu.Unlock()

		// Final stage: when all tasks ended, write output from buffered results.
		if stage >= s.jobConfig.NStages {
			if done >= taskCount {
				s.mu.Lock()
				results := s.stageResults[stage]
				delete(s.stageResults, stage)
				delete(s.stageEnds, stage)
				s.mu.Unlock()
				s.writeFinalOutput(results)
			}
			return
		}

		// Intermediate stage: when all tasks ended, send end to next stage.
		if done >= taskCount {
			nextStage := stage + 1
			nextCount := s.getStageTaskCount(nextStage)
			for i := 0; i < nextCount; i++ {
				taskID := fmt.Sprintf("Stage%d_Task%d", nextStage, i)
				s.sendEndToTask(taskID, nextStage)
			}
			s.mu.Lock()
			delete(s.stageEnds, stage)
			s.mu.Unlock()
		}
		return
	}

	// Non-end tuple
	s.recordTaskOutput(msg.SourceTaskID)

	if stage >= s.jobConfig.NStages {
		// Final stage: buffer for output
		s.mu.Lock()
		s.stageResults[stage] = append(s.stageResults[stage], msg)
		s.mu.Unlock()
		return
	}

	// Forward to next stage (leader-driven)
	nextStage := stage + 1
	op := s.jobConfig.Operators[nextStage-1]
	taskCount := s.getStageTaskCount(nextStage)
	destIdx := 0
	if op.Type == OperatorAggregateByKey {
		h := hashString(msg.Key)
		destIdx = int(h % uint32(taskCount))
	} else {
		destIdx = int(msg.TupleID % uint64(taskCount))
	}
	taskID := fmt.Sprintf("Stage%d_Task%d", nextStage, destIdx)
	if strings.EqualFold(op.ExePath, "count") {
		taskID = fmt.Sprintf("Stage%d_Task0", nextStage)
	}
	s.sendTupleToTask(taskID, msg.Key, msg.Value, nextStage, 0)
}

func (s *Scheduler) writeFinalOutput(results []*messages.Message) {
	if s.jobConfig == nil {
		return
	}
	outFile := resolveHydfsPath(s.jobConfig.rainstormDestFile)
	if outFile == "" {
		outFile = "output.txt"
	}
	finalOp := ""
	if len(s.jobConfig.Operators) > 0 {
		finalOp = strings.ToLower(s.jobConfig.Operators[s.jobConfig.NStages-1].ExePath)
	}
	finalType := s.jobConfig.Operators[s.jobConfig.NStages-1].Type
	if finalOp == "count" || finalType == OperatorAggregateByKey {
		counts := make(map[string]int)
		for _, r := range results {
			counts[r.Key]++
		}
		var lines []string
		for k, v := range counts {
			lines = append(lines, fmt.Sprintf("%s-%d", k, v))
		}
		content := strings.Join(lines, "\n") + "\n"
		_ = os.WriteFile(outFile, []byte(content), 0644)
	} else {
		var b strings.Builder
		for _, r := range results {
			// Skip empty values (e.g., filter operators emitting acks without payload)
			if strings.TrimSpace(r.Value) == "" {
				continue
			}
			b.WriteString(r.Value)
			b.WriteByte('\n')
		}
		_ = os.WriteFile(outFile, []byte(b.String()), 0644)
	}
	s.logRun("[RUN-END] job=%s Final output written to %s", s.jobID, outFile)
	fmt.Printf("[LEADER] task completed; writing output to %s\n", outFile)
	s.stopRunLogging("completed")
}

// ------------------------------------------------------------
// Scheduler singleton (leader-side)
// ------------------------------------------------------------

type Scheduler struct {
	mu sync.RWMutex

	jobConfig *JobConfig

	// stage -> list of tasks
	StageTasks map[int][]*TaskLocation

	// taskID -> location
	TaskLocations map[string]*TaskLocation

	// leader-side buffers per stage
	stageResults map[int][]*messages.Message
	stageEnds    map[int]int

	// Per-run logging/metrics
	runLogger            *RainstormFileLogger
	jobID                string
	taskOutputCounts     map[string]int64
	prevTaskOutputCounts map[string]int64
	metricsStopCh        chan struct{}
	metricsTicker        *time.Ticker
	tupleCounter         uint64
	// stage -> tupleID set for tuples we have sent and are awaiting acks/results
	stageTuplePending map[int]map[uint64]struct{}
	// Autoscale runtime
	stageTaskCounts   map[int]int     // dynamic tasks per stage
	stageInCounts     map[int]*uint64 // per-stage input counters (atomic)
	prevStageInCounts map[int]uint64
	autoscaleTicker   *time.Ticker
	autoscaleStopCh   chan struct{}
	// Source read rate (stage 1 ingestion)
	sourceReadCount     uint64
	prevSourceReadCount uint64
	// Worker ACK counters (per second)
	workerAckCounts     map[uint32]uint64
	prevWorkerAckCounts map[uint32]uint64
	// Tracking workers already assigned to any stage
	assignedWorkers map[uint32]bool

	recoveryFile   *os.File
	recoveryPath   string
	recoveryMu     sync.Mutex
	seenTuples     map[int]map[uint64]struct{}
	pending        map[int]map[uint64]pendingMeta // stage -> tupleID -> meta
	stageTimers    map[int]map[uint64]*time.Timer // stage -> tupleID -> timer
	workerMiss     map[uint32]int                 // consecutive misses per worker
	failedWorker   map[uint32]bool                // marked failed
	replayQueue    map[int][]uint64               // stage -> timed-out tupleIDs
	stageQueued    map[int][]queuedSend           // staged new tuples while paused
	stagePaused    map[int]bool                   // pause sending until recovery
	pendingTO      map[int][]uint64               // timed-out tupleIDs per stage
	stageReplacing map[int]bool                   // replacement in progress per stage
}

var (
	schedulerInstance *Scheduler
	schedulerOnce     sync.Once
)

func GetScheduler() *Scheduler {
	schedulerOnce.Do(func() {
		schedulerInstance = &Scheduler{
			StageTasks:    make(map[int][]*TaskLocation),
			TaskLocations: make(map[string]*TaskLocation),
			stageResults:  make(map[int][]*messages.Message),
			stageEnds:     make(map[int]int),
		}
	})
	return schedulerInstance
}

// ------------------------------------------------------------
// Configuration
// ------------------------------------------------------------

func (s *Scheduler) SetJobConfig(jobConfig *JobConfig) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.jobConfig = jobConfig
	s.jobID = jobConfig.JobID
	s.StageTasks = make(map[int][]*TaskLocation)
	s.TaskLocations = make(map[string]*TaskLocation)
	s.stageResults = make(map[int][]*messages.Message)
	s.stageEnds = make(map[int]int)
	s.taskOutputCounts = make(map[string]int64)
	s.prevTaskOutputCounts = make(map[string]int64)
	s.tupleCounter = 0
	s.stageTuplePending = make(map[int]map[uint64]struct{})
	s.stageTaskCounts = make(map[int]int)
	s.stageInCounts = make(map[int]*uint64)
	s.prevStageInCounts = make(map[int]uint64)
	s.sourceReadCount = 0
	s.prevSourceReadCount = 0
	s.workerAckCounts = make(map[uint32]uint64)
	s.prevWorkerAckCounts = make(map[uint32]uint64)
	s.assignedWorkers = make(map[uint32]bool)
	s.seenTuples = make(map[int]map[uint64]struct{})
	s.pending = make(map[int]map[uint64]pendingMeta)
	s.stageTimers = make(map[int]map[uint64]*time.Timer)
	s.workerMiss = make(map[uint32]int)
	s.failedWorker = make(map[uint32]bool)
	s.replayQueue = make(map[int][]uint64)
	s.stageQueued = make(map[int][]queuedSend)
	s.stagePaused = make(map[int]bool)
	s.pendingTO = make(map[int][]uint64)
	s.stageReplacing = make(map[int]bool)
	// Leader recovery log for this job
	if s.recoveryFile != nil {
		_ = s.recoveryFile.Close()
		s.recoveryFile = nil
	}
	s.recoveryPath = buildLeaderRecoveryPath(jobConfig.JobID)
	if err := os.MkdirAll(filepath.Dir(s.recoveryPath), 0o755); err == nil {
		f, errOpen := os.OpenFile(s.recoveryPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
		if errOpen == nil {
			s.recoveryFile = f
		} else {
			log.Printf("[RainStorm-Scheduler] WARNING: cannot open recovery log %s: %v", s.recoveryPath, errOpen)
		}
	} else {
		log.Printf("[RainStorm-Scheduler] WARNING: cannot create recovery dir for %s: %v", s.recoveryPath, err)
	}
	for stage := 1; stage <= jobConfig.NStages; stage++ {
		s.stageTaskCounts[stage] = jobConfig.NTasksPerStage
		var zero uint64
		s.stageInCounts[stage] = &zero
	}

	log.Printf("[RainStorm-Scheduler] JobConfig set: NStages=%d, NTasksPerStage=%d, Operators=%d",
		jobConfig.NStages, jobConfig.NTasksPerStage, len(jobConfig.Operators))
}

// ------------------------------------------------------------
// Registration from ACKs
// ------------------------------------------------------------

// RegisterTask is called by the leader when a worker ACKs a task assignment.
func (s *Scheduler) RegisterTask(taskID string, stage int, workerID uint32, workerIP string, workerPort int, logFile string, recoveryLog string, pid int) {
	s.mu.Lock()
	defer s.mu.Unlock()

	taskIdx := extractTaskIndexFromTaskID(taskID)

	loc := &TaskLocation{
		TaskID:      taskID,
		Stage:       stage,
		TaskIndex:   taskIdx,
		WorkerID:    workerID,
		WorkerIP:    workerIP,
		WorkerPort:  workerPort,
		LogFile:     logFile,
		RecoveryLog: recoveryLog,
		PID:         pid,
	}

	// replace if exists
	replaced := false
	for i, t := range s.StageTasks[stage] {
		if t != nil && t.TaskID == taskID {
			s.StageTasks[stage][i] = loc
			replaced = true
			break
		}
	}
	if !replaced {
		s.StageTasks[stage] = append(s.StageTasks[stage], loc)
		s.stageTaskCounts[stage] = len(s.StageTasks[stage])
	}
	s.TaskLocations[taskID] = loc
	if s.assignedWorkers != nil {
		s.assignedWorkers[workerID] = true
	}
	if s.taskOutputCounts == nil {
		s.taskOutputCounts = make(map[string]int64)
	}
	if _, exists := s.taskOutputCounts[taskID]; !exists {
		s.taskOutputCounts[taskID] = 0
	}

	log.Printf("[RainStorm-Scheduler] Task registered: TaskID=%s, Stage=%d, Index=%d, WorkerID=%d (%s:%d)",
		taskID, stage, taskIdx, workerID, workerIP, workerPort)

	if s.assignedWorkers == nil {
		s.assignedWorkers = make(map[uint32]bool)
	}
	s.assignedWorkers[workerID] = true
	// If this worker was previously marked failed (e.g., replacement or restart),
	// clear the failure flag so it is counted as healthy going forward.
	if s.failedWorker == nil {
		s.failedWorker = make(map[uint32]bool)
	}
	delete(s.failedWorker, workerID)
}

// ListTasks returns a snapshot of running tasks for CLI display.
func (s *Scheduler) ListTasks() []TaskInfo {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var out []TaskInfo
	for _, loc := range s.TaskLocations {
		if loc == nil {
			continue
		}
		out = append(out, TaskInfo{
			TaskID:      loc.TaskID,
			Stage:       loc.Stage,
			WorkerID:    loc.WorkerID,
			WorkerIP:    loc.WorkerIP,
			WorkerPort:  loc.WorkerPort,
			PID:         loc.PID,
			LogFile:     loc.LogFile,
			RecoveryLog: loc.RecoveryLog,
		})
	}
	return out
}

// KillTask sends a kill request to the worker running taskID.
func (s *Scheduler) KillTask(taskID string) error {
	s.mu.RLock()
	loc := s.TaskLocations[taskID]
	s.mu.RUnlock()
	if loc == nil {
		return fmt.Errorf("unknown task %s", taskID)
	}
	msg := &messages.Message{
		Type:         messages.MsgTaskKill,
		TargetTaskID: taskID,
	}
	return sendJSONOneShot(loc.WorkerIP, loc.WorkerPort, msg, 3*time.Second)
}

// Helper to parse "Stage{stage}_Task{index}"
func extractTaskIndexFromTaskID(taskID string) int {
	var stage, idx int
	if _, err := fmt.Sscanf(taskID, "Stage%d_Task%d", &stage, &idx); err != nil {
		return -1
	}
	return idx
}

// ------------------------------------------------------------
// Routing to next stage
// ------------------------------------------------------------

// GetNextStageTasks returns the task locations in the *next* stage for a given key.
// If this is the final stage, it returns an empty slice.
func (s *Scheduler) GetNextStageTasks(curStage int, key string) ([]*TaskLocation, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	if s.jobConfig == nil {
		return nil, fmt.Errorf("jobConfig not set in scheduler")
	}

	if curStage >= s.jobConfig.NStages {
		// No next stage
		return []*TaskLocation{}, nil
	}

	nextStage := curStage + 1
	tasks, ok := s.StageTasks[nextStage]
	if !ok || len(tasks) == 0 {
		return nil, fmt.Errorf("no tasks registered for next stage %d", nextStage)
	}

	// If only one task in next stage, broadcast to it
	if len(tasks) == 1 {
		return []*TaskLocation{tasks[0]}, nil
	}

	// Otherwise partition by hash of key
	h := hashString(key)
	idx := int(h % uint32(len(tasks)))
	return []*TaskLocation{tasks[idx]}, nil
}

// GetTaskInfo returns worker location and stage for a given taskID.
func (s *Scheduler) GetTaskInfo(taskID string) (workerID uint32, workerIP string, workerPort int, stage int, ok bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	loc, exists := s.TaskLocations[taskID]
	if !exists {
		return 0, "", 0, 0, false
	}

	return loc.WorkerID, loc.WorkerIP, loc.WorkerPort, loc.Stage, true
}

// GetTaskByHash returns a task in the specified stage chosen by hashing the key.
func (s *Scheduler) GetTaskByHash(stage int, key string) (*TaskLocation, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	tasks, ok := s.StageTasks[stage]
	if !ok || len(tasks) == 0 {
		return nil, false
	}

	if len(tasks) == 1 {
		return tasks[0], true
	}

	h := hashString(key)
	idx := int(h % uint32(len(tasks)))
	return tasks[idx], true
}

func (s *Scheduler) getStageTaskCount(stage int) int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if c, ok := s.stageTaskCounts[stage]; ok && c > 0 {
		return c
	}
	return len(s.StageTasks[stage])
}

// pickWorkerForStage picks a worker not currently assigned to any task; returns nil if none available.
func (s *Scheduler) pickWorkerForStage(workers []*leader_worker.WorkerState, stage int) *leader_worker.WorkerState {
	s.mu.RLock()
	usedGlobal := make(map[uint32]bool)
	for wid := range s.assignedWorkers {
		usedGlobal[wid] = true
	}
	s.mu.RUnlock()

	for _, w := range workers {
		if !usedGlobal[w.ID] {
			return w
		}
	}
	return nil
}

// ------------------------------------------------------------
// Simple string hash (FNV-1a style)
// ------------------------------------------------------------

func hashString(s string) uint32 {
	const (
		offset32 = 2166136261
		prime32  = 16777619
	)
	var h uint32 = offset32
	for i := 0; i < len(s); i++ {
		h ^= uint32(s[i])
		h *= prime32
	}
	return h
}

// ------------------------------------------------------------
// Job start and task assignment (leader-side)
// ------------------------------------------------------------

// StartJob is called by the leader to assign tasks for all stages to available workers.
// It does NOT implement exactly-once or autoscaling.
func (s *Scheduler) StartJob(jobConfig *JobConfig) error {
	if jobConfig == nil {
		return fmt.Errorf("StartJob: jobConfig is nil")
	}

	if jobConfig.JobID == "" {
		jobConfig.JobID = generateJobID()
	}

	manager := leader_worker.GetManager()
	if manager == nil {
		return fmt.Errorf("StartJob: leader_worker manager is nil")
	}
	if !manager.IsLeader() {
		return fmt.Errorf("StartJob: current node is not leader")
	}

	workers := manager.GetAvailableWorkers()
	if len(workers) == 0 {
		return fmt.Errorf("StartJob: no available workers to assign tasks")
	}

	required := jobConfig.NStages * jobConfig.NTasksPerStage
	if len(workers) < required {
		err := fmt.Errorf("StartJob: insufficient workers: have %d, need %d (stages=%d tasks/stage=%d)", len(workers), required, jobConfig.NStages, jobConfig.NTasksPerStage)
		s.logRun("[RainStorm-Scheduler] ERROR: %v", err)
		s.stopRunLogging("insufficient_workers")
		return err
	}

	// Reset state for a new run and initialize per-run logging/metrics.
	s.stopRunLogging("restart")
	s.SetJobConfig(jobConfig)
	if err := s.beginRunLogging(jobConfig); err != nil {
		log.Printf("[RainStorm-Scheduler] WARNING: failed to initialize leader run logger: %v", err)
	}

	s.logRun("[RUN-START] job_id=%s NStages=%d NTasksPerStage=%d Workers=%d ExactlyOnce=%v Autoscale=%v log_file=%s",
		jobConfig.JobID, jobConfig.NStages, jobConfig.NTasksPerStage, len(workers), jobConfig.ExactlyOnce, jobConfig.AutoscaleEnabled, runLogPath(s.runLogger))
	s.logRun("[RainStorm-Scheduler] Starting job: NStages=%d, NTasksPerStage=%d, Workers=%d",
		jobConfig.NStages, jobConfig.NTasksPerStage, len(workers))
	if jobConfig.AutoscaleEnabled {
		s.logAutoscaleEvent("init", float64(jobConfig.InputRate), "autoscale-initial")
	}

	for stage := 1; stage <= jobConfig.NStages; stage++ {
		assigned := 0
		for taskIdx := 0; taskIdx < jobConfig.NTasksPerStage; taskIdx++ {
			w := s.pickWorkerForStage(workers, stage)
			if w == nil {
				return fmt.Errorf("StartJob: no free workers for Stage %d (assigned %d/%d)", stage, assigned, jobConfig.NTasksPerStage)
			}

			taskID := fmt.Sprintf("Stage%d_Task%d", stage, taskIdx)

			s.logRun("[RainStorm-Scheduler] Assigning Task %s (Stage=%d, Index=%d) to worker %d (%s:%d)",
				taskID, stage, taskIdx, w.ID, w.IP, w.Port)

			if err := s.sendTaskAssignment(w, stage, taskIdx); err != nil {
				s.logRun("[RainStorm-Scheduler] ERROR: Failed to assign Task %s to worker %d (%s:%d): %v",
					taskID, w.ID, w.IP, w.Port, err)
				s.stopRunLogging("failed_assignment")
				return err
			}
			assigned++
		}
	}

	s.logRun("[RainStorm-Scheduler] Job started: all task assignments sent to workers")

	// Kick off pipeline starting with stage 1
	go s.runPipeline()
	return nil
}

// sendTaskAssignment sends a single task assignment to the given worker and waits for ACK.
func (s *Scheduler) sendTaskAssignment(worker *leader_worker.WorkerState, stage int, taskIdx int) error {
	if s.jobConfig == nil {
		return fmt.Errorf("sendTaskAssignment: jobConfig not set")
	}

	if stage < 1 || stage > len(s.jobConfig.Operators) {
		return fmt.Errorf("sendTaskAssignment: invalid stage %d", stage)
	}

	opCfg := s.jobConfig.Operators[stage-1]
	taskID := fmt.Sprintf("Stage%d_Task%d", stage, taskIdx)

	addr := net.JoinHostPort(worker.IP, strconv.Itoa(worker.Port))
	log.Printf("[RainStorm-Scheduler] Connecting to worker %d at %s for Task %s",
		worker.ID, addr, taskID)
	fmt.Printf("[LEADER] task distributed stage=%d task=%s worker=%d vm=%s:%d\n", stage, taskID, worker.ID, worker.IP, worker.Port)

	conn, err := net.DialTimeout("tcp", addr, 3*time.Second)
	if err != nil {
		return fmt.Errorf("dial worker %d at %s: %w", worker.ID, addr, err)
	}
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(3 * time.Second))

	// Build task assignment message
	req := &messages.Message{
		Type:        messages.MsgTaskAssign,
		ID:          worker.ID,
		TaskID:      taskID,
		Stage:       stage,
		Operator:    opCfg.ExePath,
		Args:        opCfg.Args,
		JobID:       s.jobConfig.JobID,
		ExactlyOnce: s.jobConfig.ExactlyOnce,
		// Provide job layout so workers can route downstream and detect final stage
		NStages:        s.jobConfig.NStages,
		NTasksPerStage: s.jobConfig.NTasksPerStage,
		OutputFile:     s.jobConfig.rainstormDestFile,
	}

	enc := json.NewEncoder(conn)
	if err := enc.Encode(req); err != nil {
		return fmt.Errorf("encode task assignment for worker %d: %w", worker.ID, err)
	}
	log.Printf("[RainStorm-Scheduler] Sent task assignment %s to worker %d", taskID, worker.ID)
	s.logRun("[ASSIGN-SEND] task=%s stage=%d worker=%d addr=%s", taskID, stage, worker.ID, addr)

	// Read ACK
	reader := bufio.NewReader(conn)
	respLine, err := reader.ReadBytes('\n')
	if err != nil {
		return fmt.Errorf("read ACK from worker %d for task %s: %w", worker.ID, taskID, err)
	}

	var resp messages.Message
	if err := json.Unmarshal(respLine, &resp); err != nil {
		return fmt.Errorf("unmarshal ACK from worker %d for task %s: %w", worker.ID, taskID, err)
	}

	if resp.Type != messages.MsgTaskAssignAck {
		return fmt.Errorf("unexpected response type from worker %d for task %s: %v", worker.ID, taskID, resp.Type)
	}
	if !resp.Success {
		return fmt.Errorf("worker %d reported failure starting task %s: %s", worker.ID, taskID, resp.Error)
	}

	log.Printf("[RainStorm-Scheduler] Worker %d ACKed Task %s assignment", worker.ID, taskID)
	s.logRun("[ASSIGN-ACK] task=%s stage=%d worker=%d addr=%s", taskID, stage, worker.ID, addr)

	// Directly register the task location (we already have all info here).
	s.RegisterTask(taskID, stage, worker.ID, worker.IP, worker.Port, resp.TaskLogFile, resp.RecoveryLogFile, resp.PID)

	return nil
}

// send tuple to a specific taskID (leader -> worker) with a tupleID.
func (s *Scheduler) sendTupleToTask(taskID, key, value string, stage int, tupleID uint64) {
	s.mu.Lock()
	if s.stagePaused[stage] && tupleID == 0 {
		s.stageQueued[stage] = append(s.stageQueued[stage], queuedSend{key: key, value: value, stage: stage})
		s.mu.Unlock()
		return
	}
	loc := s.TaskLocations[taskID]
	s.mu.Unlock()
	if loc == nil {
		log.Printf("[RainStorm-Scheduler] sendTupleToTask: unknown task %s", taskID)
		return
	}
	if s.failedWorker[loc.WorkerID] {
		// pick an alternative healthy task for this stage
		if alt := s.pickHealthyTask(stage, tupleID, loc.WorkerID); alt != "" && alt != taskID {
			taskID = alt
			s.mu.RLock()
			loc = s.TaskLocations[taskID]
			s.mu.RUnlock()
			s.logRun("[RESEND-ALT] stage=%d tuple_id=%d orig_worker=%d new_task=%s", stage, tupleID, loc.WorkerID, taskID)
		}
	}
	addr := net.JoinHostPort(loc.WorkerIP, strconv.Itoa(loc.WorkerPort))
	if tupleID == 0 {
		tupleID = atomic.AddUint64(&s.tupleCounter, 1)
	}
	s.incStageInCount(stage)
	s.recordSentTuple(stage, tupleID, taskID)
	opArgs := ""
	s.mu.RLock()
	if s.jobConfig != nil && stage >= 1 && stage <= len(s.jobConfig.Operators) {
		op := s.jobConfig.Operators[stage-1]
		opArgs = formatOpArgsScheduler(op.ExePath, op.Args)
	}
	s.mu.RUnlock()
	s.logRecovery(stage, tupleID, opArgs, value)
	// Track pending and timer
	s.mu.Lock()
	if s.pending[stage] == nil {
		s.pending[stage] = make(map[uint64]pendingMeta)
	}
	s.pending[stage][tupleID] = pendingMeta{workerID: loc.WorkerID, key: key, value: value, opArgs: opArgs}
	if s.stageTimers[stage] == nil {
		s.stageTimers[stage] = make(map[uint64]*time.Timer)
	}
	t := time.AfterFunc(3*time.Second, func() {
		s.handleTimeout(stage, tupleID)
	})
	s.stageTimers[stage][tupleID] = t
	s.mu.Unlock()
	msg := &messages.Message{
		Type:         messages.MsgIncomingTuple,
		SourceTaskID: "leader",
		DestTaskID:   taskID,
		Key:          key,
		Value:        value,
		JobID:        s.jobConfig.JobID,
		TupleID:      tupleID,
		Stage:        stage,
	}
	if err := sendJSONOneShot(loc.WorkerIP, loc.WorkerPort, msg, 5*time.Second); err != nil {
		log.Printf("[RainStorm-Scheduler] send tuple to %s failed: %v", addr, err)
	}
}

// recordSentTuple tracks a tupleID we sent for a stage so we can acknowledge it later.
func (s *Scheduler) recordSentTuple(stage int, tupleID uint64, taskID string) {
	if tupleID == 0 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stageTuplePending == nil {
		s.stageTuplePending = make(map[int]map[uint64]struct{})
	}
	if _, ok := s.stageTuplePending[stage]; !ok {
		s.stageTuplePending[stage] = make(map[uint64]struct{})
	}
	s.stageTuplePending[stage][tupleID] = struct{}{}
	s.logRun("[TUPLE-SEND] stage=%d tuple_id=%d dest_task=%s", stage, tupleID, taskID)
}

// incStageInCount increments per-stage input counters (used for autoscaling rates).
func (s *Scheduler) incStageInCount(stage int) {
	s.mu.RLock()
	ptr, ok := s.stageInCounts[stage]
	s.mu.RUnlock()
	if !ok {
		s.mu.Lock()
		var zero uint64
		ptr = &zero
		s.stageInCounts[stage] = ptr
		s.mu.Unlock()
	}
	atomic.AddUint64(ptr, 1)
}

func (s *Scheduler) incSourceRead() {
	atomic.AddUint64(&s.sourceReadCount, 1)
}

// ackTuple removes a tuple from pending when we receive a result/ack.
func (s *Scheduler) ackTuple(stage int, tupleID uint64, sourceTask string) {
	if tupleID == 0 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	stageMap, ok := s.stageTuplePending[stage]
	if !ok {
		s.logRun("[TUPLE-ACK-MISS] stage=%d tuple_id=%d source=%s (no stage map)", stage, tupleID, sourceTask)
		return
	}
	if _, exists := stageMap[tupleID]; exists {
		delete(stageMap, tupleID)
		s.logRun("[TUPLE-ACK] stage=%d tuple_id=%d source=%s", stage, tupleID, sourceTask)
	} else {
		s.logRun("[TUPLE-ACK-MISS] stage=%d tuple_id=%d source=%s (not pending)", stage, tupleID, sourceTask)
	}
}

// send end-of-stream marker
func (s *Scheduler) sendEndToTask(taskID string, stage int) {
	s.mu.RLock()
	loc := s.TaskLocations[taskID]
	s.mu.RUnlock()
	if loc == nil {
		log.Printf("[RainStorm-Scheduler] sendEndToTask: unknown task %s", taskID)
		return
	}
	addr := net.JoinHostPort(loc.WorkerIP, strconv.Itoa(loc.WorkerPort))
	msg := &messages.Message{
		Type:         messages.MsgIncomingTuple,
		SourceTaskID: "leader",
		DestTaskID:   taskID,
		IsEnd:        true,
		JobID:        s.jobConfig.JobID,
		Stage:        stage,
	}
	if err := sendJSONOneShot(loc.WorkerIP, loc.WorkerPort, msg, 5*time.Second); err != nil {
		log.Printf("[RainStorm-Scheduler] send end marker to %s failed: %v", addr, err)
	}
}

// startSourceIngestion reads files from the configured HyDFS source directory and
// emits each line as a tuple into Stage 1 tasks, partitioned by filename.
func (s *Scheduler) runPipeline() {
	jobConfig := s.jobConfig
	if jobConfig == nil {
		return
	}
	// Wait for Stage 1 tasks to be registered (ACKs) before sending tuples.
	waitOK := s.waitForStageTasks(1, jobConfig.NTasksPerStage, 5*time.Second)
	if !waitOK {
		s.logRun("[RainStorm-Scheduler] Stage 1 tasks not registered within timeout; abort pipeline")
		s.stopRunLogging("pipeline_timeout")
		return
	}

	// Stage 1 ingestion: read file and send tuples to stage 1 tasks
	srcFile := resolveHydfsPath(jobConfig.rainstormSrcDir)
	if srcFile == "" {
		s.logRun("[RainStorm-Scheduler] Pipeline: empty src file path")
		s.stopRunLogging("empty_source")
		return
	}
	s.logRun("[RainStorm-Scheduler] Pipeline: reading %q", srcFile)
	f, err := os.Open(srcFile)
	if err != nil {
		s.logRun("[RainStorm-Scheduler] Pipeline: failed to open %q: %v", srcFile, err)
		// Gracefully terminate the pipeline by signalling end-of-stream to all Stage 1 tasks
		// so workers can ACK and shut down cleanly even when the source is missing.
		taskCount := s.getStageTaskCount(1)
		if taskCount < 1 {
			taskCount = jobConfig.NTasksPerStage
		}
		for i := 0; i < taskCount; i++ {
			taskID := fmt.Sprintf("Stage1_Task%d", i)
			s.sendEndToTask(taskID, 1)
		}
		s.stopRunLogging("open_failed")
		return
	}
	defer f.Close()

	sc := bufio.NewScanner(f)
	// skip header line
	if sc.Scan() {
		_ = sc.Text()
	}
	lineNo := 0
	for sc.Scan() {
		lineNo++
		val := sc.Text()
		s.incSourceRead()
		taskCount := s.getStageTaskCount(1)
		if taskCount < 1 {
			taskCount = jobConfig.NTasksPerStage
		}
		destIdx := (lineNo - 1) % taskCount
		taskID := fmt.Sprintf("Stage1_Task%d", destIdx)
		s.sendTupleToTask(taskID, val, val, 1, 0)
		// Throttle to INPUT_RATE always (defines source read rate)
		if jobConfig.InputRate > 0 {
			sleepPerTuple := time.Second / time.Duration(jobConfig.InputRate)
			time.Sleep(sleepPerTuple)
		}
	}
	// send end-of-stream to each stage1 task
	taskCount := s.getStageTaskCount(1)
	if taskCount < 1 {
		taskCount = jobConfig.NTasksPerStage
	}
	for i := 0; i < taskCount; i++ {
		taskID := fmt.Sprintf("Stage1_Task%d", i)
		s.sendEndToTask(taskID, 1)
	}
	if err := sc.Err(); err != nil {
		s.logRun("[RainStorm-Scheduler] Pipeline: scanner error: %v", err)
	}
}

// waitForStageTasks waits until we have at least expected tasks registered for a stage, or until timeout.
func (s *Scheduler) waitForStageTasks(stage int, expected int, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		s.mu.RLock()
		tasks := s.StageTasks[stage]
		s.mu.RUnlock()
		if len(tasks) >= expected && expected > 0 {
			return true
		}
		time.Sleep(50 * time.Millisecond)
	}
	return false
}

// ----------------------------------------------------------------------
// Per-run logging & metrics
// ----------------------------------------------------------------------

func runLogPath(logger *RainstormFileLogger) string {
	if logger == nil {
		return ""
	}
	return logger.Filepath
}

func (s *Scheduler) logRun(format string, args ...interface{}) {
	if s.runLogger != nil && s.runLogger.Logger != nil {
		s.runLogger.Logger.Printf(format, args...)
		return
	}
	log.Printf(format, args...)
}

func (s *Scheduler) beginRunLogging(jobConfig *JobConfig) error {
	logger, err := NewLeaderRunLogger(jobConfig.JobID)
	if err == nil {
		s.runLogger = logger
	}
	s.metricsStopCh = make(chan struct{})
	s.metricsTicker = time.NewTicker(time.Second)
	s.taskOutputCounts = make(map[string]int64)
	s.prevTaskOutputCounts = make(map[string]int64)

	go s.emitTaskRates()
	if jobConfig.AutoscaleEnabled {
		s.autoscaleStopCh = make(chan struct{})
		s.autoscaleTicker = time.NewTicker(time.Second)
		go s.autoscaleLoop(jobConfig)
	}

	s.logRun("[Leader-Run-Log] job=%s log_file=%s stages=%d tasks_per_stage=%d autoscale=%v exactly_once=%v",
		jobConfig.JobID, runLogPath(logger), jobConfig.NStages, jobConfig.NTasksPerStage, jobConfig.AutoscaleEnabled, jobConfig.ExactlyOnce)
	return err
}

func (s *Scheduler) stopRunLogging(reason string) {
	if s.metricsStopCh != nil {
		close(s.metricsStopCh)
		s.metricsStopCh = nil
	}
	if s.metricsTicker != nil {
		s.metricsTicker.Stop()
		s.metricsTicker = nil
	}
	if s.autoscaleStopCh != nil {
		close(s.autoscaleStopCh)
		s.autoscaleStopCh = nil
	}
	if s.autoscaleTicker != nil {
		s.autoscaleTicker.Stop()
		s.autoscaleTicker = nil
	}

	if s.runLogger != nil {
		s.runLogger.Logger.Printf("[Leader-Run-Log] stopping run logger for job=%s reason=%s", s.jobID, reason)
		s.runLogger.Close()
		s.runLogger = nil
	}
}

func (s *Scheduler) emitTaskRates() {
	for {
		select {
		case <-s.metricsStopCh:
			return
		case <-s.metricsTicker.C:
			s.mu.Lock()
			for taskID, current := range s.taskOutputCounts {
				prev := s.prevTaskOutputCounts[taskID]
				rate := current - prev
				s.prevTaskOutputCounts[taskID] = current
				loc := s.TaskLocations[taskID]
				workerInfo := ""
				if loc != nil {
					workerInfo = fmt.Sprintf(" worker=%d(%s:%d)", loc.WorkerID, loc.WorkerIP, loc.WorkerPort)
				}
				s.logRun("[TASK-RATE] job=%s task=%s%s rate_tuples_per_sec=%d total=%d",
					s.jobID, taskID, workerInfo, rate, current)
			}
			for workerID, current := range s.workerAckCounts {
				prev := s.prevWorkerAckCounts[workerID]
				rate := current - prev
				s.prevWorkerAckCounts[workerID] = current
				s.logRun("[WORKER-ACK-RATE] job=%s worker=%d rate_acks_per_sec=%d total=%d",
					s.jobID, workerID, rate, current)
			}
			s.mu.Unlock()
		}
	}
}

// autoscaleLoop adjusts task counts per stage based on input rates.
func (s *Scheduler) autoscaleLoop(jobConfig *JobConfig) {
	for {
		select {
		case <-s.autoscaleStopCh:
			return
		case <-s.autoscaleTicker.C:
			s.runAutoscaleTick(jobConfig)
		}
	}
}

func (s *Scheduler) runAutoscaleTick(jobConfig *JobConfig) {
	for stage := 1; stage <= jobConfig.NStages; stage++ {
		ptr := s.stageInCounts[stage]
		if ptr == nil {
			var zero uint64
			ptr = &zero
			s.stageInCounts[stage] = ptr
		}
		cur := atomic.LoadUint64(ptr)
		prev := s.prevStageInCounts[stage]
		delta := cur - prev
		s.prevStageInCounts[stage] = cur

		taskCount := s.getStageTaskCount(stage)
		if taskCount < 1 {
			taskCount = 1
		}
		avgPerTask := int(delta) / taskCount

		if stage == 1 {
			s.logRun("[SOURCE-RATE] stage=%d read_tuples_per_sec=%d input_rate_target=%d tasks=%d avg_per_task=%d LW=%d HW=%d",
				stage, delta, s.jobConfig.InputRate, taskCount, avgPerTask, s.jobConfig.LowWatermark, s.jobConfig.HighWatermark)
		} else {
			s.logRun("[STAGE-RATE] stage=%d rate_tuples_per_sec=%d tasks=%d avg_per_task=%d LW=%d HW=%d",
				stage, delta, taskCount, avgPerTask, s.jobConfig.LowWatermark, s.jobConfig.HighWatermark)
		}

		if !jobConfig.AutoscaleEnabled {
			continue
		}

		if avgPerTask > jobConfig.HighWatermark {
			s.scaleUpStage(stage)
		} else if avgPerTask < jobConfig.LowWatermark && taskCount > 1 {
			s.scaleDownStage(stage)
		}
	}
}

func (s *Scheduler) scaleUpStage(stage int) {
	manager := leader_worker.GetManager()
	if manager == nil || !manager.IsLeader() {
		return
	}
	workers := manager.GetAvailableWorkers()
	if len(workers) == 0 {
		return
	}
	worker := s.pickWorkerForStage(workers, stage)
	if worker == nil {
		s.logRun("[AUTOSCALE-UP] stage=%d skipped: no unused workers available", stage)
		return
	}
	s.mu.Lock()
	newIdx := len(s.StageTasks[stage])
	s.mu.Unlock()

	taskID := fmt.Sprintf("Stage%d_Task%d", stage, newIdx)
	s.logRun("[AUTOSCALE-UP] stage=%d new_task=%s worker=%d(%s:%d)", stage, taskID, worker.ID, worker.IP, worker.Port)
	if err := s.sendTaskAssignment(worker, stage, newIdx); err != nil {
		s.logRun("[AUTOSCALE-UP] failed to assign %s: %v", taskID, err)
		return
	}

	s.mu.Lock()
	s.stageTaskCounts[stage] = len(s.StageTasks[stage])
	s.mu.Unlock()
	fmt.Printf("[LEADER] tasks changed: stage=%d add worker=%d(%s:%d) tasks=%d\n",
		stage, worker.ID, worker.IP, worker.Port, s.getStageTaskCount(stage))

}

func (s *Scheduler) scaleDownStage(stage int) {
	s.mu.Lock()
	tasks := s.StageTasks[stage]
	if len(tasks) <= 1 {
		s.mu.Unlock()
		return
	}
	removed := tasks[len(tasks)-1]
	s.StageTasks[stage] = tasks[:len(tasks)-1]
	delete(s.TaskLocations, removed.TaskID)
	s.stageTaskCounts[stage] = len(s.StageTasks[stage])
	s.mu.Unlock()

	s.logRun("[AUTOSCALE-DOWN] stage=%d removed_task=%s new_task_count=%d", stage, removed.TaskID, s.getStageTaskCount(stage))
	fmt.Printf("[LEADER] tasks changed: stage=%d remove worker=%d(%s:%d) tasks=%d\n",
		stage, removed.WorkerID, removed.WorkerIP, removed.WorkerPort, s.getStageTaskCount(stage))
	// We do not send a stop signal; the task simply stops receiving tuples.
}

func (s *Scheduler) recordTaskOutput(taskID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.taskOutputCounts == nil {
		s.taskOutputCounts = make(map[string]int64)
	}
	s.taskOutputCounts[taskID]++
}

// recordWorkerAck increments per-worker ack counts for logging.
func (s *Scheduler) recordWorkerAck(msg *messages.Message) {
	s.mu.RLock()
	loc := s.TaskLocations[msg.SourceTaskID]
	s.mu.RUnlock()
	if loc == nil {
		return
	}
	s.mu.Lock()
	if s.workerAckCounts == nil {
		s.workerAckCounts = make(map[uint32]uint64)
	}
	s.workerAckCounts[loc.WorkerID]++
	s.mu.Unlock()
}

func (s *Scheduler) logTaskStart(taskID string, stage int, op string, worker *leader_worker.WorkerState, taskLogFile string, recoveryLog string, pid int, restart bool) {
	status := "start"
	if restart {
		status = "restart"
	}
	workerInfo := ""
	if worker != nil {
		workerInfo = fmt.Sprintf(" worker=%d(%s:%d)", worker.ID, worker.IP, worker.Port)
	}
	s.logRun("[TASK-%s] job=%s task=%s stage=%d%s pid=%d op=%s log=%s recovery=%s",
		strings.ToUpper(status), s.jobID, taskID, stage, workerInfo, pid, op, taskLogFile, recoveryLog)
}

func (s *Scheduler) logTaskEnd(taskID string, stage int, reason string) {
	s.mu.RLock()
	loc := s.TaskLocations[taskID]
	s.mu.RUnlock()
	workerInfo := ""
	if loc != nil {
		workerInfo = fmt.Sprintf(" worker=%d(%s:%d)", loc.WorkerID, loc.WorkerIP, loc.WorkerPort)
	}
	s.logRun("[TASK-END] job=%s task=%s stage=%d%s reason=%s", s.jobID, taskID, stage, workerInfo, reason)
}

func (s *Scheduler) logRecovery(stage int, tupleID uint64, opArgs, payload string) {
	if s.recoveryFile == nil {
		return
	}
	line := fmt.Sprintf("%d\t%d\t%s\t%s\n", stage, tupleID, opArgs, payload)
	s.recoveryMu.Lock()
	defer s.recoveryMu.Unlock()
	_, _ = s.recoveryFile.WriteString(line)
}

func (s *Scheduler) enqueueReplay(stage int, tupleID uint64, key, value string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.logRun("[REPLAY-ENQUEUE] stage=%d tuple_id=%d key=%q value=%q", stage, tupleID, key, value)
	s.replayQueue[stage] = append(s.replayQueue[stage], tupleID)
	// ensure pending has meta stub
	if s.pending[stage] == nil {
		s.pending[stage] = make(map[uint64]pendingMeta)
	}
	if _, ok := s.pending[stage][tupleID]; !ok {
		opArgs := ""
		if s.jobConfig != nil && stage >= 1 && stage <= len(s.jobConfig.Operators) {
			op := s.jobConfig.Operators[stage-1]
			opArgs = formatOpArgsScheduler(op.ExePath, op.Args)
		}
		s.pending[stage][tupleID] = pendingMeta{key: key, value: value, opArgs: opArgs}
	}
}

func (s *Scheduler) handleTimeout(stage int, tupleID uint64) {
	s.mu.Lock()
	metaStage := s.pending[stage]
	if metaStage == nil {
		s.mu.Unlock()
		return
	}
	meta, ok := metaStage[tupleID]
	if !ok {
		s.mu.Unlock()
		return
	}
	s.logRun("[TIMEOUT] stage=%d tuple_id=%d worker=%d key=%q value=%q", stage, tupleID, meta.workerID, meta.key, meta.value)
	// mark worker failed immediately to avoid halts
	s.failedWorker[meta.workerID] = true
	s.logRun("[WORKER-FAIL] worker=%d marked failed due to timeout tuple_id=%d stage=%d", meta.workerID, tupleID, stage)
	// cancel old timer and pending meta; we will resend with fresh timer/meta
	if timerMap, ok2 := s.stageTimers[stage]; ok2 {
		if t, ok3 := timerMap[tupleID]; ok3 {
			t.Stop()
			delete(timerMap, tupleID)
		}
	}
	delete(s.pending[stage], tupleID)
	// pause stage, track timed-out tuple
	s.stagePaused[stage] = true
	s.pendingTO[stage] = append(s.pendingTO[stage], tupleID)
	s.mu.Unlock()

	// Get the number of active workers for this stage
	active := s.countHealthyTasks(stage)
	target := s.jobConfig.NTasksPerStage
	s.logRun("[TIMEOUT] stage=%d active=%d target=%d", stage, active, target)

	if active < target {
		go s.replaceFailedWorker(stage, meta.workerID)
	} else {
		go s.replayTimeouts(stage, []uint64{tupleID})
	}
}

func (s *Scheduler) countHealthyTasks(stage int) int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	tasks := s.StageTasks[stage]
	count := 0
	for _, t := range tasks {
		if t != nil && !s.failedWorker[t.WorkerID] {
			count++
		}
	}
	return count
}

func (s *Scheduler) replaceFailedWorker(stage int, failedID uint32) {
	manager := leader_worker.GetManager()
	if manager == nil {
		return
	}
	s.mu.Lock()
	if s.stageReplacing[stage] {
		s.mu.Unlock()
		return
	}
	s.stageReplacing[stage] = true
	s.mu.Unlock()

	workers := manager.GetAvailableWorkers()
	var replacement *leader_worker.WorkerState
	for _, w := range workers {
		if w.ID == failedID || s.failedWorker[w.ID] {
			continue
		}
		if !s.assignedWorkers[w.ID] {
			replacement = w
			break
		}
	}
	if replacement == nil {
		for _, w := range workers {
			if w.ID == failedID || s.failedWorker[w.ID] {
				continue
			}
			replacement = w
			break
		}
	}
	if replacement == nil {
		s.logRun("[REPLACE] stage=%d worker=%d no replacement available", stage, failedID)
		s.mu.Lock()
		s.stageReplacing[stage] = false
		s.mu.Unlock()
		return
	}
	s.logRun("[REPLACE] stage=%d failed_worker=%d replacement=%d(%s:%d)", stage, failedID, replacement.ID, replacement.IP, replacement.Port)

	// send assignment for this stage/task index 0 (single task policy)
	go func() {
		defer func() {
			s.mu.Lock()
			s.stageReplacing[stage] = false
			s.mu.Unlock()
		}()
		if err := s.sendTaskAssignment(replacement, stage, 0); err != nil {
			s.logRun("[REPLACE] stage=%d replacement send failed: %v", stage, err)
			return
		}
		s.mu.Lock()
		s.stagePaused[stage] = true
		pendingIDs := append([]uint64{}, s.pendingTO[stage]...)
		s.pendingTO[stage] = nil
		s.mu.Unlock()
		s.replayTimeouts(stage, pendingIDs)
	}()
}

func (s *Scheduler) replayTimeouts(stage int, tids []uint64) {
	if len(tids) == 0 {
		s.mu.Lock()
		s.stagePaused[stage] = false
		queued := s.stageQueued[stage]
		s.stageQueued[stage] = nil
		s.mu.Unlock()
		// drain queued new tuples
		for _, qs := range queued {
			s.sendTupleToTask(fmt.Sprintf("Stage%d_Task0", stage), qs.key, qs.value, stage, 0)
		}
		return
	}
	for _, tid := range tids {
		opArgs, payload, ok := s.lookupRecoveryPayload(stage, tid)
		if !ok {
			s.logRun("[REPLAY] stage=%d tuple_id=%d payload not found in recovery log", stage, tid)
			continue
		}
		taskID := s.pickHealthyTask(stage, tid, 0)
		if taskID == "" {
			s.logRun("[REPLAY] stage=%d tuple_id=%d no healthy task; skipping", stage, tid)
			continue
		}
		s.mu.Lock()
		if s.pending[stage] == nil {
			s.pending[stage] = make(map[uint64]pendingMeta)
		}
		newWid := s.TaskLocations[taskID].WorkerID
		s.pending[stage][tid] = pendingMeta{workerID: newWid, key: payload, value: payload, opArgs: opArgs}
		if s.stageTimers[stage] == nil {
			s.stageTimers[stage] = make(map[uint64]*time.Timer)
		}
		t := time.AfterFunc(3*time.Second, func() { s.handleTimeout(stage, tid) })
		s.stageTimers[stage][tid] = t
		s.mu.Unlock()
		s.sendTupleToTask(taskID, payload, payload, stage, tid)
	}
	s.mu.Lock()
	s.stagePaused[stage] = false
	queued := s.stageQueued[stage]
	s.stageQueued[stage] = nil
	s.mu.Unlock()
	for _, qs := range queued {
		taskID := s.pickHealthyTask(qs.stage, atomic.AddUint64(&s.tupleCounter, 1), 0)
		if taskID == "" {
			continue
		}
		s.sendTupleToTask(taskID, qs.key, qs.value, qs.stage, 0)
	}
}

// logAutoscaleEvent can be used when autoscaling adds/removes tasks.
//
//nolint:unused // placeholder for future autoscaling hooks
func (s *Scheduler) logAutoscaleEvent(direction string, measuredRate float64, taskID string) {
	s.logRun("[AUTOSCALE] job=%s direction=%s task=%s measured_tuples_per_sec=%.2f", s.jobID, direction, taskID, measuredRate)
}

func formatOpArgsScheduler(op string, args []string) string {
	if len(args) == 0 {
		return op
	}
	return fmt.Sprintf("%s %s", op, strings.Join(args, " "))
}

func (s *Scheduler) lookupRecoveryPayload(stage int, tupleID uint64) (string, string, bool) {
	f, err := os.Open(s.recoveryPath)
	if err != nil {
		return "", "", false
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	prefix := fmt.Sprintf("%d\t%d\t", stage, tupleID)
	for sc.Scan() {
		line := sc.Text()
		if !strings.HasPrefix(line, prefix) {
			continue
		}
		parts := strings.SplitN(line, "\t", 4)
		if len(parts) < 4 {
			continue
		}
		opArgs := parts[2]
		payload := parts[3]
		return opArgs, payload, true
	}
	return "", "", false
}

// resolveHydfsPath maps "/hydfs/..." to local "hydfs/..." path.
func resolveHydfsPath(p string) string {
	if p == "" {
		return ""
	}
	if strings.HasPrefix(p, "/hydfs/") {
		return "hydfs" + p[len("/hydfs"):]
	}
	if p == "/hydfs" {
		return "hydfs"
	}
	return p
}

func sendJSONOneShot(ip string, port int, msg *messages.Message, timeout time.Duration) error {
	addr := net.JoinHostPort(ip, strconv.Itoa(port))
	conn, err := net.DialTimeout("tcp", addr, timeout)
	if err != nil {
		return err
	}
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(timeout))
	enc := json.NewEncoder(conn)
	return enc.Encode(msg)
}
func (s *Scheduler) RecoverTasksFromFailedWorker(failedWorkerID uint32) []string {
	// Snapshot job config
	s.mu.RLock()
	jobCfg := s.jobConfig
	s.mu.RUnlock()
	if jobCfg == nil {
		log.Printf("[RainStorm-Scheduler] RecoverTasksFromFailedWorker: jobConfig is nil; cannot recover tasks for failed worker %d", failedWorkerID)
		return nil
	}

	// Build list of tasks that were on the failed worker by scanning TaskLocations.
	s.mu.RLock()
	var lostTasks []*TaskLocation
	for _, loc := range s.TaskLocations {
		if loc != nil && loc.WorkerID == failedWorkerID {
			// Copy a shallow pointer; we'll use fields and update maps later.
			lostTasks = append(lostTasks, loc)
		}
	}
	s.mu.RUnlock()

	if len(lostTasks) == 0 {
		log.Printf("[RainStorm-Scheduler] RecoverTasksFromFailedWorker: no tasks recorded for failed worker %d; nothing to recover", failedWorkerID)
		return nil
	}

	// Only the leader should orchestrate recovery.
	manager := leader_worker.GetManager()
	if manager == nil || !manager.IsLeader() {
		log.Printf("[RainStorm-Scheduler] RecoverTasksFromFailedWorker: manager nil or not leader; skipping recovery for worker %d", failedWorkerID)
		return nil
	}

	// Build list of candidate workers (exclude the failed one).
	allWorkers := manager.GetAvailableWorkers()
	candidates := make([]*leader_worker.WorkerState, 0, len(allWorkers))
	for _, w := range allWorkers {
		if w.ID != failedWorkerID {
			candidates = append(candidates, w)
		}
	}
	if len(candidates) == 0 {
		log.Printf("[RainStorm-Scheduler] RecoverTasksFromFailedWorker: no available workers to recover tasks from failed worker %d", failedWorkerID)
		return nil
	}

	log.Printf("[RainStorm-Scheduler] Recovering %d tasks from failed worker %d onto %d candidate workers",
		len(lostTasks), failedWorkerID, len(candidates))

	reassigned := make([]string, 0, len(lostTasks))
	workerIdx := 0

	for _, loc := range lostTasks {
		stage := loc.Stage
		taskIdx := loc.TaskIndex
		taskID := loc.TaskID

		// Validate stage bounds.
		if stage < 1 || stage > jobCfg.NStages {
			log.Printf("[RainStorm-Scheduler] RecoverTasksFromFailedWorker: task %s has invalid stage %d; skipping", taskID, stage)
			continue
		}

		// Choose a new worker in round-robin across candidates.
		newWorker := candidates[workerIdx%len(candidates)]
		workerIdx++

		log.Printf("[RainStorm-Scheduler] Reassigning task %s (Stage %d, Index %d) from failed worker %d to worker %d (%s:%d)",
			taskID, stage, taskIdx, failedWorkerID, newWorker.ID, newWorker.IP, newWorker.Port)
		s.logRun("[TASK-RESTART] job=%s task=%s stage=%d failed_worker=%d new_worker=%d(%s:%d)",
			s.jobID, taskID, stage, failedWorkerID, newWorker.ID, newWorker.IP, newWorker.Port)

		// Send assignment to the new worker for the same stage/task index.
		if err := s.sendTaskAssignment(newWorker, stage, taskIdx); err != nil {
			log.Printf("[RainStorm-Scheduler] ERROR: failed to reassign task %s to worker %d (%s:%d): %v",
				taskID, newWorker.ID, newWorker.IP, newWorker.Port, err)
			continue
		}

		// Update in-memory mappings to reflect the new worker.
		s.mu.Lock()
		// Update TaskLocations entry
		if entry, ok := s.TaskLocations[taskID]; ok && entry != nil {
			entry.WorkerID = newWorker.ID
			entry.WorkerIP = newWorker.IP
			entry.WorkerPort = newWorker.Port
		}
		// Update StageTasks list for this stage
		if stageList, ok := s.StageTasks[stage]; ok {
			for _, e := range stageList {
				if e != nil && e.TaskID == taskID {
					e.WorkerID = newWorker.ID
					e.WorkerIP = newWorker.IP
					e.WorkerPort = newWorker.Port
					break
				}
			}
		}
		s.mu.Unlock()

		reassigned = append(reassigned, taskID)
	}

	if len(reassigned) == 0 {
		log.Printf("[RainStorm-Scheduler] RecoverTasksFromFailedWorker: no tasks were successfully reassigned for failed worker %d", failedWorkerID)
	} else {
		log.Printf("[RainStorm-Scheduler] RecoverTasksFromFailedWorker: successfully reassigned %d tasks from failed worker %d",
			len(reassigned), failedWorkerID)
	}

	return reassigned
}
