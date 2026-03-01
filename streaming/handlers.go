package rainstorm

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"rainstorm/leader_worker"
	"rainstorm/messages"
	"rainstorm/node"
	"strings"
	"time"
)

// ------------------------------------------------------------
// Worker-side: handle task assignment from leader
// ------------------------------------------------------------

func HandleAssignTask(msg *messages.Message, self *node.Node) *messages.Message {
	log.Printf("[RainStorm-Worker] Received Task Assignment: TaskID=%s, Stage=%d, Operator=%s, Args=%v",
		msg.TaskID, msg.Stage, msg.Operator, msg.Args)
	fmt.Printf("[WORKER] task received task=%s stage=%d op=%s args=%v\n", msg.TaskID, msg.Stage, msg.Operator, msg.Args)
	fmt.Printf("[WORKER] tasks changed: vm=%d now running task=%s stage=%d\n", self.ID, msg.TaskID, msg.Stage)

	taskManager := GetTaskManager()
	wasRestart := false
	if existing := taskManager.GetTask(msg.TaskID); existing != nil {
		wasRestart = true
	}

	var taskLogger *RainstormFileLogger
	if logger, err := NewTaskRunLogger(self.ID, msg.TaskID, msg.JobID); err == nil {
		taskLogger = logger
	} else {
		log.Printf("[RainStorm-Worker] WARNING: failed to create task log file for %s: %v", msg.TaskID, err)
	}

	verboseLogPath := buildWorkerVerbosePath(self.ID, msg.TaskID, msg.JobID)
	_ = os.MkdirAll(filepath.Dir(verboseLogPath), 0o755)

	task := &Task{
		TaskID:        msg.TaskID,
		Stage:         msg.Stage,
		Operator:      msg.Operator,
		Args:          msg.Args,
		TotalStages:   msg.NStages,
		TasksPerStage: msg.NTasksPerStage,
		OutputFile:    msg.OutputFile,
		CountMap:      make(map[string]int),
		State:         TaskStatePending,
		InputChan:     make(chan *Tuple, 1000), // Buffered channel for high throughput
		WorkerID:      self.ID,
		Logger:        pickTaskLogger(taskLogger),
		LogFilePath:   logPath(taskLogger),
		LogHandle:     taskLogger,
		ExactlyOnce:   msg.ExactlyOnce,
		SeenTupleIDs:  make(map[uint64]struct{}),
		JobID:         msg.JobID,
		VerboseLog:    verboseLogPath,
		RecoveryLog:   "",
	}

	taskManager.AddTask(task)

	task.mu.Lock()
	task.State = TaskStateRunning
	task.mu.Unlock()

	// NEW: start the execution loop for this task
	pidCh := make(chan int, 1)
	go runTaskLoop(task, self, pidCh)

	childPID := os.Getpid()
	select {
	case p := <-pidCh:
		if p > 0 {
			childPID = p
		}
	case <-time.After(2 * time.Second):
		// fallback to current pid if child not ready yet
	}

	taskLogf(task, "[TASK-START] task=%s stage=%d op=%s restart=%v log=%s pid=%d job=%s", msg.TaskID, msg.Stage, msg.Operator, wasRestart, task.LogFilePath, os.Getpid(), msg.JobID)
	log.Printf("[RainStorm-Worker] Task %s initialized and running", msg.TaskID)

	return &messages.Message{
		Type:            messages.MsgTaskAssignAck,
		ID:              self.ID,
		TaskID:          msg.TaskID,
		JobID:           msg.JobID,
		TaskLogFile:     task.VerboseLog,
		PID:             childPID,
		RecoveryLogFile: "",
		Success:         true,
	}
}

// ------------------------------------------------------------
// Leader-side: handle task assignment ACK from worker
// ------------------------------------------------------------

func HandleTaskAssignAck(msg *messages.Message) {
	manager := leader_worker.GetManager()
	if manager == nil || !manager.IsLeader() {
		// Ignore if we are not the leader anymore
		return
	}

	if msg.Success {
		scheduler := GetScheduler()
		var priorWorkerID uint32
		if scheduler != nil {
			scheduler.mu.RLock()
			if loc := scheduler.TaskLocations[msg.TaskID]; loc != nil {
				priorWorkerID = loc.WorkerID
			}
			scheduler.mu.RUnlock()
		}

		workers := manager.GetAvailableWorkers()
		for _, w := range workers {
			if w.ID == msg.ID {
				stage := extractStageFromTaskID(msg.TaskID)
				if stage > 0 {
					scheduler.RegisterTask(msg.TaskID, stage, w.ID, w.IP, w.Port, msg.TaskLogFile, msg.RecoveryLogFile, msg.PID)
					var opName string
					if scheduler != nil && scheduler.jobConfig != nil && stage <= len(scheduler.jobConfig.Operators) {
						opName = scheduler.jobConfig.Operators[stage-1].ExePath
					}
					restart := priorWorkerID != 0 && priorWorkerID != msg.ID
					if scheduler != nil {
						scheduler.logTaskStart(msg.TaskID, stage, opName, w, msg.TaskLogFile, msg.RecoveryLogFile, msg.PID, restart)
					}
					fmt.Printf("[LEADER] task started stage=%d task=%s cmd=%s args=%v\n", stage, msg.TaskID, opName, scheduler.jobConfig.Operators[stage-1].Args)
					log.Printf("[RainStorm-Scheduler] Registered task %s (Stage %d) on worker %d",
						msg.TaskID, stage, w.ID)
				}
				break
			}
		}
	} else {
		log.Printf("[RainStorm-Leader] ALARM: Worker %d failed to start Task %s: %s",
			msg.ID, msg.TaskID, msg.Error)
	}
}

// Extract stage number from "Stage{stage}_Task{index}"
func extractStageFromTaskID(taskID string) int {
	var stage, taskIndex int
	_, err := fmt.Sscanf(taskID, "Stage%d_Task%d", &stage, &taskIndex)
	if err != nil {
		return 0
	}
	return stage
}

// Helpers for task-scoped logging.
func pickTaskLogger(l *RainstormFileLogger) *log.Logger {
	if l != nil && l.Logger != nil {
		return l.Logger
	}
	return log.Default()
}

func logPath(l *RainstormFileLogger) string {
	if l == nil {
		return ""
	}
	return l.Filepath
}

func taskLogf(task *Task, format string, args ...interface{}) {
	if task != nil && task.Logger != nil {
		task.Logger.Printf(format, args...)
		return
	}
	log.Printf(format, args...)
}

// HandleTaskKill terminates a running task process on this worker.
func HandleTaskKill(msg *messages.Message, self *node.Node) {
	taskID := msg.TargetTaskID
	task := GetTaskManager().GetTask(taskID)
	if task == nil {
		log.Printf("[RainStorm-Worker] TaskKill: task %s not found", taskID)
		return
	}
	task.mu.Lock()
	task.Killed = true
	defer task.mu.Unlock()
	if task.Proc != nil && task.Proc.Process != nil {
		_ = task.Proc.Process.Kill()
		taskLogf(task, "[TASK-KILL] killed pid=%d task=%s", task.Proc.Process.Pid, taskID)
	}
	if task.ProcStdin != nil {
		_ = task.ProcStdin.Close()
	}
	fmt.Printf("[WORKER] task killed task=%s pid=%d\n", taskID, task.PID)
	task.State = TaskStateStopped
}

// ------------------------------------------------------------
// Worker-side: handle incoming tuple from another stage
// ------------------------------------------------------------

func HandleIncomingTuple(msg *messages.Message, self *node.Node) {
	taskManager := GetTaskManager()

	task := taskManager.GetTask(msg.DestTaskID)
	if task == nil {
		log.Printf("[RainStorm-Worker] WARNING: Received tuple for unknown task %s", msg.DestTaskID)
		return
	}

	task.mu.RLock()
	if task.Killed || task.State == TaskStateStopped {
		task.mu.RUnlock()
		return
	}
	task.mu.RUnlock()

	taskLogf(task, "[RainStorm-Stream] Tuple received for %s: Key=%s TupleID=%d", msg.DestTaskID, msg.Key, msg.TupleID)

	// Guard end-of-stream and avoid double-close/sends-after-close races.
	task.mu.Lock()
	if task.EndReceived {
		task.mu.Unlock()
		return
	}
	if msg.IsEnd {
		// Mark end-of-stream; enqueue a sentinel end tuple for the worker loop to handle after queued data.
		task.EndReceived = true
		task.EndTupleID = msg.TupleID
		endTuple := &Tuple{
			TupleID: msg.TupleID,
			IsEnd:   true,
		}
		select {
		case task.InputChan <- endTuple:
		default:
			taskLogf(task, "[TASK-WARN] end-of-stream enqueue failed (channel full) task=%s", msg.DestTaskID)
		}
		fmt.Printf("[WORKER] stage completed task=%s stage=%d (end received)\n", msg.DestTaskID, task.Stage)
		task.mu.Unlock()
		return
	}
	task.mu.Unlock()

	tuple := &Tuple{
		TupleID:    msg.TupleID,
		Key:        msg.Key,
		Value:      msg.Value,
		SourceTask: msg.SourceTaskID,
		DestTask:   msg.DestTaskID,
	}

	// Duplicate detection before enqueueing
	if task.ExactlyOnce && tuple.TupleID != 0 {
		if _, seen := task.SeenTupleIDs[tuple.TupleID]; seen {
			taskLogf(task, "[TASK-DUPLICATE] task=%s tuple_id=%d key=%q source=%s -- acking and discarding",
				msg.DestTaskID, msg.TupleID, msg.Key, msg.SourceTaskID)
			sendResultToLeader(task, self, tuple.Key, "", false, tuple.TupleID)
			return
		}
		task.SeenTupleIDs[tuple.TupleID] = struct{}{}
	}

	// Route the tuple to the task's input channel (non-blocking), guard against closed channel.
	defer func() {
		if r := recover(); r != nil {
			taskLogf(task, "[TASK-WARN] panic on enqueue (likely closed channel) task=%s: %v", msg.DestTaskID, r)
		}
	}()
	select {
	case task.InputChan <- tuple:
		taskLogf(task, "[TASK-QUEUE] task=%s queued tuple_id=%d key=%q", msg.DestTaskID, msg.TupleID, msg.Key)
	default:
		taskLogf(task, "[TASK-WARN] Input channel full for task %s, dropping tuple", msg.DestTaskID)
	}
}

// runTaskLoop executes the operator for a single task on the worker.
// It continuously reads tuples from task.InputChan, runs the operator,
// and for now simply logs the outputs. No exactly-once or autoscaling.
func runTaskLoop(task *Task, self *node.Node, pidReady chan<- int) {
	taskLogf(task, "[TASK-LOOP-START] task=%s stage=%d op=%s args=%v job=%s",
		task.TaskID, task.Stage, task.Operator, task.Args, task.JobID)

	var stdoutReader *bufio.Reader

	verboseFile, _ := os.OpenFile(task.VerboseLog, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	// Recovery logging is leader-only; workers do not write recovery logs.
	// recoveryFile is unused; kept for parity with verbose but nil.

	startProcess := func() error {
		cmd := exec.Command(task.Operator, task.Args...)
		stdinPipe, err := cmd.StdinPipe()
		if err != nil {
			return err
		}
		stdoutPipe, err := cmd.StdoutPipe()
		if err != nil {
			return err
		}
		stderrPipe, err := cmd.StderrPipe()
		if err != nil {
			return err
		}
		if err := cmd.Start(); err != nil {
			return err
		}

		task.mu.Lock()
		task.Proc = cmd
		task.ProcStdin = stdinPipe
		task.PID = cmd.Process.Pid
		task.mu.Unlock()

		stdoutReader = bufio.NewReader(stdoutPipe)

		go func() {
			if verboseFile != nil {
				io.Copy(verboseFile, stderrPipe)
			} else {
				io.Copy(os.Stdout, stderrPipe)
			}
		}()

		return nil
	}

	if err := startProcess(); err != nil {
		taskLogf(task, "[TASK-ERROR] failed to start operator process for %s: %v", task.TaskID, err)
		if pidReady != nil {
			close(pidReady)
		}
		return
	}

	ackPID := task.PID
	taskLogf(task, "[TASK-PROC] started child pid=%d cmd=%s args=%v", ackPID, task.Operator, task.Args)
	if pidReady != nil {
		select {
		case pidReady <- ackPID:
		default:
		}
		close(pidReady)
	}

	for tuple := range task.InputChan {
		if tuple.IsEnd {
			taskLogf(task, "[TASK-LOOP-END-RECV] task=%s received end sentinel tuple_id=%d", task.TaskID, tuple.TupleID)
			break
		}
		taskLogf(task, "[TASK-PROCESS] task=%s tuple_id=%d key=%q value=%q source=%s", task.TaskID, tuple.TupleID, tuple.Key, tuple.Value, tuple.SourceTask)

		if task.ProcStdin == nil || task.Proc == nil || task.Proc.ProcessState != nil && task.Proc.ProcessState.Exited() {
			taskLogf(task, "[TASK-RESTART] restarting process for task=%s", task.TaskID)
			if err := startProcess(); err != nil {
				taskLogf(task, "[TASK-ERROR] restart failed for %s: %v", task.TaskID, err)
				continue
			}
		}

		if _, err := task.ProcStdin.Write([]byte(tuple.Value + "\n")); err != nil {
			taskLogf(task, "[TASK-ERROR] write to stdin failed task=%s err=%v", task.TaskID, err)
			continue
		}

		line, err := stdoutReader.ReadString('\n')
		if err != nil && err != io.EOF {
			taskLogf(task, "[TASK-ERROR] read stdout failed task=%s err=%v", task.TaskID, err)
			continue
		}
		line = strings.TrimRight(line, "\r\n")
		if line == "" {
			continue
		}
		if verboseFile != nil {
			fmt.Fprintln(verboseFile, line)
		}
		outKey, outVal := parseOutputLine(tuple.Key, line)
		taskLogf(task, "[OUTPUT] task=%s key=%q value=%q", task.TaskID, outKey, outVal)
		sendResultToLeader(task, self, outKey, outVal, false, tuple.TupleID)
	}

	if task.ProcStdin != nil {
		task.ProcStdin.Close()
	}
	if task.Proc != nil {
		_ = task.Proc.Wait()
	}

	taskLogf(task, "[TASK-LOOP-END] task=%s", task.TaskID)
	if task.LogHandle != nil {
		task.LogHandle.Close()
	}
	if verboseFile != nil {
		verboseFile.Close()
	}
	if task.EndReceived {
		log.Printf("[RainStorm-Worker] Sending end-of-stream to leader")
		sendResultToLeader(task, self, "", "", true, task.EndTupleID)
	}
}

// parseOutputLine applies "key\tvalue" convention; fallback uses existing key.
func parseOutputLine(defaultKey, line string) (string, string) {
	outKey := defaultKey
	outVal := line
	if parts := strings.SplitN(line, "\t", 2); len(parts) == 2 {
		outKey = parts[0]
		outVal = parts[1]
	}
	return outKey, outVal
}

// send result tuple back to leader
func sendResultToLeader(task *Task, self *node.Node, key, val string, isEnd bool, tupleID uint64) {
	leader := leader_worker.GetLeader()
	if leader == nil {
		return
	}
	msg := &messages.Message{
		Type:         messages.MsgTaskResult,
		Stage:        task.Stage,
		SourceTaskID: task.TaskID,
		Key:          key,
		Value:        val,
		TupleID:      tupleID,
		IsEnd:        isEnd,
	}
	taskLogf(task, "[TUPLE-ACK-SEND] task=%s tuple_id=%d key=%q is_end=%v -> leader %s:%d",
		task.TaskID, tupleID, key, isEnd, leader.IP, leader.Port)
	_ = sendIncomingTupleTCP(leader.IP, leader.Port, msg)
}

// sendIncomingTupleTCP sends a MsgIncomingTuple to the target and does not wait for a response.
func sendIncomingTupleTCP(ip string, port int, msg *messages.Message) error {
	addr := net.JoinHostPort(ip, fmt.Sprintf("%d", port))
	conn, err := net.DialTimeout("tcp", addr, 3*time.Second)
	if err != nil {
		return err
	}
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(3 * time.Second))
	enc := json.NewEncoder(conn)
	return enc.Encode(msg)
}
