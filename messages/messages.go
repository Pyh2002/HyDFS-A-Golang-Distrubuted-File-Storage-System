package messages

import (
	"rainstorm/membership"
	"time"
)

type MessageType int

const (
	// MP2 membership / failure detector
	MsgJoin MessageType = iota
	MsgJoinOK
	MsgNewNode
	MsgRingID
	MsgHeartbeat
	MsgLeave

	// MP3 rainstorm file operations
	MsgCreateFileRequest
	MsgCreateFileResponse
	MsgGetFileRequest
	MsgGetFileResponse
	MsgAppendFileRequest
	MsgAppendFileResponse
	MsgReplicateFileRequest
	MsgReplicateFileResponse
	MsgMulticastAppendRequest
	MsgMulticastAppendResponse
	MsgMergeWriteRequest
	MsgMergeWriteResponse
	MsgMergeFileRequest
	MsgMergeFileResponse

	// MP4 RainStorm control / data
	MsgTaskAssign    // leader -> worker: assign a task
	MsgTaskAssignAck // worker -> leader: confirm task started
	MsgIncomingTuple // task -> task: send a <key,value> tuple
	MsgTaskResult    // worker -> leader: emit result or end-of-stream
	MsgTaskKill      // leader -> worker: kill a running task process
	// MsgTupleAck      // receiver -> sender: ack a tuple (for exactly-once)
	// MsgTaskMetrics   // worker -> leader: send per-task metrics (for autoscale)
	// MsgTaskRegister  // worker -> leader: register existing tasks (if needed)
)

// Message is the generic envelope used across MPs 2–4.
// We keep all rainstorm fields and add RainStorm ones; unused
// fields are simply left with their zero values.
type Message struct {
	// Common metadata
	Type           MessageType               `json:"type"`
	MessageSentAt  time.Time                 `json:"message_sent_at,omitempty"`
	ID             uint32                    `json:"id,omitempty"`              // Node ID
	IP             string                    `json:"ip,omitempty"`              // Node IP
	Port           int                       `json:"port,omitempty"`            // Node port
	RingID         uint32                    `json:"ring_id,omitempty"`         // MP3 ring ID
	MembershipList membership.MembershipList `json:"membership_list,omitempty"` // membership list snapshot

	// ------------ MP3 / rainstorm fields ------------

	// File identifiers
	FileID   uint32 `json:"file_id,omitempty"`
	Filename string `json:"filename,omitempty"`

	// Local filename on client node
	LocalFilename string `json:"local_filename,omitempty"`

	// For get / replicate / merge destinations
	Destination string `json:"destination,omitempty"`

	// File payload (create/append/replicate)
	FileData []byte `json:"file_data,omitempty"`

	// For append operations: which logical rainstorm file to append to
	AppendFilename string `json:"append_filename,omitempty"`

	// For bookkeeping / metadata
	FileSize     int64  `json:"file_size,omitempty"`
	ReplicaIndex uint32 `json:"replica_index,omitempty"`

	// Merge info (if you implemented merge with RPC)
	MergeSourceFilenames []string `json:"merge_source_filenames,omitempty"`
	MergeDestFilename    string   `json:"merge_dest_filename,omitempty"`

	// Generic success/error for all RPCs
	Success bool   `json:"success,omitempty"`
	Error   string `json:"error,omitempty"`

	// ------------ MP4 / RainStorm fields ------------

	// Task metadata
	TaskID   string `json:"task_id,omitempty"`  // e.g., "Stage1_Task0"
	Stage    int    `json:"stage,omitempty"`    // 1, 2, 3, ...
	Operator string `json:"operator,omitempty"` // operator name or exe
	// Arbitrary args for op_exe (already parsed by leader)
	Args []string `json:"args,omitempty"`
	// Job/run context
	JobID       string `json:"job_id,omitempty"`
	ExactlyOnce bool   `json:"exactly_once,omitempty"`
	// Job layout (included in task assignment so workers can route/decide final stage)
	NStages        int `json:"n_stages,omitempty"`
	NTasksPerStage int `json:"n_tasks_per_stage,omitempty"`
	// Output file for final stage
	OutputFile string `json:"output_file,omitempty"`

	WorkerID uint32 `json:"worker_id,omitempty"` // worker that runs the task

	// Tuple metadata (for exactly-once and routing)
	TupleID      uint64 `json:"tuple_id,omitempty"`       // unique per sender task
	SourceTaskID string `json:"source_task_id,omitempty"` // sender task ID
	DestTaskID   string `json:"dest_task_id,omitempty"`   // receiver task ID
	IsEnd        bool   `json:"is_end,omitempty"`         // marks end-of-stream for a task

	// Tuple payload
	Key   string `json:"key,omitempty"`
	Value string `json:"value,omitempty"`

	// Local logging / process info for task start/restart visibility
	TaskLogFile     string `json:"task_log_file,omitempty"`
	RecoveryLogFile string `json:"recovery_log_file,omitempty"`
	PID             int    `json:"pid,omitempty"`

	// Kill control
	TargetTaskID string `json:"target_task_id,omitempty"`

	// Per-task metrics for autoscaling (e.g., tuples/sec)
	InputRate float64 `json:"input_rate,omitempty"` // measured tuples/sec
	// You can add more metric fields as needed, e.g.,
	// QueueLength int `json:"queue_length,omitempty"`
}
