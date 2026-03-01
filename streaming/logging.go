package rainstorm

import (
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// RainstormFileLogger wraps a stdlib logger and tracks the backing file.
type RainstormFileLogger struct {
	Logger   *log.Logger
	Filepath string
	file     *os.File
}

// newFileLogger creates a log file under the provided directory with the exact
// filename given (no extra timestamp suffix) and returns a logger that writes
// to the file. The caller is responsible for closing the returned logger via Close().
func newFileLogger(dir, filename string) (*RainstormFileLogger, error) {
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, fmt.Errorf("create log dir %s: %w", dir, err)
	}

	path := filepath.Join(dir, filename)

	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		return nil, fmt.Errorf("open log file %s: %w", path, err)
	}

	// Only log to file; terminal output is minimized elsewhere.
	logger := log.New(f, "", log.LstdFlags|log.Lmicroseconds)
	return &RainstormFileLogger{
		Logger:   logger,
		Filepath: path,
		file:     f,
	}, nil
}

// Close the underlying file (stdout is untouched).
func (l *RainstormFileLogger) Close() {
	if l == nil || l.file == nil {
		return
	}
	_ = l.file.Close()
}

// NewLeaderRunLogger returns a logger for a specific RainStorm run on the leader.
func NewLeaderRunLogger(jobID string) (*RainstormFileLogger, error) {
	safeJob := sanitizeSegment(jobID)
	// Place leader verbose logs under logs/rainstorm/<job>/leader-job.log
	dir := filepath.Join("logs", "rainstorm", safeJob)
	return newFileLogger(dir, "leader-job.log")
}

// NewTaskRunLogger returns a logger for a worker task instance.
func NewTaskRunLogger(workerID uint32, taskID, jobID string) (*RainstormFileLogger, error) {
	safeJob := sanitizeSegment(jobID)
	safeTask := sanitizeSegment(taskID)
	// Place worker verbose logs under logs/rainstorm/<job>/worker-<task>.log
	dir := filepath.Join("logs", "rainstorm", safeJob)
	name := fmt.Sprintf("worker-%s.log", safeTask)
	return newFileLogger(dir, name)
}

// generateJobID produces a simple unique-ish identifier for a job run.
func generateJobID() string {
	return fmt.Sprintf("job-%s", time.Now().Format("20060102-150405.000"))
}

// sanitizeSegment removes characters that would be problematic in filenames.
func sanitizeSegment(s string) string {
	if s == "" {
		return "unknown"
	}
	replacer := strings.NewReplacer(" ", "_", ":", "_", "/", "_", "\\", "_")
	return replacer.Replace(s)
}

// helper to build worker verbose/recovery paths consistently.
func buildWorkerVerbosePath(workerID uint32, taskID, jobID string) string {
	safeJob := sanitizeSegment(jobID)
	safeTask := sanitizeSegment(taskID)
	// logs/rainstorm/<job>/worker-<task>.log
	return filepath.Join("logs", "rainstorm", safeJob,
		fmt.Sprintf("worker-%s.log", safeTask))
}

// func buildWorkerRecoveryPath(workerID uint32, taskID, jobID string) string {
// 	safeJob := sanitizeSegment(jobID)
// 	safeTask := sanitizeSegment(taskID)
// 	// Recovery logs under logs/recovery/<job>/worker-<task>.log
// 	return filepath.Join("logs", "recovery", safeJob,
// 		fmt.Sprintf("worker-%s.log", safeTask))
// }

func buildLeaderRecoveryPath(jobID string) string {
	safeJob := sanitizeSegment(jobID)
	return filepath.Join("logs", "recovery", safeJob, "leader-recovery.log")
}
