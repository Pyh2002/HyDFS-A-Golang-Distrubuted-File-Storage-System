package rainstorm

import (
	"fmt"
	"log"
	"strconv"
	"strings"
)

// format: [Nstages, Ntasks_per_stage, operation1_exe, operation1_args, ..., operationN_exe, operationN_args, src_dir, dest_file, exactly_once, autoscale, ...]
func CreateJobConfig(args []string) (*JobConfig, error) {
	// Required positional args:
	// Nstages, Ntasks_per_stage,
	// 2*nStages for op_exe/op_arg pairs,
	// src_dir, dest_file, exactly_once, autoscale_enabled,
	// INPUT_RATE, LW, HW (LW/HW are ignored when autoscale=false, but must be provided).
	if len(args) < 9 {
		return nil, fmt.Errorf("insufficient arguments: need at least 9, got %d", len(args))
	}

	argIdx := 0

	// Parse Nstages
	nStages, err := strconv.Atoi(args[argIdx])
	if err != nil || nStages < 1 || nStages > 3 {
		return nil, fmt.Errorf("invalid Nstages: must be 1-3, got %s", args[argIdx])
	}
	argIdx++

	// Parse Ntasks_per_stage
	nTasksPerStage, err := strconv.Atoi(args[argIdx])
	if err != nil || nTasksPerStage < 1 {
		return nil, fmt.Errorf("invalid Ntasks_per_stage: must be >= 1, got %s", args[argIdx])
	}
	argIdx++

	// Parse operators: exe + variable args per stage
	operators := make([]OperatorConfig, 0, nStages)
	for i := 0; i < nStages; i++ {
		if argIdx >= len(args) {
			return nil, fmt.Errorf("insufficient arguments for operator %d (missing exe)", i+1)
		}
		exePath := args[argIdx]
		argIdx++

		argCount, opType, err := operatorArgCount(exePath)
		if err != nil {
			return nil, fmt.Errorf("operator %d: %v", i+1, err)
		}
		if argIdx+argCount > len(args) {
			return nil, fmt.Errorf("insufficient arguments for operator %d (need %d args for %s)", i+1, argCount, exePath)
		}
		opArgs := make([]string, 0, argCount)
		if argCount > 0 {
			opArgs = append(opArgs, args[argIdx:argIdx+argCount]...)
			argIdx += argCount
		}

		operators = append(operators, OperatorConfig{
			Type:    opType,
			ExePath: exePath,
			Args:    opArgs,
		})
	}

	// Parse remaining arguments: src_dir, dest_file, exactly_once, autoscale_enabled
	if argIdx+4 > len(args) {
		return nil, fmt.Errorf("insufficient arguments: need at least src_dir, dest_file, exactly_once, autoscale_enabled")
	}

	hyDFSSrcDir := args[argIdx]
	hyDFSDestFile := args[argIdx+1]
	argIdx += 2

	// Parse exactly_once
	exactlyOnce, err := strconv.ParseBool(args[argIdx])
	if err != nil {
		return nil, fmt.Errorf("invalid exactly_once: %v (must be 'true' or 'false')", err)
	}
	argIdx++

	// Parse autoscale_enabled
	autoscaleEnabled, err := strconv.ParseBool(args[argIdx])
	if err != nil {
		return nil, fmt.Errorf("invalid autoscale_enabled: %v (must be 'true' or 'false')", err)
	}
	argIdx++

	// Parse mandatory INPUT_RATE, LW, HW (LW/HW ignored when autoscale disabled)
	if argIdx+3 > len(args) {
		return nil, fmt.Errorf("need INPUT_RATE, LW, and HW parameters")
	}

	inputRate, err := strconv.Atoi(args[argIdx])
	if err != nil || inputRate < 0 {
		return nil, fmt.Errorf("invalid INPUT_RATE: %s (must be >= 0)", args[argIdx])
	}
	argIdx++

	lowWatermark, err := strconv.Atoi(args[argIdx])
	if err != nil || lowWatermark < 0 {
		return nil, fmt.Errorf("invalid LW: %s (must be >= 0)", args[argIdx])
	}
	argIdx++

	highWatermark, err := strconv.Atoi(args[argIdx])
	if err != nil || highWatermark < 0 {
		return nil, fmt.Errorf("invalid HW: %s (must be >= 0)", args[argIdx])
	}
	argIdx++

	jobConfig := &JobConfig{
		NStages:           nStages,
		NTasksPerStage:    nTasksPerStage,
		Operators:         operators,
		rainstormSrcDir:   hyDFSSrcDir,
		rainstormDestFile: hyDFSDestFile,
		ExactlyOnce:       exactlyOnce,
		AutoscaleEnabled:  autoscaleEnabled,
		InputRate:         inputRate,
		LowWatermark:      lowWatermark,
		HighWatermark:     highWatermark,
	}

	return jobConfig, nil
}

func operatorArgCount(op string) (int, OperatorType, error) {
	low := strings.ToLower(op)

	// Support full paths or filenames that contain the operator keyword.
	switch {
	case strings.Contains(low, "identity") || strings.Contains(low, "cat"):
		return 0, OperatorTransform, nil
	case strings.Contains(low, "count"):
		return 0, OperatorAggregateByKey, nil
	case strings.Contains(low, "grep"):
		return 1, OperatorFilter, nil
	case strings.Contains(low, "replace"):
		return 2, OperatorTransform, nil
	case strings.Contains(low, "aggregate_by_key"):
		return 1, OperatorAggregateByKey, nil
	case strings.Contains(low, "fields"):
		return 0, OperatorTransform, nil
	default:
		return 0, OperatorTransform, fmt.Errorf("unsupported operator %q", op)
	}
}

// StartJob is the top-level entry point used by the leader to start a RainStorm job.
// It validates the config, records it in the Scheduler, and then delegates the
// actual task creation / assignment to the Scheduler.
func StartJob(jobConfig *JobConfig) error {
	if jobConfig == nil {
		return fmt.Errorf("StartJob: jobConfig is nil")
	}

	// Disable exactly-once semantics when autoscaling is enabled (runs at-least-once).
	if jobConfig.AutoscaleEnabled {
		jobConfig.ExactlyOnce = false
	}

	if jobConfig.JobID == "" {
		jobConfig.JobID = generateJobID()
	}

	// High-level summary of the job being started
	log.Printf("[RainStorm-Job] Starting job: "+
		"NStages=%d, NTasksPerStage=%d, HyDFSSrcDir=%q, HyDFSDestFile=%q, "+
		"ExactlyOnce=%v, AutoscaleEnabled=%v, InputRate=%d, LW=%d, HW=%d",
		jobConfig.NStages,
		jobConfig.NTasksPerStage,
		jobConfig.rainstormSrcDir,
		jobConfig.rainstormDestFile,
		jobConfig.ExactlyOnce,
		jobConfig.AutoscaleEnabled,
		jobConfig.InputRate,
		jobConfig.LowWatermark,
		jobConfig.HighWatermark,
	)
	log.Printf("[RainStorm-Job] JobID=%s", jobConfig.JobID)

	// Log the operator topology (stage → operator + args)
	for stage := 0; stage < jobConfig.NStages; stage++ {
		op := "<unknown>"
		args := ""
		if stage < len(jobConfig.Operators) {
			op = jobConfig.Operators[stage].ExePath
			args = strings.Join(jobConfig.Operators[stage].Args, " ")
		}
		log.Printf("[RainStorm-Job] Stage %d configured with operator=%q args=%q",
			stage+1, op, args)
	}

	scheduler := GetScheduler()
	if scheduler == nil {
		return fmt.Errorf("StartJob: scheduler instance is nil")
	}

	// Record this jobConfig inside the scheduler for downstream routing
	scheduler.SetJobConfig(jobConfig)
	log.Printf("[RainStorm-Job] Job config installed in Scheduler; delegating to Scheduler.StartJob")

	// Delegate task creation / assignment to the Scheduler
	if err := scheduler.StartJob(jobConfig); err != nil {
		log.Printf("[RainStorm-Job] ERROR: Scheduler.StartJob failed: %v", err)
		return fmt.Errorf("StartJob: scheduler failed to start job: %w", err)
	}

	log.Printf("[RainStorm-Job] Job successfully started; all tasks have been assigned")
	return nil
}

// stopJob is intended to stop a running RainStorm job.
// For now, we do NOT implement job stop / teardown logic (no control messages
// are sent to workers yet). We log the intent and return an explicit error so
// that callers know this is not supported.
func stopJob(jobConfig *JobConfig) error {
	if jobConfig == nil {
		return fmt.Errorf("stopJob: jobConfig is nil")
	}

	log.Printf("[RainStorm-Job] stopJob called for HyDFSSrcDir=%q, HyDFSDestFile=%q "+
		"(STOP NOT IMPLEMENTED YET)",
		jobConfig.rainstormSrcDir, jobConfig.rainstormDestFile)

	// No exactly-once or autoscaling logic is added here; this is purely a stub.
	return fmt.Errorf("stopJob: stopping jobs is not implemented yet")
}

// getJobStatus is intended to query the status of a job (e.g., RUNNING, DONE).
// At the moment we do not maintain explicit job-level state, so this function
// only logs that it was invoked and returns a "not implemented" error.
func getJobStatus(jobConfig *JobConfig) error {
	if jobConfig == nil {
		return fmt.Errorf("getJobStatus: jobConfig is nil")
	}

	log.Printf("[RainStorm-Job] getJobStatus called for HyDFSSrcDir=%q, HyDFSDestFile=%q "+
		"(STATUS NOT IMPLEMENTED YET)",
		jobConfig.rainstormSrcDir, jobConfig.rainstormDestFile)

	// You can later extend the Scheduler with job state and have this function
	// read & print that state.
	return fmt.Errorf("getJobStatus: job status querying is not implemented yet")
}

// getJobMetrics is intended to query / print job metrics (e.g., tuples/sec).
// Since we have not yet implemented per-task or per-stage metrics, this
// function logs the call and returns a "not implemented" error.
func getJobMetrics(jobConfig *JobConfig) error {
	if jobConfig == nil {
		return fmt.Errorf("getJobMetrics: jobConfig is nil")
	}

	log.Printf("[RainStorm-Job] getJobMetrics called for HyDFSSrcDir=%q, HyDFSDestFile=%q "+
		"(METRICS NOT IMPLEMENTED YET)",
		jobConfig.rainstormSrcDir, jobConfig.rainstormDestFile)

	// Later, you can extend Task / Scheduler to track counters and have this
	// function print aggregated metrics per stage or per task.
	return fmt.Errorf("getJobMetrics: job metrics reporting is not implemented yet")
}
