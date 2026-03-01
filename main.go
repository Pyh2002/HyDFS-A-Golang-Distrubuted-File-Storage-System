package main

import (
	"bufio"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"rainstorm/failture_detection"
	"rainstorm/file_operations"
	"rainstorm/hashing"
	"rainstorm/leader_worker"
	"rainstorm/membership"
	"rainstorm/network"
	"rainstorm/node"
	rainstorm "rainstorm/streaming"
	"rainstorm/utilities"
)

const (
	introducerPort = 8000
	tickPeriod     = 100 * time.Millisecond
	gossipFanout   = 4
)

func main() {
	mode := flag.String("mode", "", "Mode: introducer | node")
	selfIdx := flag.Int("id", -1, "VM index (1-10)")
	introIdx := flag.Int("intro", -1, "Introducer VM index (for node mode only)")
	dropRate := flag.Float64("drop", 0.0, "Drop rate for testing (0.0-1.0)")
	flag.Parse()

	if *mode == "" || *selfIdx < 1 || *selfIdx > len(network.ServerIps) {
		fmt.Println("Usage:")
		fmt.Println("  ./rainstorm --mode=introducer --id=<VM index>")
		fmt.Println("  ./rainstorm --mode=node --id=<VM index> --intro=<introducer index> [--drop=0.05]")
		os.Exit(1)
	}

	selfIP := network.ServerIps[*selfIdx-1]
	selfPort := 8000 + *selfIdx
	log.SetFlags(log.Ltime | log.Lmicroseconds)
	if err := setupLogging(*selfIdx); err != nil {
		fmt.Printf("Failed to set up logging: %v\n", err)
		os.Exit(1)
	}

	// Graceful Ctrl+C
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT)
	go func() {
		<-sigCh
		fmt.Println("\nShutting down...")
		os.Exit(0)
	}()

	switch *mode {
	case "introducer":
		log.SetPrefix(fmt.Sprintf("[introducer-%d] ", *selfIdx))
		runIntroducer(selfIP, *selfIdx)
	case "node":
		if *introIdx < 1 {
			fmt.Println("Node mode requires --intro=<introducer index>")
			os.Exit(1)
		}
		log.SetPrefix(fmt.Sprintf("[node-%d] ", *selfIdx))
		runNode(selfIP, selfPort, *selfIdx, *introIdx, *dropRate)
	default:
		fmt.Println("Invalid mode; must be either introducer or node")
		os.Exit(1)
	}
}

func setupLogging(vmIndex int) error {
	log.SetOutput(os.Stdout)
	return nil
}

// -----------------------------------------------------------------------------
// INTRODUCER LOGIC
// -----------------------------------------------------------------------------
func runIntroducer(ip string, vmIndex int) {
	ringID := hashing.HashToRing(fmt.Sprintf("%s:%d:%d", ip, introducerPort, 0))

	self := node.NewNode(0, ip, introducerPort, ringID) // introducer's own node
	self.Ring.AddNode(hashing.RingNode{
		RingID:   ringID,
		MemberID: 0,
		IP:       ip,
		Port:     introducerPort,
	})

	ml := membership.NewMembershipList(0, ip, introducerPort)
	ml.AddMember(*membership.NewMember(0, ip, introducerPort))
	nextID := uint32(1)

	log.Printf("[Introducer] running at %s:%d (VM=%d)\n", ip, introducerPort, vmIndex)
	log.Printf("[Introducer] ring ID: %d", self.RingID)

	// Introducer is the leader
	leader_worker.InitLeader(ml)
	self.IsLeader = true
	log.Printf("[LEADER] Introducer is the leader (ID=%d)", self.ID)

	// Initialize leader-worker manager (introducer is the leader)
	leader_worker.InitManager(true)

	go network.ListenAndDispatchUDP(ip, introducerPort, network.RoleIntroducer, ml, self, &nextID, 0.0)
	go network.ListenAndDispatchTCP(ip, introducerPort, network.RoleIntroducer, ml, self)

	ticker := time.NewTicker(tickPeriod)
	defer ticker.Stop()
	go func() {
		for range ticker.C {
			deletedNodes := ml.UpdateSelfMembershipList()
			for _, nodeID := range deletedNodes {
				// Rebalance before removing the node from the ring so we still have its info
				file_operations.BalanceReplication(self, nodeID)
				self.Ring.RemoveNode(nodeID)
			}
			leader_worker.UpdateLeader(ml)
			// Sync workers from membership list and recover tasks
			if manager := leader_worker.GetManager(); manager != nil && manager.IsLeader() {
				failedWorkerIDs := manager.SyncWorkers(ml)
				if len(failedWorkerIDs) > 0 {
					scheduler := rainstorm.GetScheduler()
					if scheduler != nil {
						for _, workerID := range failedWorkerIDs {
							lostTasks := scheduler.RecoverTasksFromFailedWorker(workerID)
							if len(lostTasks) > 0 {
								log.Printf("[LEADER-WORKER] Worker %d failed, recovered %d tasks (will reschedule)", workerID, len(lostTasks))
							}
						}
					}
				}
			}
			failture_detection.HandleOutgoingGossip(ml, gossipFanout)
		}
	}()

	cliLoop(self, ml, true, -1)
}

// -----------------------------------------------------------------------------
// NODE LOGIC
// -----------------------------------------------------------------------------
func runNode(ip string, port, selfIdx, introIdx int, dropRate float64) {
	self := node.NewNode(0, ip, port, 0) // node with embedded membership list
	introIP := network.ServerIps[introIdx-1]
	log.Printf("[Node] VM=%d running at %s:%d\n", selfIdx, ip, port)
	log.Printf("Default introducer: VM=%d at %s:%d\n", introIdx, introIP, introducerPort)

	// Workers also initialize Manager, but with isLeader=false
	leader_worker.InitManager(false)

	go network.ListenAndDispatchUDP(ip, port, network.RoleNode, &self.MembershipList, self, nil, dropRate)
	go network.ListenAndDispatchTCP(ip, port, network.RoleNode, &self.MembershipList, self)

	// Auto-join the introducer
	if err := failture_detection.SendJoin(introIP, introducerPort, self.IP, self.Port); err != nil {
		log.Printf("[JOIN] failed: %v\n", err)
	} else {
		log.Printf("[JOIN] Sent JOIN to introducer VM=%d (%s:%d)\n", introIdx, introIP, introducerPort)
	}

	// Initialize leader info after joining
	leader_worker.InitLeader(&self.MembershipList)
	if leader := leader_worker.GetLeader(); leader != nil {
		log.Printf("[LEADER] Leader is: ID=%d, %s:%d", leader.ID, leader.IP, leader.Port)
	}

	ticker := time.NewTicker(tickPeriod)
	defer ticker.Stop()
	go func() {
		for range ticker.C {
			deletedNodes := self.MembershipList.UpdateSelfMembershipList()
			for _, nodeID := range deletedNodes {
				// Rebalance before removing the node from the ring so we still have its info
				file_operations.BalanceReplication(self, nodeID)
				self.Ring.RemoveNode(nodeID)
			}
			// Update leader info when membership changes
			leader_worker.UpdateLeader(&self.MembershipList)
			failture_detection.HandleOutgoingGossip(&self.MembershipList, gossipFanout)
		}
	}()

	cliLoop(self, &self.MembershipList, false, introIdx)
}

// -----------------------------------------------------------------------------
// CLI (WITH JOIN)
// -----------------------------------------------------------------------------
func cliLoop(self *node.Node, ml *membership.MembershipList, isIntroducer bool, defaultIntroIdx int) {
	printHelp(isIntroducer)
	sc := bufio.NewScanner(os.Stdin)

	for {
		fmt.Print("> ")
		if !sc.Scan() {
			return
		}
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		fields := splitArgsRespectQuotes(line)
		if len(fields) == 0 {
			continue
		}
		cmd := strings.ToLower(fields[0])

		switch cmd {
		case "join":
			if isIntroducer {
				fmt.Println("Introducer does not need to join.")
				break
			}
			introVM := defaultIntroIdx
			if len(fields) == 2 {
				if v, err := strconv.Atoi(fields[1]); err == nil && v > 0 && v <= len(network.ServerIps) {
					introVM = v
				} else {
					fmt.Println("Invalid introducer index")
					break
				}
			}
			if introVM < 1 {
				fmt.Println("Usage: join <introducer_vm_index>")
				break
			}
			introIP := network.ServerIps[introVM-1]
			if err := failture_detection.SendJoin(introIP, introducerPort, self.IP, self.Port); err != nil {
				log.Printf("[JOIN] failed: %v\n", err)
			} else {
				log.Printf("[JOIN] Sent JOIN to introducer VM=%d (%s:%d)\n", introVM, introIP, introducerPort)
			}

		case "list_self":
			utilities.List(membership.Member{ID: self.ID, IP: self.IP, Port: self.Port})

		case "list_mem":
			utilities.ListMem(ml.Members)

		case "list_leader":
			leader := leader_worker.GetLeader()
			if leader != nil {
				fmt.Printf("Leader: ID=%d, IP=%s, Port=%d\n", leader.ID, leader.IP, leader.Port)
				if self.ID == leader.ID {
					fmt.Println("This node is the leader")
				} else {
					fmt.Println("This node is a worker")
				}
			} else {
				fmt.Println("Leader information not available")
			}

		case "leave":
			if !isIntroducer {
				failture_detection.SendLeave(ml, self)
			}
			return

		case "help", "h", "?":
			printHelp(isIntroducer)

		case "quit", "exit":
			fmt.Println("Exiting...")
			return

		case "ls":
			if len(fields) < 2 {
				fmt.Println("Usage: ls <filename>")
				break
			}
			filename := fields[1]
			utilities.ListrainstormFiles(self, filename)

		case "list_mem_ids":
			utilities.DisplayRing(self.Ring)

		case "liststore":
			utilities.DisplayFileStorage(self)

		case "create":
			if len(fields) < 3 {
				fmt.Println("Usage: create <local_file_path> <filename>")
				break
			}
			localFilePath := fields[1]
			rainstormFilename := fields[2]
			file_operations.CreateFile(rainstormFilename, localFilePath, self)

		case "get":
			if len(fields) < 3 {
				fmt.Println("Usage: get <filename> <local_file_path>")
				break
			}
			filename := fields[1]
			localFilePath := fields[2]
			if err := file_operations.GetFile(filename, localFilePath, self); err != nil {
				fmt.Printf("get error: %v\n", err)
			}

		case "append":
			if len(fields) < 3 {
				fmt.Println("Usage: append <local_file_path> <filename>")
				break
			}
			localFilePath := fields[1]
			filename := fields[2]
			if err := file_operations.AppendFile(filename, localFilePath, self); err != nil {
				fmt.Printf("append error: %v\n", err)
			} else {
				fmt.Println("File appended to replica/ successfully.")
			}

		case "multiappend":
			// Usage: multiappend <filename> <vmId1:localPath1> [vmId2:localPath2] ...
			if len(fields) < 3 {
				fmt.Println("Usage: multiappend <filename> <vmId:localPath> [...]")
				break
			}
			filename := fields[1]
			targets := make(map[uint32]string)
			for _, pair := range fields[2:] {
				parts := strings.SplitN(pair, ":", 2)
				if len(parts) != 2 {
					fmt.Printf("Invalid pair: %s (expected vmId:localPath)\n", pair)
					continue
				}
				vmID64, err := strconv.ParseUint(parts[0], 10, 32)
				if err != nil {
					fmt.Printf("Invalid vm id in pair: %s\n", pair)
					continue
				}
				targets[uint32(vmID64)] = parts[1]
			}
			if len(targets) == 0 {
				fmt.Println("No valid vmId:localPath pairs provided")
				break
			}
			if err := file_operations.MulticastAppend(filename, targets, self); err != nil {
				fmt.Printf("multiappend error: %v\n", err)
			} else {
				fmt.Println("Multicast append requests sent successfully.")
			}

		case "getfromreplica":
			// Usage: getfromreplica <ip:port> <filename> <local_file_path>
			if len(fields) < 4 {
				fmt.Println("Usage: getfromreplica <ip:port> <filename> <local_file_path>")
				break
			}
			address := fields[1]
			filename := fields[2]
			localPath := fields[3]
			if err := file_operations.GetFileFromReplica(address, filename, localPath, self); err != nil {
				fmt.Printf("getfromreplica error: %v\n", err)
			} else {
				fmt.Println("Retrieved from replica successfully.")
			}

		case "merge":
			if len(fields) < 2 {
				fmt.Println("Usage: merge <filename>")
				break
			}
			filename := fields[1]
			if err := file_operations.MergeFile(filename, self); err != nil {
				fmt.Printf("merge error: %v\n", err)
			} else {
				fmt.Println("Merge completed successfully.")
			}

		case "list_tasks":
			if !self.IsLeader {
				fmt.Println("list_tasks is leader-only")
				break
			}
			s := rainstorm.GetScheduler()
			if s == nil {
				fmt.Println("Scheduler not initialized")
				break
			}
			tasks := s.ListTasks()
			if len(tasks) == 0 {
				fmt.Println("No tasks registered")
				break
			}
			for _, t := range tasks {
				fmt.Printf("task=%s stage=%d worker=%d(%s:%d) pid=%d log=%s recovery=%s\n",
					t.TaskID, t.Stage, t.WorkerID, t.WorkerIP, t.WorkerPort, t.PID, t.LogFile, t.RecoveryLog)
			}

		case "kill_task":
			if !self.IsLeader {
				fmt.Println("kill_task is leader-only")
				break
			}
			if len(fields) < 2 {
				fmt.Println("Usage: kill_task <taskID>")
				break
			}
			taskID := fields[1]
			s := rainstorm.GetScheduler()
			if s == nil {
				fmt.Println("Scheduler not initialized")
				break
			}
			if err := s.KillTask(taskID); err != nil {
				fmt.Printf("kill_task error: %v\n", err)
			} else {
				fmt.Printf("kill_task sent for %s\n", taskID)
			}

		case "rainstorm":
			if !self.IsLeader {
				fmt.Println("Error: Rainstorm can only be run by the leader.")
				break
			}
			if len(fields) < 2 {
				fmt.Println("Usage: rainstorm <Nstages> <Ntasks_per_stage> <operation1_exe> <operation1_args> ... <operationNstages_exe> <operationNstages_args> <rainstorm_src_dir> <rainstorm_dest_file> <exactly_once> <autoscale_enabled> <INPUT_RATE> <LW> <HW>")
				fmt.Println("Note: INPUT_RATE, LW, HW are mandatory. LW/HW are ignored when autoscale_enabled=false. INPUT_RATE always controls source pacing.")
				break
			}
			jobConfig, err := rainstorm.CreateJobConfig(fields[1:])
			if err != nil {
				fmt.Printf("Error: %v\n", err)
				break
			}
			fmt.Printf("[RainStorm] Job config: %d stages, %d tasks/stage\n", jobConfig.NStages, jobConfig.NTasksPerStage)
			if err := rainstorm.StartJob(jobConfig); err != nil {
				fmt.Printf("Error starting job: %v\n", err)
			} else {
				fmt.Println("[RainStorm] Job started successfully")
			}

		default:
			fmt.Println("Unknown command; try: join | list_self | list_mem | list_mem_ids | ls | liststore | create | get | append | multiappend | getfromreplica | merge | rainstorm | list_tasks | kill_task | help | quit")
		}
	}
}

func printHelp(isIntroducer bool) {
	fmt.Println("Commands:")
	if !isIntroducer {
		fmt.Println("  join <introducer_vm_index>  - send JOIN to introducer (or use default from --intro)")
	}
	fmt.Println("  list_self                   - show this node's id/ip/port")
	fmt.Println("  list_mem                    - list membership entries")
	fmt.Println("  list_mem_ids                - list membership entries with ring IDs (sorted by nodeID)")
	fmt.Println("  ls <filename>               - list replicas for a file")
	fmt.Println("  liststore                   - list files in the file storage")
	fmt.Println("  create <local_file_path> <filename> - create a file")
	fmt.Println("  get <filename> <local_file_path> - get a file")
	fmt.Println("  append <local_file_path> <filename> - append to a file")
	fmt.Println("  multiappend <filename> <vmId:localPath> [...] - append to a file on multiple nodes")
	fmt.Println("  getfromreplica <ip:port> <filename> <local_file_path> - get a file from a replica")
	fmt.Println("  merge <filename>              - merge a file")
	fmt.Println("  rainstorm <...>               - start a RainStorm streaming job (leader only)")
	fmt.Println("  list_tasks                    - list running tasks with pid/logs (leader)")
	fmt.Println("  kill_task <taskID>            - kill a running task by id (leader)")
	if !isIntroducer {
		fmt.Println("  leave                       - leave the group")
	}
	fmt.Println("  quit                        - exit process")
}

// splitArgsRespectQuotes splits a command line into args, keeping text inside double quotes together,
// and removing the surrounding quotes. It does not handle escaped quotes.
func splitArgsRespectQuotes(s string) []string {
	var args []string
	var buf strings.Builder
	inQuotes := false
	for i := 0; i < len(s); i++ {
		ch := s[i]
		switch ch {
		case '"':
			inQuotes = !inQuotes
		case ' ', '\t', '\n', '\r':
			if inQuotes {
				buf.WriteByte(ch)
			} else {
				if buf.Len() > 0 {
					args = append(args, buf.String())
					buf.Reset()
				}
			}
		default:
			buf.WriteByte(ch)
		}
	}
	if buf.Len() > 0 {
		args = append(args, buf.String())
	}
	return args
}
