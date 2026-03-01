# G80

## Name
FALL 25 CS425 Group 80 – Hybrid Distributed File System (rainstorm) MP3


## Installation
The Go programming language environment.


## How to Build
From the repository root on each VM:

1. Build the rainstorm:
```bash
go build -o rainstorm .
```

## Usage

1. **Start introducer**
```bash
./rainstorm --mode=introducer --id=<VM_INDEX> --intro=1 # Normally we use 1.
```
2. **Start nodes**
```bash
./rainstorm --mode=node --id=<VM INDEX> --intro=<INTRODUCER INDEX> [--drop=0.05] # Typically we use the first one as introducer.
# Node will automatically join, but if you use list_mem and do not see the node here, use command `join`.
```
Repeat for each `id` you want in the cluster.


3. **List of Commands**
The introducer and node share the same interactive commands.
During the test, you may want to use the following commands:
```bash
join # We do not use here because join is automatically used when node is initialized. But if there is something wrong, manually use `join` here.
list_self # - show the current node's ID
list_mem # - show the membership list
list_mem_ids # - show the membership list as well as the ID on the ring. This is sorted by nodeID.
ls rainstormfilename # - list all machine addresses along with the vm's IDs on the ring. Also print the process/VM's ID on the ring
liststore # - List the set of file names that are replicated on rainstorm AT THIS PROCESS/vm. This also prints the process/VM's ID on the ring
getfromreplica <ip:port> rainstormfilename localfilename # - GET the file from a particular replica.
create localfilename rainstormfilename # - create a file
get rainstormfilename localfilename # - get a file
append localfilename rainstormfilename # - append to a file
merge rainstormfilename # - merge a file
multiappend rainstormfilename <vmId1:localPath1> [vmId2:localPath2] # - append to a file on multiple nodes
leave # - leave the group
quit # - exit the process
help # - show help info
```

4. **MP1 Debugging**
The MP1 is used here for debugging. To use this
```bash
# On each VM
go build -o grep_server server.go
./grep_server 9001 & # or anything port that is not used

# client. On each VM:
go build -o grep_client client.go
./grep_client grep [options] 'Pattern'
```



## Authors and acknowledgment

Mingyao Wang 
    NetId: wang573
    email: wang573@illinois.edu

Yuheng Pan
    NetId: yuhengp2
    email: yuhengp2@illinois.edu

