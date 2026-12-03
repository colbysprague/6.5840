package mr

//
// RPC definitions.
//
// remember to capitalize all names.
//

import (
	"os"
	"strconv"
	"time"
)

type Args struct {
	Task         Task
	StillWorking bool
}

type Reply struct {
	Task         Task
	StillWorking bool
}

// Add your RPC definitions here.

type TaskType int

const (
	Map TaskType = iota
	Reduce
	Done
)

func (t TaskType) String() string {
	switch t {
	case Map:
		return "Map"
	case Reduce:
		return "Reduce"
	default:
		return "Unknown"
	}
}

type FileStatus int

const (
	Todo FileStatus = iota
	Working
	Complete
	Failed
)

func (f FileStatus) String() string {
	switch f {
	case Todo:
		return "Todo"
	case Working:
		return "Working"
	case Complete:
		return "Complete"
	case Failed:
		return "Failed"
	default:
		return "Unknown"
	}
}

type Task struct {
	Filename   string
	Status     FileStatus
	TaskNumber int
	TaskType   TaskType
	StartedAt  time.Time
	NReduce    int
}

// Cook up a unique-ish UNIX-domain socket name
// in /var/tmp, for the coordinator.
// Can't use the current directory since
// Athena AFS doesn't support UNIX-domain sockets.
func coordinatorSock() string {
	s := "/var/tmp/5840-mr-"
	s += strconv.Itoa(os.Getuid())
	return s
}
