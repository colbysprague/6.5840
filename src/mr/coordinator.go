package mr

import (
	"encoding/json"
	"log"
	"net"
	"net/http"
	"net/rpc"
	"os"
	"sync"
	"time"
)

type Coordinator struct {
	mu    sync.Mutex
	Tasks map[TaskType][]Task
}

func (c *Coordinator) isMappingComplete() bool {
	for _, task := range c.Tasks[Map] {
		if task.Status != Complete {
			return false
		}
	}

	return true
}

func (c *Coordinator) isReducingComplete() bool {
	for _, task := range c.Tasks[Reduce] {
		if task.Status != Complete {
			return false
		}
	}

	return true
}

func (c *Coordinator) GetTask(args *Args, reply *Reply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if !c.isMappingComplete() {
		for tasknum, task := range c.Tasks[Map] {
			if task.Status == Todo || task.Status == Failed {
				task.Status = Working
				task.StartedAt = time.Now()
				c.Tasks[Map][tasknum] = task

				reply.Task = task
				return nil
			}
		}
	}

	if c.isMappingComplete() && !c.isReducingComplete() {
		for tasknum, task := range c.Tasks[Reduce] {
			if task.Status == Todo || task.Status == Failed {
				task.Status = Working
				task.StartedAt = time.Now()
				c.Tasks[Reduce][tasknum] = task

				reply.Task = task
				return nil
			}
		}
	}

	if !c.Done() {
		// pick up tasks that have died and reset the status so they may be restarted
		for _, task := range c.Tasks[Map] {
			c.resetStuckTask(task)
		}

		for _, task := range c.Tasks[Reduce] {
			c.resetStuckTask(task)
		}
		reply.StillWorking = true
	} else {
		reply.StillWorking = false
	}

	return nil
}

func (c *Coordinator) resetStuckTask(task Task) {
	if task.Status == Working && time.Since(task.StartedAt) > 10*time.Second {
		task.Status = Failed
		task.StartedAt = time.Time{}
		c.Tasks[task.TaskType][task.TaskNumber] = task
	}
}

func (c *Coordinator) CompleteTask(args *Args, reply *Reply) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	task := c.Tasks[args.Task.TaskType][args.Task.TaskNumber]
	task.Status = Complete
	c.Tasks[args.Task.TaskType][args.Task.TaskNumber] = task

	return nil
}

// start a thread that listens for RPCs from worker.go
func (c *Coordinator) server() {
	rpc.Register(c)
	rpc.HandleHTTP()
	//l, e := net.Listen("tcp", ":1234")
	sockname := coordinatorSock()
	os.Remove(sockname)
	l, e := net.Listen("unix", sockname)
	if e != nil {
		log.Fatal("listen error:", e)
	}
	go http.Serve(l, nil)
}

// main/mrcoordinator.go calls Done() periodically to find out
// if the entire job has finished.
func (c *Coordinator) Done() bool {
	return c.isMappingComplete() && c.isReducingComplete()
}

// create a Coordinator.
// main/mrcoordinator.go calls this function.
// nReduce is the number of reduce tasks to use.
func MakeCoordinator(files []string, nReduce int) *Coordinator {
	c := Coordinator{}

	c.Tasks = map[TaskType][]Task{
		Map:    make([]Task, 0),
		Reduce: make([]Task, 0),
	}

	for idx := range files {
		c.Tasks[Map] = append(c.Tasks[Map], Task{
			Filename:   files[idx],
			Status:     Todo,
			TaskNumber: idx,
			TaskType:   Map,
			NReduce:    nReduce,
		})
	}

	for i := 0; i < nReduce; i++ {
		c.Tasks[Reduce] = append(c.Tasks[Reduce], Task{
			Filename:   "",
			Status:     Todo,
			TaskNumber: i,
			TaskType:   Reduce,
			NReduce:    nReduce,
		})
	}

	c.server()
	c.writeStateToFile()
	return &c
}

func (c *Coordinator) writeStateToFile() {
	data, _ := json.MarshalIndent(c.Tasks, "", "  ")
	os.WriteFile("mr-state.tmp", data, 0644)
	os.Rename("mr-state.tmp", "mr-state.json")
}
