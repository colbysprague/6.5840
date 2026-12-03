package mr

import (
	"encoding/json"
	"fmt"
	"hash/fnv"
	"log"
	"net/rpc"
	"os"
	"path/filepath"
	"sort"
	"time"
)

// Map functions return a slice of KeyValue.
type KeyValue struct {
	Key   string
	Value string
}

type ByKey []KeyValue

func (a ByKey) Len() int           { return len(a) }
func (a ByKey) Swap(i, j int)      { a[i], a[j] = a[j], a[i] }
func (a ByKey) Less(i, j int) bool { return a[i].Key < a[j].Key }

// use ihash(key) % NReduce to choose the reduce
// task number for each KeyValue emitted by Map.
func ihash(key string) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() & 0x7fffffff)
}

// main/mrworker.go calls this function.
func Worker(mapf func(string, string) []KeyValue,
	reducef func(string, []string) string) {

	for {
		reply, ok := GetTask()
		if !ok {
			break
		}

		task := reply.Task

		if task.TaskType != Map && task.TaskType != Reduce {
			if reply.StillWorking {
				time.Sleep(100 * time.Millisecond)
				continue
			}
			break
		}

		if task.TaskType == Map && task.Filename != "" {
			doMap(task, mapf)
		}

		if task.TaskType == Reduce {
			doReduce(task, reducef)
		}
	}
}

func doMap(task Task, mapf func(string, string) []KeyValue) {
	contents, err := os.ReadFile(task.Filename)
	if err != nil {
		log.Printf("could not open file for filename: %v", task.Filename)
	}

	// create all intermediate files upfront
	files := make([]*os.File, task.NReduce)
	encoders := make([]*json.Encoder, task.NReduce)
	for i := 0; i < task.NReduce; i++ {
		f, err := os.CreateTemp("", fmt.Sprintf("mr-%d-%d-*", task.TaskNumber, i))
		if err != nil {
			log.Fatal(err)
		}
		defer f.Close()
		files[i] = f
		encoders[i] = json.NewEncoder(f)
	}

	// now write each kv to the correct bucket
	for _, kv := range mapf(task.Filename, string(contents)) {
		bucket := ihash(kv.Key) % task.NReduce
		encoders[bucket].Encode(&kv)
	}

	for i, f := range files {
		os.Rename(f.Name(), fmt.Sprintf("mr-%d-%d", task.TaskNumber, i))
	}

	CompleteTask(Args{
		Task: task,
	})
}

func doReduce(task Task, reducef func(string, []string) string) {
	var kva []KeyValue

	files, _ := filepath.Glob(fmt.Sprintf("mr-*-%d", task.TaskNumber))
	for _, filename := range files {
		file, err := os.Open(filename)
		if err != nil {
			log.Fatal(err)
		}
		dec := json.NewDecoder(file)
		for {
			var kv KeyValue
			if err := dec.Decode(&kv); err != nil {
				break
			}
			kva = append(kva, kv)
		}
		file.Close()
	}

	tmpReduceFile, _ := os.CreateTemp("", fmt.Sprintf("mr-out-%d-*", task.TaskNumber))

	sort.Sort(ByKey(kva))
	//
	// call Reduce on each distinct key in intermediate[],
	// and print the result to mr-out-0.
	//
	i := 0
	for i < len(kva) {
		j := i + 1
		for j < len(kva) && kva[j].Key == kva[i].Key {
			j++
		}
		values := []string{}
		for k := i; k < j; k++ {
			values = append(values, kva[k].Value)
		}
		output := reducef(kva[i].Key, values)

		// this is the correct format for each line of Reduce output.
		fmt.Fprintf(tmpReduceFile, "%v %v\n", kva[i].Key, output)

		i = j
	}

	tmpReduceFile.Close()

	os.Rename(tmpReduceFile.Name(), fmt.Sprintf("mr-out-%d", task.TaskNumber))

	CompleteTask(Args{
		Task: task,
	})
}

func GetTask() (Reply, bool) {
	reply := Reply{}
	ok := call("Coordinator.GetTask", &Args{}, &reply)
	return reply, ok
}

func CompleteTask(args Args) {
	call("Coordinator.CompleteTask", args, &Reply{})
}

// send an RPC request to the coordinator, wait for the response.
// usually returns true.
// returns false if something goes wrong.
func call(rpcname string, args interface{}, reply interface{}) bool {
	// c, err := rpc.DialHTTP("tcp", "127.0.0.1"+":1234")
	sockname := coordinatorSock()
	c, err := rpc.DialHTTP("unix", sockname)
	if err != nil {
		log.Fatal(err)
	}
	defer c.Close()

	err = c.Call(rpcname, args, reply)
	if err == nil {
		return true
	}

	fmt.Println(err)
	return false
}
