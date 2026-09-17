package mr

import (
	"encoding/json"
	"fmt"
	"hash/fnv"
	"io"
	"log"
	"net/rpc"
	"os"
	"sort"
	"time"
)

// Map functions return a slice of KeyValue.
type KeyValue struct {
	Key   string
	Value string
}

// use ihash(key) % NReduce to choose the reduce
// task number for each KeyValue emitted by Map.
func ihash(key string) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() & 0x7fffffff)
}

var coordSockName string // socket for coordinator

// main/mrworker.go calls this function.
func Worker(sockname string, mapf func(string, string) []KeyValue, reducef func(string, []string) string) {

	coordSockName = sockname

	for {
		args := RequestTaskArgs{}
		reply := RequestTaskReply{}
		if !call("Coordinator.RequestTask", &args, &reply) {
			return
		}

		switch reply.TaskType {
		case MapTask:
			if err := doMapTask(reply.TaskID, reply.Filename, reply.NReduce, mapf); err != nil {
				log.Printf("map task %d failed: %v", reply.TaskID, err)
				return
			}
		case ReduceTask:
			if err := doReduceTask(reply.TaskID, reply.NMap, reducef); err != nil {
				log.Printf("reduce task %d failed: %v", reply.TaskID, err)
				return
			}
		case WaitTask:
			time.Sleep(200 * time.Millisecond)
			continue
		case ExitTask:
			return
		default:
			log.Printf("received unknown task type %d", reply.TaskType)
			return
		}

		reportArgs := ReportTaskArgs{TaskType: reply.TaskType, TaskID: reply.TaskID}
		reportReply := ReportTaskReply{}
		if !call("Coordinator.ReportTask", &reportArgs, &reportReply) {
			return
		}
	}
}

func doMapTask(taskID int, filename string, nReduce int, mapf func(string, string) []KeyValue) error {
	if nReduce <= 0 {
		return fmt.Errorf("invalid NReduce: %d", nReduce)
	}

	content, err := os.ReadFile(filename)
	if err != nil {
		return err
	}

	kva := mapf(filename, string(content))
	buckets := make([][]KeyValue, nReduce)

	for _, kv := range kva {
		reduceID := ihash(kv.Key) % nReduce
		buckets[reduceID] = append(buckets[reduceID], kv)
	}

	for reduceID, bucket := range buckets {
		if err := writeMapOutput(taskID, reduceID, bucket); err != nil {
			return err
		}
	}

	return nil
}

func doReduceTask(reduceID int, nMap int, reducef func(string, []string) string) error {
	kva := []KeyValue{}

	for mapID := 0; mapID < nMap; mapID++ {
		filename := fmt.Sprintf("mr-%d-%d", mapID, reduceID)

		file, err := os.Open(filename)
		if err != nil {
			return err
		}

		decoder := json.NewDecoder(file)

		for {
			var kv KeyValue

			err := decoder.Decode(&kv)
			if err == io.EOF {
				break
			}
			if err != nil {
				file.Close()
				return err
			}

			kva = append(kva, kv)
		}

		if err := file.Close(); err != nil {
			return err
		}
	}

	sort.Slice(kva, func(i int, j int) bool {
		return kva[i].Key < kva[j].Key
	})

	tempFile, err := os.CreateTemp(".", "mr-out-tmp-*")
	if err != nil {
		return err
	}

	tempName := tempFile.Name()
	defer os.Remove(tempName)

	for i := 0; i < len(kva); {
		j := i + 1

		for j < len(kva) && kva[j].Key == kva[i].Key {
			j++
		}

		values := []string{}

		for k := i; k < j; k++ {
			values = append(values, kva[k].Value)
		}

		output := reducef(kva[i].Key, values)

		if _, err := fmt.Fprintf(tempFile, "%v %v\n", kva[i].Key, output); err != nil {
			tempFile.Close()
			return err
		}

		i = j
	}

	if err := tempFile.Close(); err != nil {
		return err
	}

	finalName := fmt.Sprintf("mr-out-%d", reduceID)
	return os.Rename(tempName, finalName)
}

func writeMapOutput(mapID int, reduceID int, kva []KeyValue) error {
	tempFile, err := os.CreateTemp(".", "mr-tmp-*")
	if err != nil {
		return err
	}

	tempName := tempFile.Name()
	defer os.Remove(tempName)

	encoder := json.NewEncoder(tempFile)

	for _, kv := range kva {
		if err := encoder.Encode(&kv); err != nil {
			tempFile.Close()
			return err
		}
	}

	if err := tempFile.Close(); err != nil {
		return err
	}

	finalName := fmt.Sprintf("mr-%d-%d", mapID, reduceID)
	return os.Rename(tempName, finalName)
}

// example function to show how to make an RPC call to the coordinator.
//
// the RPC argument and reply types are defined in rpc.go.
func CallExample() {

	// declare an argument structure.
	args := ExampleArgs{}

	// fill in the argument(s).
	args.X = 99

	// declare a reply structure.
	reply := ExampleReply{}

	// send the RPC request, wait for the reply.
	// the "Coordinator.Example" tells the
	// receiving server that we'd like to call
	// the Example() method of struct Coordinator.
	ok := call("Coordinator.Example", &args, &reply)
	if ok {
		// reply.Y should be 100.
		fmt.Printf("reply.Y %v\n", reply.Y)
	} else {
		fmt.Printf("call failed!\n")
	}
}

// send an RPC request to the coordinator, wait for the response.
// usually returns true.
// returns false if something goes wrong.
func call(rpcname string, args interface{}, reply interface{}) bool {
	// c, err := rpc.DialHTTP("tcp", "127.0.0.1"+":1234")
	c, err := rpc.DialHTTP("unix", coordSockName)
	if err != nil {
		log.Printf("dialing: %v", err)
		return false
	}
	defer c.Close()

	if err := c.Call(rpcname, args, reply); err == nil {
		return true
	}
	log.Printf("%d: call failed err %v", os.Getpid(), err)
	return false
}
