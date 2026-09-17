package mr

import (
	"log"
	"net"
	"net/http"
	"net/rpc"
	"os"
	"sync"
	"time"
)

type TaskStatus int

const (
	Idle TaskStatus = iota
	Running
	Finished
)

type Phase int

const (
	MapPhase Phase = iota
	ReducePhase
	FinishedPhase
)

type Task struct {
	ID       int
	TaskType TaskType
	Filename string
	Status   TaskStatus
	Started  time.Time
}

type Coordinator struct {
	// Your definitions here.
	mu          sync.Mutex
	mapTasks    []Task
	reduceTasks []Task
	nReduce     int
	phase       Phase
}

// Your code here -- RPC handlers for the worker to call.
func (c *Coordinator) RequestTask(args *RequestTaskArgs, reply *RequestTaskReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.reclaimTimedOutTasks()

	for {
		switch c.phase {
		case MapPhase:
			if task := firstIdle(c.mapTasks); task != nil {
				c.assign(task, reply)
				reply.NReduce = c.nReduce
				return nil
			}
			if !allFinished(c.mapTasks) {
				reply.TaskType = WaitTask
				return nil
			}
			c.phase = ReducePhase
		case ReducePhase:
			if task := firstIdle(c.reduceTasks); task != nil {
				c.assign(task, reply)
				reply.NMap = len(c.mapTasks)
				return nil
			}
			if !allFinished(c.reduceTasks) {
				reply.TaskType = WaitTask
				return nil
			}
			c.phase = FinishedPhase
		case FinishedPhase:
			reply.TaskType = ExitTask
			return nil
		}
	}
}

func firstIdle(tasks []Task) *Task {
	for i := range tasks {
		if tasks[i].Status == Idle {
			return &tasks[i]
		}
	}
	return nil
}

func (c *Coordinator) assign(task *Task, reply *RequestTaskReply) {
	task.Status = Running
	task.Started = time.Now()
	*reply = RequestTaskReply{
		TaskType: task.TaskType,
		TaskID:   task.ID,
		Filename: task.Filename,
	}
}

func (c *Coordinator) reclaimTimedOutTasks() {
	for _, tasks := range [][]Task{c.mapTasks, c.reduceTasks} {
		for i := range tasks {
			if tasks[i].Status == Running && time.Since(tasks[i].Started) > 10*time.Second {
				tasks[i].Status = Idle
			}
		}
	}
}

func allFinished(tasks []Task) bool {
	for _, task := range tasks {
		if task.Status != Finished {
			return false
		}
	}
	return true
}

func (c *Coordinator) ReportTask(args *ReportTaskArgs, reply *ReportTaskReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	var tasks []Task
	switch args.TaskType {
	case MapTask:
		tasks = c.mapTasks
	case ReduceTask:
		tasks = c.reduceTasks
	default:
		return nil
	}

	if args.TaskID < 0 || args.TaskID >= len(tasks) {
		return nil
	}

	task := &tasks[args.TaskID]

	if task.Status == Running {
		task.Status = Finished
	}

	return nil
}

// an example RPC handler.
//
// the RPC argument and reply types are defined in rpc.go.
func (c *Coordinator) Example(args *ExampleArgs, reply *ExampleReply) error {
	reply.Y = args.X + 1
	return nil
}

// start a thread that listens for RPCs from worker.go
func (c *Coordinator) server(sockname string) {
	rpc.Register(c)
	rpc.HandleHTTP()
	os.Remove(sockname)
	l, e := net.Listen("unix", sockname)
	if e != nil {
		log.Fatalf("listen error %s: %v", sockname, e)
	}
	go http.Serve(l, nil)
}

// main/mrcoordinator.go calls Done() periodically to find out
// if the entire job has finished.
func (c *Coordinator) Done() bool {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.phase == ReducePhase && allFinished(c.reduceTasks) {
		c.phase = FinishedPhase
	}
	return c.phase == FinishedPhase
}

// create a Coordinator.
// main/mrcoordinator.go calls this function.
// nReduce is the number of reduce tasks to use.
func MakeCoordinator(sockname string, files []string, nReduce int) *Coordinator {
	c := Coordinator{
		nReduce: nReduce,
		phase:   MapPhase,
	}

	for id, filename := range files {
		c.mapTasks = append(c.mapTasks, Task{
			ID:       id,
			TaskType: MapTask,
			Filename: filename,
			Status:   Idle,
		})
	}

	for id := 0; id < nReduce; id++ {
		c.reduceTasks = append(c.reduceTasks, Task{
			ID:       id,
			TaskType: ReduceTask,
			Status:   Idle,
		})
	}

	// Your code here.

	c.server(sockname)
	return &c
}
