package main

import (
	"context"
	"fmt"
	"sync"
	"time"

	pb "github.com/777yash/Distributed-MapReduce-Mini-Clone/proto"
	"github.com/777yash/Distributed-MapReduce-Mini-Clone/shared"
)

type Coordinator struct {
	pb.UnimplementedMapReduceServiceServer
	mu        sync.Mutex
	jobs      map[string]*shared.Job
	taskQueue []*shared.Task
	workers   map[string]*shared.WorkerInfo
}

func NewCoordinator() *Coordinator {
	return &Coordinator{
		jobs:      make(map[string]*shared.Job),
		taskQueue: make([]*shared.Task, 0),
		workers:   make(map[string]*shared.WorkerInfo),
	}
}

func (c *Coordinator) SubmitJob(ctx context.Context, req *pb.SubmitJobRequest) (*pb.SubmitJobResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	shared.LogInfo("COORDINATOR", "received job submission: type=%s files=%d reducers=%d",
		req.JobType, len(req.InputFiles), req.NumReducers)

	jobID := shared.GenerateID("job")

	job := &shared.Job{
		JobID:           jobID,
		Status:          shared.JobPending,
		InputFiles:      req.InputFiles,
		OutputDirectory: shared.OutputDir,
		NumMappers:      len(req.InputFiles),
		NumReducers:     int(req.NumReducers),
		MapTasks:        make([]*shared.Task, 0),
		ReduceTasks:     make([]*shared.Task, 0),
		SubmittedAt:     time.Now(),
		JobType:         req.JobType,
	}

	for i, inputFile := range req.InputFiles {
		task := &shared.Task{
			TaskID:          fmt.Sprintf("%s-map-%d", jobID, i),
			JobID:           jobID,
			Type:            shared.MapTask,
			Status:          shared.TaskIdle,
			InputFile:       inputFile,
			PartitionNumber: i,
			NumReducers:     int(req.NumReducers),
		}
		job.MapTasks = append(job.MapTasks, task)
		c.taskQueue = append(c.taskQueue, task)
	}

	for i := 0; i < int(req.NumReducers); i++ {
		task := &shared.Task{
			TaskID:          fmt.Sprintf("%s-reduce-%d", jobID, i),
			JobID:           jobID,
			Type:            shared.ReduceTask,
			Status:          shared.TaskIdle,
			PartitionNumber: i,
			NumReducers:     int(req.NumReducers),
			OutputFile:      shared.OutputFileName(jobID, i),
		}
		job.ReduceTasks = append(job.ReduceTasks, task)
	}

	c.jobs[jobID] = job

	shared.LogInfo("COORDINATOR", "job %s created with %d map tasks and %d reduce tasks",
		jobID, len(job.MapTasks), len(job.ReduceTasks))

	return &pb.SubmitJobResponse{
		JobId:   jobID,
		Success: true,
		Message: fmt.Sprintf("job %s submitted successfully", jobID),
	}, nil
}

func (c *Coordinator) GetJobStatus(ctx context.Context, req *pb.GetJobStatusRequest) (*pb.GetJobStatusResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	job, exists := c.jobs[req.JobId]
	if !exists {
		return &pb.GetJobStatusResponse{
			JobId:   req.JobId,
			Message: "job not found",
		}, nil
	}

	completedMap := 0
	for _, task := range job.MapTasks {
		if task.Status == shared.TaskCompleted {
			completedMap++
		}
	}

	completedReduce := 0
	var outputFiles []string
	for _, task := range job.ReduceTasks {
		if task.Status == shared.TaskCompleted {
			completedReduce++
			outputFiles = append(outputFiles, task.OutputFile)
		}
	}

	statusMap := map[shared.JobStatus]pb.JobStatus{
		shared.JobPending:   pb.JobStatus_PENDING,
		shared.JobRunning:   pb.JobStatus_RUNNING,
		shared.JobCompleted: pb.JobStatus_JOB_COMPLETED,
		shared.JobFailed:    pb.JobStatus_JOB_FAILED,
	}

	return &pb.GetJobStatusResponse{
		JobId:                job.JobID,
		Status:               statusMap[job.Status],
		TotalMapTasks:        int32(len(job.MapTasks)),
		CompletedMapTasks:    int32(completedMap),
		TotalReduceTasks:     int32(len(job.ReduceTasks)),
		CompletedReduceTasks: int32(completedReduce),
		Message:              fmt.Sprintf("job is %v", job.Status),
		OutputFiles:          outputFiles,
	}, nil
}

func (c *Coordinator) RegisterWorker(ctx context.Context, req *pb.RegisterWorkerRequest) (*pb.RegisterWorkerResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	worker := &shared.WorkerInfo{
		WorkerID: req.WorkerId,
		Address:  req.Address,
		Status:   "idle",
		LastSeen: time.Now(),
	}

	c.workers[req.WorkerId] = worker

	shared.LogInfo("COORDINATOR", "worker registered: id=%s address=%s",
		req.WorkerId, req.Address)

	return &pb.RegisterWorkerResponse{
		Success: true,
		Message: fmt.Sprintf("worker %s registered successfully", req.WorkerId),
	}, nil
}

func (c *Coordinator) RequestTask(ctx context.Context, req *pb.RequestTaskRequest) (*pb.RequestTaskResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if worker, exists := c.workers[req.WorkerId]; exists {
		worker.LastSeen = time.Now()
		worker.Status = "idle"
	}

	allMapsDone := c.allMapTasksCompleted()

	var selectedTask *shared.Task

	for i, task := range c.taskQueue {
		if task.Type == shared.MapTask && task.Status == shared.TaskIdle {
			selectedTask = task
			c.taskQueue = append(c.taskQueue[:i], c.taskQueue[i+1:]...)
			break
		}
	}

	if selectedTask == nil && allMapsDone {
		for i, task := range c.taskQueue {
			if task.Type == shared.ReduceTask && task.Status == shared.TaskIdle {
				selectedTask = task
				c.taskQueue = append(c.taskQueue[:i], c.taskQueue[i+1:]...)
				break
			}
		}
	}

	if selectedTask == nil {
        if len(c.jobs) > 0 && allMapsDone && c.allReduceTasksCompleted() {
            return &pb.RequestTaskResponse{
                HasTask: false,
                Message: "all tasks completed",
            }, nil
        }
        return &pb.RequestTaskResponse{
            HasTask: false,
            Message: "no tasks available right now",
        }, nil
    }

	selectedTask.Status = shared.TaskInProgress
	selectedTask.AssignedWorker = req.WorkerId
	selectedTask.StartTime = time.Now()

	if worker, exists := c.workers[req.WorkerId]; exists {
		worker.Status = "busy"
		worker.CurrentTask = selectedTask.TaskID
	}

	if job, exists := c.jobs[selectedTask.JobID]; exists {
		if job.Status == shared.JobPending {
			job.Status = shared.JobRunning
		}
	}

	shared.LogInfo("COORDINATOR", "assigned task %s (type=%d) to worker %s",
		selectedTask.TaskID, selectedTask.Type, req.WorkerId)

	protoTask := &pb.Task{
		TaskId:          selectedTask.TaskID,
		JobId:           selectedTask.JobID,
		Type:            pb.TaskType(selectedTask.Type),
		Status:          pb.TaskStatus(selectedTask.Status),
		InputFile:       selectedTask.InputFile,
		OutputFile:      selectedTask.OutputFile,
		PartitionNumber: int32(selectedTask.PartitionNumber),
		NumReducers:     int32(selectedTask.NumReducers),
		AssignedWorker:  selectedTask.AssignedWorker,
		RetryCount:      int32(selectedTask.RetryCount),
	}

	return &pb.RequestTaskResponse{
		HasTask: true,
		Task:    protoTask,
		Message: fmt.Sprintf("task %s assigned", selectedTask.TaskID),
	}, nil
}

func (c *Coordinator) ReportTask(ctx context.Context, req *pb.ReportTaskRequest) (*pb.ReportTaskResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	job, exists := c.jobs[req.JobId]
	if !exists {
		return &pb.ReportTaskResponse{
			Acknowledged: false,
			Message:      "job not found",
		}, nil
	}

	var foundTask *shared.Task

	for _, task := range job.MapTasks {
		if task.TaskID == req.TaskId {
			foundTask = task
			break
		}
	}

	if foundTask == nil {
		for _, task := range job.ReduceTasks {
			if task.TaskID == req.TaskId {
				foundTask = task
				break
			}
		}
	}

	if foundTask == nil {
		return &pb.ReportTaskResponse{
			Acknowledged: false,
			Message:      "task not found",
		}, nil
	}

	if foundTask.AssignedWorker != req.WorkerId {
		shared.LogInfo("COORDINATOR", "ignoring late report from worker %s for task %s (reassigned)",
			req.WorkerId, req.TaskId)
		return &pb.ReportTaskResponse{
			Acknowledged: false,
			Message:      "task was reassigned to another worker",
		}, nil
	}

	if req.Status == pb.TaskStatus_COMPLETED {
		foundTask.Status = shared.TaskCompleted
		if len(req.OutputFiles) > 0 {
			foundTask.OutputFile = req.OutputFiles[0]
		}

		shared.LogInfo("COORDINATOR", "task %s completed by worker %s",
			req.TaskId, req.WorkerId)

		c.checkAndUnlockReduceTasks(job)
		c.checkJobCompletion(job)

	} else if req.Status == pb.TaskStatus_FAILED {
		foundTask.RetryCount++
		shared.LogError("COORDINATOR", "task %s failed (attempt %d): %s",
			req.TaskId, foundTask.RetryCount, req.Message)

		if foundTask.RetryCount >= shared.MaxRetries {
			foundTask.Status = shared.TaskFailed
			job.Status = shared.JobFailed
		} else {
			foundTask.Status = shared.TaskIdle
			foundTask.AssignedWorker = ""
			c.taskQueue = append(c.taskQueue, foundTask)
		}
	}

	if worker, exists := c.workers[req.WorkerId]; exists {
		worker.Status = "idle"
		worker.CurrentTask = ""
		worker.LastSeen = time.Now()
	}

	return &pb.ReportTaskResponse{
		Acknowledged: true,
		Message:      "report received",
	}, nil
}

func (c *Coordinator) allMapTasksCompleted() bool {
	if len(c.jobs) == 0 {
		return false
	}
	for _, job := range c.jobs {
		for _, task := range job.MapTasks {
			if task.Status != shared.TaskCompleted {
				return false
			}
		}
	}
	return true
}

func (c *Coordinator) allReduceTasksCompleted() bool {
	if len(c.jobs) == 0 {
		return false
	}
	for _, job := range c.jobs {
		for _, task := range job.ReduceTasks {
			if task.Status != shared.TaskCompleted {
				return false
			}
		}
	}
	return true
}

func (c *Coordinator) checkAndUnlockReduceTasks(job *shared.Job) {
	for _, task := range job.MapTasks {
		if task.Status != shared.TaskCompleted {
			return
		}
	}

	shared.LogInfo("COORDINATOR", "all map tasks complete for job %s, unlocking reduce tasks",
		job.JobID)

	for _, reduceTask := range job.ReduceTasks {
		if reduceTask.Status == shared.TaskIdle {
			c.taskQueue = append(c.taskQueue, reduceTask)
		}
	}
}

func (c *Coordinator) checkJobCompletion(job *shared.Job) {
	for _, task := range job.ReduceTasks {
		if task.Status != shared.TaskCompleted {
			return
		}
	}

	job.Status = shared.JobCompleted
	job.CompletedAt = time.Now()

	shared.LogInfo("COORDINATOR", "job %s completed at %s",
		job.JobID, job.CompletedAt.Format(time.RFC3339))
}

func (c *Coordinator) StartTimeoutChecker() {
	go func() {
		for {
			time.Sleep(10 * time.Second)
			c.checkForTimedOutTasks()
		}
	}()
}

func (c *Coordinator) checkForTimedOutTasks() {
	c.mu.Lock()
	defer c.mu.Unlock()

	now := time.Now()
	timeout := time.Duration(shared.TaskTimeoutSeconds) * time.Second

	for _, job := range c.jobs {
		if job.Status != shared.JobRunning {
			continue
		}

		allTasks := append(job.MapTasks, job.ReduceTasks...)

		for _, task := range allTasks {
			if task.Status != shared.TaskInProgress {
				continue
			}

			if now.Sub(task.StartTime) > timeout {
				shared.LogError("COORDINATOR",
					"task %s timed out (assigned to worker %s), re-queuing",
					task.TaskID, task.AssignedWorker)

				task.RetryCount++

				if task.RetryCount >= shared.MaxRetries {
					task.Status = shared.TaskFailed
					job.Status = shared.JobFailed
				} else {
					task.Status = shared.TaskIdle
					task.AssignedWorker = ""
					c.taskQueue = append(c.taskQueue, task)
				}
			}
		}
	}
}