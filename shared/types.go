package shared

import "time"

type TaskType int

const (
	MapTask    TaskType = iota
	ReduceTask TaskType = iota
)

type TaskStatus int

const (
	TaskIdle       TaskStatus = iota
	TaskInProgress TaskStatus = iota
	TaskCompleted  TaskStatus = iota
	TaskFailed     TaskStatus = iota
)

type JobStatus int

const (
	JobPending   JobStatus = iota
	JobRunning   JobStatus = iota
	JobCompleted JobStatus = iota
	JobFailed    JobStatus = iota
)

type KeyValue struct {
	Key   string
	Value string
}

type Task struct {
	TaskID          string
	JobID           string
	Type            TaskType
	Status          TaskStatus
	InputFile       string
	OutputFile      string
	PartitionNumber int
	NumReducers     int
	AssignedWorker  string
	StartTime       time.Time
	RetryCount 		int	
	JobType         string 
}

type Job struct{
	JobID           string
    Status          JobStatus
    InputFiles      []string
    OutputDirectory string
    NumMappers      int
    NumReducers     int
    MapTasks        []*Task
    ReduceTasks     []*Task
    SubmittedAt     time.Time
    CompletedAt     time.Time
    JobType         string
    ReduceUnlocked  bool
}


type WorkerInfo struct {
    WorkerID   string
    Address    string
    Status     string
    CurrentTask string
    LastSeen   time.Time
}

const (
    MaxRetries        = 3
    TaskTimeoutSeconds = 30
    IntermediateDir   = "intermediate"
    OutputDir         = "output"
)