package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pb "github.com/777yash/Distributed-MapReduce-Mini-Clone/proto"
	"github.com/777yash/Distributed-MapReduce-Mini-Clone/shared"
)


type MapFunc func(filename string, content string) []shared.KeyValue

type ReduceFunc func(key string, values []string) string

type JobFunctions struct {
	MapFn    MapFunc
	ReduceFn ReduceFunc
}

type Worker struct {
	workerID           string
	coordinatorAddress string
	address            string
	jobRegistry        map[string]JobFunctions
	client             pb.MapReduceServiceClient
	connection         *grpc.ClientConn
}

func NewWorker(workerID string, coordinatorAddress string) *Worker {
	return &Worker{
		workerID:           workerID,
		coordinatorAddress: coordinatorAddress,
		jobRegistry:        make(map[string]JobFunctions),
	}
}

func (w *Worker) RegisterJob(jobType string, mapFn MapFunc, reduceFn ReduceFunc) {
	w.jobRegistry[jobType] = JobFunctions{
		MapFn:    mapFn,
		ReduceFn: reduceFn,
	}
	shared.LogInfo(w.workerID, "registered job type: %s", jobType)
}

func (w *Worker) Connect() error {
	shared.LogInfo(w.workerID, "connecting to coordinator at %s", w.coordinatorAddress)

	conn, err := grpc.Dial(
		w.coordinatorAddress,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		return fmt.Errorf("failed to connect to coordinator at %s: %w",
			w.coordinatorAddress, err)
	}

	w.connection = conn
	w.client = pb.NewMapReduceServiceClient(conn)

	shared.LogInfo(w.workerID, "connected to coordinator successfully")
	return nil
}

func (w *Worker) Disconnect() {
	if w.connection != nil {
		w.connection.Close()
		shared.LogInfo(w.workerID, "disconnected from coordinator")
	}
}

func (w *Worker) Register(address string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	resp, err := w.client.RegisterWorker(ctx, &pb.RegisterWorkerRequest{
		WorkerId: w.workerID,
		Address:  address,
	})
	if err != nil {
		return fmt.Errorf("failed to register worker: %w", err)
	}

	if !resp.Success {
		return fmt.Errorf("coordinator rejected registration: %s", resp.Message)
	}

	w.address = address
	shared.LogInfo(w.workerID, "registered with coordinator: %s", resp.Message)
	return nil
}

func (w *Worker) Run() {
	shared.LogInfo(w.workerID, "starting work loop")

	for {
		task, err := w.requestTask()
		if err != nil {
			shared.LogError(w.workerID, "error requesting task: %v", err)
			time.Sleep(5 * time.Second)
			continue
		}

		if task == nil {
			shared.LogDebug(w.workerID, "no tasks available, waiting...")
			time.Sleep(3 * time.Second)
			continue
		}

		shared.LogInfo(w.workerID, "received task %s of type %v", task.TaskId, task.Type)

		var taskErr error

		switch task.Type {
		case pb.TaskType_MAP:
			taskErr = w.executeMapTask(task)
		case pb.TaskType_REDUCE:
			taskErr = w.executeReduceTask(task)
		default:
			taskErr = fmt.Errorf("unknown task type: %v", task.Type)
		}

		if taskErr != nil {
			shared.LogError(w.workerID, "task %s failed: %v", task.TaskId, taskErr)
			w.reportTask(task, pb.TaskStatus_FAILED, taskErr.Error(), nil)
		} else {
			shared.LogInfo(w.workerID, "task %s completed successfully", task.TaskId)
		}
	}
}

func (w *Worker) requestTask() (*pb.Task, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	resp, err := w.client.RequestTask(ctx, &pb.RequestTaskRequest{
		WorkerId: w.workerID,
		Address:  w.address,
	})
	if err != nil {
		return nil, fmt.Errorf("RequestTask RPC failed: %w", err)
	}

	if !resp.HasTask {
		return nil, nil
	}

	return resp.Task, nil
}

func (w *Worker) executeMapTask(task *pb.Task) error {
	shared.LogInfo(w.workerID, "starting map task %s on file %s",
		task.TaskId, task.InputFile)

	content, err := shared.ReadFile(task.InputFile)
	if err != nil {
		return fmt.Errorf("failed to read input file %s: %w", task.InputFile, err)
	}

	shared.LogInfo(w.workerID, "running map function on %s (%d bytes)",
		task.InputFile, len(content))

	jobFns, ok := w.jobRegistry[task.JobType]
    if !ok {
        return fmt.Errorf("no functions registered for job type: %s", task.JobType)
    }

    kvPairs := jobFns.MapFn(task.InputFile, content)

	shared.LogInfo(w.workerID, "map function produced %d key-value pairs", len(kvPairs))

	partitions := make([][]shared.KeyValue, task.NumReducers)
	for i := range partitions {
		partitions[i] = make([]shared.KeyValue, 0)
	}

	for _, kv := range kvPairs {
		partition := shared.HashKey(kv.Key, int(task.NumReducers))
		partitions[partition] = append(partitions[partition], kv)
	}

	var outputFiles []string

	for partitionNum, pairs := range partitions {
		if len(pairs) == 0 {
			continue
		}

		fileName := shared.IntermediateFileName(
			task.JobId,
			int(task.PartitionNumber),
			partitionNum,
		)

		if err := shared.WriteIntermediateFile(fileName, pairs); err != nil {
			return fmt.Errorf("failed to write intermediate file %s: %w", fileName, err)
		}

		outputFiles = append(outputFiles, fileName)
		shared.LogDebug(w.workerID, "wrote %d pairs to %s", len(pairs), fileName)
	}

	shared.LogInfo(w.workerID, "map task %s complete, wrote %d intermediate files",
		task.TaskId, len(outputFiles))

	w.reportTask(task, pb.TaskStatus_COMPLETED, "success", outputFiles)
	return nil
}

func (w *Worker) executeReduceTask(task *pb.Task) error {
	shared.LogInfo(w.workerID, "starting reduce task %s for partition %d",
		task.TaskId, task.PartitionNumber)

	allPairs, err := w.collectIntermediateFiles(task)
	if err != nil {
		return fmt.Errorf("failed to collect intermediate files: %w", err)
	}

	shared.LogInfo(w.workerID, "collected %d total key-value pairs for partition %d",
		len(allPairs), task.PartitionNumber)

	shared.SortKeyValues(allPairs)

	groups := shared.GroupByKey(allPairs)

    shared.LogInfo(w.workerID, "grouped into %d unique keys", len(groups))

    jobFns, ok := w.jobRegistry[task.JobType]
    if !ok {
        return fmt.Errorf("no functions registered for job type: %s", task.JobType)
    }

    outputFile := shared.OutputFileName(task.JobId, int(task.PartitionNumber))

    if err := w.writeReduceOutput(outputFile, groups, jobFns.ReduceFn); err != nil {
        return fmt.Errorf("failed to write reduce output %s: %w", outputFile, err)
    }

	shared.LogInfo(w.workerID, "reduce task %s complete, output at %s",
		task.TaskId, outputFile)

	w.reportTask(task, pb.TaskStatus_COMPLETED, "success", []string{outputFile})
	return nil
}

func (w *Worker) collectIntermediateFiles(task *pb.Task) ([]shared.KeyValue, error) {
	var allPairs []shared.KeyValue

	pattern := filepath.Join(
		shared.IntermediateDir,
		task.JobId,
		fmt.Sprintf("mr-*-%d.json", task.PartitionNumber),
	)

	matches, err := filepath.Glob(pattern)
	if err != nil {
		return nil, fmt.Errorf("failed to glob intermediate files: %w", err)
	}

	shared.LogInfo(w.workerID, "found %d intermediate files matching pattern %s",
		len(matches), pattern)

	for _, filePath := range matches {
		pairs, err := shared.ReadIntermediateFile(filePath)
		if err != nil {
			return nil, fmt.Errorf("failed to read intermediate file %s: %w", filePath, err)
		}
		allPairs = append(allPairs, pairs...)
		shared.LogDebug(w.workerID, "read %d pairs from %s", len(pairs), filePath)
	}

	return allPairs, nil
}

func (w *Worker) writeReduceOutput(outputFile string, groups map[string][]string, reduceFn ReduceFunc) error {
	dir := filepath.Dir(outputFile)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return fmt.Errorf("failed to create output directory %s: %w", dir, err)
	}

	file, err := os.Create(outputFile)
	if err != nil {
		return fmt.Errorf("failed to create output file %s: %w", outputFile, err)
	}
	defer file.Close()

	for key, values := range groups {
		result := reduceFn(key, values)
		line := fmt.Sprintf("%s\t%s\n", key, result)
		if _, err := file.WriteString(line); err != nil {
			return fmt.Errorf("failed to write to output file: %w", err)
		}
	}

	return nil
}

func (w *Worker) reportTask(task *pb.Task, status pb.TaskStatus, message string, outputFiles []string) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	resp, err := w.client.ReportTask(ctx, &pb.ReportTaskRequest{
		TaskId:      task.TaskId,
		JobId:       task.JobId,
		WorkerId:    w.workerID,
		Status:      status,
		Message:     message,
		OutputFiles: outputFiles,
	})

	if err != nil {
		shared.LogError(w.workerID, "failed to report task %s to coordinator: %v",
			task.TaskId, err)
		return
	}

	if !resp.Acknowledged {
		shared.LogError(w.workerID, "coordinator did not acknowledge task %s: %s",
			task.TaskId, resp.Message)
		return
	}

	shared.LogInfo(w.workerID, "task %s report acknowledged", task.TaskId)
}