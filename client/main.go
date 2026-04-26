package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pb "github.com/777yash/Distributed-MapReduce-Mini-Clone/proto"
	"github.com/777yash/Distributed-MapReduce-Mini-Clone/shared"
)

type Config struct {
	coordinatorAddress string
	inputDirectory     string
	jobType            string
	numReducers        int
	pollInterval       int
}

func parseFlags() Config {
	coordinatorAddress := flag.String(
		"coordinator",
		"localhost:8080",
		"address of the coordinator gRPC server (host:port)",
	)

	inputDirectory := flag.String(
		"input",
		"data/input",
		"directory containing input files to process",
	)

	jobType := flag.String(
		"job-type",
		"wordcount",
		"type of job to run (wordcount or invertedindex)",
	)

	numReducers := flag.Int(
		"reducers",
		3,
		"number of reduce tasks to create",
	)

	pollInterval := flag.Int(
		"poll",
		2,
		"seconds between job status checks",
	)

	flag.Parse()

	return Config{
		coordinatorAddress: *coordinatorAddress,
		inputDirectory:     *inputDirectory,
		jobType:            *jobType,
		numReducers:        *numReducers,
		pollInterval:       *pollInterval,
	}
}

func findInputFiles(directory string) ([]string, error) {
	info, err := os.Stat(directory)
	if err != nil {
		return nil, fmt.Errorf("input directory does not exist: %s", directory)
	}

	if !info.IsDir() {
		return nil, fmt.Errorf("%s is not a directory", directory)
	}

	pattern := filepath.Join(directory, "*.txt")
	matches, err := filepath.Glob(pattern)
	if err != nil {
		return nil, fmt.Errorf("failed to scan directory %s: %w", directory, err)
	}

	if len(matches) == 0 {
		return nil, fmt.Errorf("no .txt files found in directory: %s", directory)
	}

	shared.LogInfo("CLIENT", "found %d input files in %s", len(matches), directory)
	for _, f := range matches {
		shared.LogInfo("CLIENT", "  input file: %s", f)
	}

	return matches, nil
}

func connectToCoordinator(address string) (*grpc.ClientConn, pb.MapReduceServiceClient, error) {
	shared.LogInfo("CLIENT", "connecting to coordinator at %s", address)

	conn, err := grpc.Dial(
		address,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to connect to coordinator: %w", err)
	}

	client := pb.NewMapReduceServiceClient(conn)

	shared.LogInfo("CLIENT", "connected to coordinator successfully")

	return conn, client, nil
}

func submitJob(client pb.MapReduceServiceClient, config Config, inputFiles []string) (string, error) {
	shared.LogInfo("CLIENT", "submitting %s job with %d files and %d reducers",
		config.jobType, len(inputFiles), config.numReducers)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	resp, err := client.SubmitJob(ctx, &pb.SubmitJobRequest{
		InputFiles:  inputFiles,
		NumReducers: int32(config.numReducers),
		JobType:     config.jobType,
	})
	if err != nil {
		return "", fmt.Errorf("failed to submit job: %w", err)
	}

	if !resp.Success {
		return "", fmt.Errorf("coordinator rejected job: %s", resp.Message)
	}

	shared.LogInfo("CLIENT", "job submitted successfully")
	shared.LogInfo("CLIENT", "job ID: %s", resp.JobId)

	return resp.JobId, nil
}

func pollJobStatus(client pb.MapReduceServiceClient, jobID string, pollInterval int) error {
	shared.LogInfo("CLIENT", "polling job status every %d seconds", pollInterval)
	fmt.Println()

	ticker := time.NewTicker(time.Duration(pollInterval) * time.Second)
	defer ticker.Stop()

	for {
		<-ticker.C

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		resp, err := client.GetJobStatus(ctx, &pb.GetJobStatusRequest{
			JobId: jobID,
		})
		cancel()

		if err != nil {
			shared.LogError("CLIENT", "failed to get job status: %v", err)
			continue
		}

		printProgress(resp)

		switch resp.Status {
		case pb.JobStatus_JOB_COMPLETED:
			fmt.Println()
			shared.LogInfo("CLIENT", "job completed successfully")
			printOutputFiles(resp.OutputFiles)
			return nil

		case pb.JobStatus_JOB_FAILED:
			fmt.Println()
			return fmt.Errorf("job failed: %s", resp.Message)

		default:
			continue
		}
	}
}

func printProgress(resp *pb.GetJobStatusResponse) {
	status := "unknown"
	switch resp.Status {
	case pb.JobStatus_PENDING:
		status = "PENDING"
	case pb.JobStatus_RUNNING:
		status = "RUNNING"
	case pb.JobStatus_JOB_COMPLETED:
		status = "COMPLETED"
	case pb.JobStatus_JOB_FAILED:
		status = "FAILED"
	}

	mapProgress := fmt.Sprintf("%d/%d",
		resp.CompletedMapTasks,
		resp.TotalMapTasks,
	)

	reduceProgress := fmt.Sprintf("%d/%d",
		resp.CompletedReduceTasks,
		resp.TotalReduceTasks,
	)

	fmt.Printf("\r  Status: %-10s  Map: %-8s  Reduce: %-8s",
		status,
		mapProgress,
		reduceProgress,
	)
}

func printOutputFiles(outputFiles []string) {
	if len(outputFiles) == 0 {
		shared.LogInfo("CLIENT", "no output files reported")
		return
	}

	fmt.Println()
	fmt.Println("  Output files:")
	for _, f := range outputFiles {
		fmt.Printf("    → %s\n", f)
	}
	fmt.Println()

	shared.LogInfo("CLIENT", "to view results run:")
	for _, f := range outputFiles {
		fmt.Printf("    type %s\n", f)
	}
}

func main() {
	config := parseFlags()

	fmt.Println()
	fmt.Println("  MapReduce Client")
	fmt.Println("  ================")
	fmt.Printf("  Job Type:    %s\n", config.jobType)
	fmt.Printf("  Input Dir:   %s\n", config.inputDirectory)
	fmt.Printf("  Reducers:    %d\n", config.numReducers)
	fmt.Printf("  Coordinator: %s\n", config.coordinatorAddress)
	fmt.Println()

	inputFiles, err := findInputFiles(config.inputDirectory)
	if err != nil {
		shared.LogError("CLIENT", "%v", err)
		os.Exit(1)
	}

	conn, client, err := connectToCoordinator(config.coordinatorAddress)
	if err != nil {
		shared.LogError("CLIENT", "%v", err)
		os.Exit(1)
	}
	defer conn.Close()

	jobID, err := submitJob(client, config, inputFiles)
	if err != nil {
		shared.LogError("CLIENT", "%v", err)
		os.Exit(1)
	}

	fmt.Printf("  Job ID: %s\n", jobID)
	fmt.Println()

	if err := pollJobStatus(client, jobID, config.pollInterval); err != nil {
		shared.LogError("CLIENT", "job failed: %v", err)
		os.Exit(1)
	}

	fmt.Println("  Done!")
	fmt.Println()
}
