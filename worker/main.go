package main

import (
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/777yash/Distributed-MapReduce-Mini-Clone/jobs"
	"github.com/777yash/Distributed-MapReduce-Mini-Clone/shared"
)

type Config struct {
	workerID           string
	coordinatorAddress string
	jobType            string
	port               string
}

func parseFlags() Config {
	workerID := flag.String(
		"worker-id",
		"",
		"unique ID for this worker (auto-generated if empty)",
	)

	coordinatorAddress := flag.String(
		"coordinator",
		"localhost:8080",
		"address of the coordinator gRPC server (host:port)",
	)

	jobType := flag.String(
		"job-type",
		"wordcount",
		"type of job this worker handles (wordcount or invertedindex)",
	)

	port := flag.String(
		"port",
		"0",
		"port this worker listens on (0 = not listening, just connecting out)",
	)

	flag.Parse()

	id := *workerID
	if id == "" {
		id = generateWorkerID()
	}

	return Config{
		workerID:           id,
		coordinatorAddress: *coordinatorAddress,
		jobType:            *jobType,
		port:               *port,
	}
}

func generateWorkerID() string {
	hostname, err := os.Hostname()
	if err != nil {
		hostname = "unknown"
	}

	id := shared.GenerateID(fmt.Sprintf("worker-%s", hostname))
	return id
}

func loadJobFunctions(jobType string) (MapFunc, ReduceFunc, error) {
	switch jobType {
	case "wordcount":
		mapFn, reduceFn := jobs.GetWordCountFuncs()
		shared.LogInfo("WORKER", "loaded wordcount job functions")
		return mapFn, reduceFn, nil

	case "invertedindex":
		mapFn, reduceFn := jobs.GetInvertedIndexFuncs()
		shared.LogInfo("WORKER", "loaded invertedindex job functions")
		return mapFn, reduceFn, nil

	default:
		return nil, nil, fmt.Errorf("unknown job type: %s (supported: wordcount, invertedindex)", jobType)
	}
}

func main() {
	config := parseFlags()

	shared.LogInfo(config.workerID, "worker starting up")
	shared.LogInfo(config.workerID, "coordinator address: %s", config.coordinatorAddress)
	shared.LogInfo(config.workerID, "job type: %s", config.jobType)

	mapFn, reduceFn, err := loadJobFunctions(config.jobType)
	if err != nil {
		shared.LogError(config.workerID, "failed to load job functions: %v", err)
		os.Exit(1)
	}

	worker := NewWorker(
		config.workerID,
		config.coordinatorAddress,
		mapFn,
		reduceFn,
	)

	if err := worker.Connect(); err != nil {
		shared.LogError(config.workerID, "failed to connect to coordinator: %v", err)
		os.Exit(1)
	}
	defer worker.Disconnect()

	workerAddress := fmt.Sprintf("%s:%s", getHostname(), config.port)
	if err := worker.Register(workerAddress); err != nil {
		shared.LogError(config.workerID, "failed to register with coordinator: %v", err)
		os.Exit(1)
	}

	done := make(chan struct{})

	go func() {
		worker.Run()
		close(done)
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)

	select {
	case <-quit:
		shared.LogInfo(config.workerID, "received shutdown signal, stopping")
		worker.Disconnect()

	case <-done:
		shared.LogInfo(config.workerID, "work loop finished, all tasks complete")
	}

	shared.LogInfo(config.workerID, "worker %s shut down", config.workerID)
}

func getHostname() string {
	hostname, err := os.Hostname()
	if err != nil {
		return "localhost"
	}
	return hostname
}