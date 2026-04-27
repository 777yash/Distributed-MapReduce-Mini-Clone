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

func registerAllJobs(worker *Worker) {
	mapFn, reduceFn := jobs.GetWordCountFuncs()
	worker.RegisterJob("wordcount", mapFn, reduceFn)

	mapFn, reduceFn = jobs.GetInvertedIndexFuncs()
	worker.RegisterJob("invertedindex", mapFn, reduceFn)
}

func main() {
	config := parseFlags()

	shared.LogInfo(config.workerID, "worker starting up")
	shared.LogInfo(config.workerID, "coordinator address: %s", config.coordinatorAddress)

	worker := NewWorker(
        config.workerID,
        config.coordinatorAddress,
    )

    registerAllJobs(worker)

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