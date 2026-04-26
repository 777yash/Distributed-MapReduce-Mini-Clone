package main

import (
	"flag"
	"fmt"
	"net"
	"os"
	"os/signal"
	"syscall"

	"google.golang.org/grpc"

	pb "github.com/777yash/Distributed-MapReduce-Mini-Clone/proto"
	"github.com/777yash/Distributed-MapReduce-Mini-Clone/shared"
)

type Config struct {
	port string
}

func parseFlags() Config {
	port := flag.String(
		"port",
		"8080",
		"port for the coordinator gRPC server to listen on",
	)

	flag.Parse()

	return Config{
		port: *port,
	}
}

func main() {
	config := parseFlags()

	shared.LogInfo("COORDINATOR", "starting coordinator on port %s", config.port)

	coordinator := NewCoordinator()

	coordinator.StartTimeoutChecker()

	shared.LogInfo("COORDINATOR", "timeout checker started")

	address := fmt.Sprintf(":%s", config.port)
	listener, err := net.Listen("tcp", address)
	if err != nil {
		shared.LogError("COORDINATOR", "failed to listen on port %s: %v", config.port, err)
		os.Exit(1)
	}

	shared.LogInfo("COORDINATOR", "listening on %s", address)

	grpcServer := grpc.NewServer(
		grpc.MaxRecvMsgSize(1024*1024*50),
		grpc.MaxSendMsgSize(1024*1024*50),
	)

	pb.RegisterMapReduceServiceServer(grpcServer, coordinator)

	shared.LogInfo("COORDINATOR", "gRPC server created and coordinator registered")

	go func() {
		shared.LogInfo("COORDINATOR", "ready to accept connections")
		if err := grpcServer.Serve(listener); err != nil {
			shared.LogError("COORDINATOR", "gRPC server stopped: %v", err)
			os.Exit(1)
		}
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)

	received := <-quit

	shared.LogInfo("COORDINATOR", "received signal %v, shutting down gracefully", received)

	grpcServer.GracefulStop()

	shared.LogInfo("COORDINATOR", "coordinator shut down complete")
}

