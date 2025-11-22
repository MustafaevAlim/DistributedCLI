// cmd/worker/main.go
package main

import (
	"flag"
	"fmt"
	"log"
	"net"

	"google.golang.org/grpc"

	"distributed-cli/pkg/proto/pb"
	"distributed-cli/pkg/worker"
)

func main() {
	port := flag.String("port", "5001", "Worker port")
	id := flag.String("id", "worker-1", "Worker ID")
	flag.Parse()

	lis, err := net.Listen("tcp", fmt.Sprintf(":%s", *port))
	if err != nil {
		log.Fatalf("Failed to listen: %v", err)
	}

	grpcServer := grpc.NewServer()
	worker := worker.NewWorker(*id)
	pb.RegisterWorkerServer(grpcServer, worker)

	log.Printf("Worker %s listening on port %s\n", *id, *port)
	if err := grpcServer.Serve(lis); err != nil {
		log.Fatalf("Failed to serve: %v", err)
	}
}
