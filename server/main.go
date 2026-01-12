package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	pb "razpravljalnica/proto/razpravljalnica"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

var (
	port         = flag.String("port", "50051", "Server port")
	nodeID       = flag.String("id", "", "Node ID")
	controlAddr  = flag.String("control", "localhost:50050", "Control plane address")
)

func main() {
	flag.Parse()

	if *nodeID == "" {
		log.Fatal("Node ID is required")
	}

	address := fmt.Sprintf("localhost:%s", *port)
	
	node := NewNode(*nodeID, address, *controlAddr)
	
	lis, err := net.Listen("tcp", address)
	if err != nil {
		log.Fatalf("Failed to listen: %v", err)
	}

	grpcServer := grpc.NewServer()
	pb.RegisterMessageBoardServer(grpcServer, node)
	pb.RegisterChainReplicationServer(grpcServer, node)

	go node.StartHeartbeat()

	go func() {
		time.Sleep(time.Second)
		if err := node.RegisterWithControlPlane(); err != nil {
			log.Printf("Failed to register: %v", err)
		}
	}()

	log.Printf("Node %s starting on %s", *nodeID, address)

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM)

	go func() {
		<-sigChan
		log.Println("Shutting down...")
		node.Shutdown()
		grpcServer.GracefulStop()
	}()

	if err := grpcServer.Serve(lis); err != nil {
		log.Fatalf("Failed to serve: %v", err)
	}
}

func (n *Node) RegisterWithControlPlane() error {
	conn, err := grpc.Dial(n.controlAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()

	client := pb.NewControlPlaneClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_, err = client.RegisterNode(ctx, &pb.RegisterNodeRequest{
		NodeId:  n.nodeID,
		Address: n.address,
	})
	return err
}

func (n *Node) StartHeartbeat() {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			n.sendHeartbeat()
		case <-n.shutdownChan:
			return
		}
	}
}

func (n *Node) sendHeartbeat() {
	conn, err := grpc.Dial(n.controlAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Printf("Heartbeat failed: %v", err)
		return
	}
	defer conn.Close()

	client := pb.NewControlPlaneClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	_, err = client.Heartbeat(ctx, &pb.HeartbeatRequest{
		NodeId: n.nodeID,
	})
	if err != nil {
		log.Printf("Heartbeat error: %v", err)
	}
}

func (n *Node) Shutdown() {
	close(n.shutdownChan)
}