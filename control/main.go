package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"sync"
	"time"

	pb "razpravljalnica/proto/razpravljalnica"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/emptypb"
)

var (
	port = flag.String("port", "50050", "Control plane port")
)

type ControlPlaneServer struct {
	pb.UnimplementedControlPlaneServer
	
	mu             sync.RWMutex
	nodes          map[string]*NodeState
	chain          []*pb.NodeInfo
	lastHeartbeat  map[string]time.Time
	
	heartbeatTimeout time.Duration
}

type NodeState struct {
	info      *pb.NodeInfo
	healthy   bool
	lastSeen  time.Time
	joinedAt  time.Time
	synced    bool
}

func NewControlPlaneServer() *ControlPlaneServer {
	return &ControlPlaneServer{
		nodes:            make(map[string]*NodeState),
		chain:            make([]*pb.NodeInfo, 0),
		lastHeartbeat:    make(map[string]time.Time),
		heartbeatTimeout: 10 * time.Second,
	}
}

func (c *ControlPlaneServer) RegisterNode(ctx context.Context, req *pb.RegisterNodeRequest) (*emptypb.Empty, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	
	info := &pb.NodeInfo{
		NodeId:  req.NodeId,
		Address: req.Address,
	}
	
	now := time.Now()
	c.nodes[req.NodeId] = &NodeState{
		info:     info,
		healthy:  true,
		lastSeen: now,
		joinedAt: now,
		synced:   false,
	}
	c.lastHeartbeat[req.NodeId] = now
	
	log.Printf("Node registered: %s at %s", req.NodeId, req.Address)
	
	c.chain = append(c.chain, info)
	
	go c.reconfigureChain()
	
	return &emptypb.Empty{}, nil
}

func (c *ControlPlaneServer) Heartbeat(ctx context.Context, req *pb.HeartbeatRequest) (*emptypb.Empty, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	
	c.lastHeartbeat[req.NodeId] = time.Now()
	
	if node, exists := c.nodes[req.NodeId]; exists {
		node.healthy = true
		node.lastSeen = time.Now()
	}
	
	return &emptypb.Empty{}, nil
}

func (c *ControlPlaneServer) RemoveNode(ctx context.Context, req *pb.RemoveNodeRequest) (*emptypb.Empty, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	
	delete(c.nodes, req.NodeId)
	delete(c.lastHeartbeat, req.NodeId)
	
	newChain := make([]*pb.NodeInfo, 0)
	for _, node := range c.chain {
		if node.NodeId != req.NodeId {
			newChain = append(newChain, node)
		}
	}
	c.chain = newChain
	
	log.Printf("Node removed: %s", req.NodeId)
	
	go c.reconfigureChain()
	
	return &emptypb.Empty{}, nil
}

func (c *ControlPlaneServer) GetClusterState(ctx context.Context, _ *emptypb.Empty) (*pb.GetClusterStateResponse, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	
	if len(c.chain) == 0 {
		return &pb.GetClusterStateResponse{}, nil
	}
	
	return &pb.GetClusterStateResponse{
		Head:  c.chain[0],
		Tail:  c.chain[len(c.chain)-1],
		Chain: c.chain,
	}, nil
}

func (c *ControlPlaneServer) reconfigureChain() {
	c.mu.Lock()
	defer c.mu.Unlock()
	
	if len(c.chain) == 0 {
		return
	}
	
	log.Printf("Reconfiguring chain with %d nodes", len(c.chain))
	
	for i, node := range c.chain {
		var pred, succ *pb.NodeInfo
		
		if i > 0 {
			pred = c.chain[i-1]
		}
		if i < len(c.chain)-1 {
			succ = c.chain[i+1]
		}
		
		isHead := i == 0
		isTail := i == len(c.chain)-1
		
		if i > 0 && c.shouldSync(node.NodeId) {
			log.Printf("Syncing node %s from predecessor %s", node.NodeId, pred.NodeId)
			go c.syncNodeData(pred.Address, node.Address, node.NodeId)
		}
		
		go c.updateNodeChain(node.Address, pred, succ, isHead, isTail)
	}
}

func (c *ControlPlaneServer) shouldSync(nodeID string) bool {
	node, exists := c.nodes[nodeID]
	if !exists {
		return false
	}
	
	return !node.synced
}

func (c *ControlPlaneServer) syncNodeData(fromAddr, toAddr, nodeID string) {
	conn, err := grpc.Dial(fromAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Printf("Failed to connect to source node %s for sync: %v", fromAddr, err)
		return
	}
	defer conn.Close()
	
	client := pb.NewChainReplicationClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	
	snapshot, err := client.SyncData(ctx, &emptypb.Empty{})
	if err != nil {
		log.Printf("Failed to get snapshot from %s: %v", fromAddr, err)
		return
	}
	
	log.Printf("Got snapshot: %d users, %d topics, %d messages from %s", 
		len(snapshot.Users), len(snapshot.Topics), len(snapshot.Messages), fromAddr)
	
	targetConn, err := grpc.Dial(toAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Printf("Failed to connect to target node %s for sync: %v", toAddr, err)
		return
	}
	defer targetConn.Close()
	
	targetClient := pb.NewChainReplicationClient(targetConn)

	seqNum := int64(1)
	
	for _, user := range snapshot.Users {
		req := &pb.ReplicationRequest{
			SequenceNumber: seqNum,
			Op:             pb.OpType_OP_POST,
			Operation: &pb.ReplicationRequest_CreateUser{
				CreateUser: &pb.CreateUserRequest{Name: user.Name},
			},
		}
		
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_, err := targetClient.Replicate(ctx, req)
		cancel()
		
		if err != nil {
			log.Printf("Failed to replicate user %s: %v", user.Name, err)
		}
		seqNum++
	}
	
	for _, topic := range snapshot.Topics {
		req := &pb.ReplicationRequest{
			SequenceNumber: seqNum,
			Op:             pb.OpType_OP_POST,
			Operation: &pb.ReplicationRequest_CreateTopic{
				CreateTopic: &pb.CreateTopicRequest{Name: topic.Name},
			},
		}
		
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_, err := targetClient.Replicate(ctx, req)
		cancel()
		
		if err != nil {
			log.Printf("Failed to replicate topic %s: %v", topic.Name, err)
		}
		seqNum++
	}
	
	for _, msg := range snapshot.Messages {
		req := &pb.ReplicationRequest{
			SequenceNumber: seqNum,
			Op:             pb.OpType_OP_POST,
			Operation: &pb.ReplicationRequest_PostMessage{
				PostMessage: &pb.PostMessageRequest{
					TopicId: msg.TopicId,
					UserId:  msg.UserId,
					Text:    msg.Text,
				},
			},
		}
		
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_, err := targetClient.Replicate(ctx, req)
		cancel()
		
		if err != nil {
			log.Printf("Failed to replicate message: %v", err)
		}
		seqNum++
	}
	
	for _, like := range snapshot.Likes {
		req := &pb.ReplicationRequest{
			SequenceNumber: seqNum,
			Op:             pb.OpType_OP_LIKE,
			Operation: &pb.ReplicationRequest_LikeMessage{
				LikeMessage: &pb.LikeMessageRequest{
					TopicId:   like.TopicId,
					MessageId: like.MessageId,
					UserId:    like.UserId,
				},
			},
		}
		
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_, err := targetClient.Replicate(ctx, req)
		cancel()
		
		if err != nil {
			log.Printf("Failed to replicate like: %v", err)
		}
		seqNum++
	}
	
	c.mu.Lock()
	if node, exists := c.nodes[nodeID]; exists {
		node.synced = true
		log.Printf("Successfully synced node %s with %d operations", nodeID, seqNum-1)
	}
	c.mu.Unlock()
}

func (c *ControlPlaneServer) updateNodeChain(addr string, pred, succ *pb.NodeInfo, isHead, isTail bool) {
	conn, err := grpc.Dial(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Printf("Failed to update node chain: %v", err)
		return
	}
	defer conn.Close()
	
	client := pb.NewChainReplicationClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	
	_, err = client.UpdateChain(ctx, &pb.UpdateChainRequest{
		Predecessor: pred,
		Successor:   succ,
		IsHead:      isHead,
		IsTail:      isTail,
	})
	
	if err != nil {
		log.Printf("Failed to update chain for %s: %v", addr, err)
	} else {
		log.Printf("Updated chain for %s (head=%v, tail=%v)", addr, isHead, isTail)
	}
}

func (c *ControlPlaneServer) startHealthCheck() {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	
	for range ticker.C {
		c.checkNodeHealth()
	}
}

func (c *ControlPlaneServer) checkNodeHealth() {
	c.mu.Lock()
	defer c.mu.Unlock()
	
	now := time.Now()
	failedNodes := make([]string, 0)
	
	for nodeID, lastSeen := range c.lastHeartbeat {
		if now.Sub(lastSeen) > c.heartbeatTimeout {
			log.Printf("Node %s failed (no heartbeat for %v)", nodeID, now.Sub(lastSeen))
			failedNodes = append(failedNodes, nodeID)
		}
	}
	
	if len(failedNodes) > 0 {
		for _, nodeID := range failedNodes {
			delete(c.nodes, nodeID)
			delete(c.lastHeartbeat, nodeID)

			newChain := make([]*pb.NodeInfo, 0)
			for _, node := range c.chain {
				if node.NodeId != nodeID {
					newChain = append(newChain, node)
				}
			}
			c.chain = newChain
		}
		
		go c.reconfigureChain()
	}
}

func main() {
	flag.Parse()
	
	server := NewControlPlaneServer()
	
	lis, err := net.Listen("tcp", fmt.Sprintf(":%s", *port))
	if err != nil {
		log.Fatalf("Failed to listen: %v", err)
	}
	
	grpcServer := grpc.NewServer()
	pb.RegisterControlPlaneServer(grpcServer, server)
	
	go server.startHealthCheck()
	
	log.Printf("Control plane starting on port %s", *port)
	
	if err := grpcServer.Serve(lis); err != nil {
		log.Fatalf("Failed to serve: %v", err)
	}
}