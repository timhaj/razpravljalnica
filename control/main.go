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
	port   = flag.String("port", "50050", "Control plane port")
	useGUI = flag.Bool("gui", true, "Use GUI interface (default: true, use -gui=false for headless)")
)

type ControlPlaneServer struct {
	pb.UnimplementedControlPlaneServer
	
	mu             sync.RWMutex
	nodes          map[string]*NodeState
	chain          []*pb.NodeInfo
	lastHeartbeat  map[string]time.Time
	
	heartbeatTimeout time.Duration
	
	gui            *ControlGUI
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

func (c *ControlPlaneServer) SetGUI(gui *ControlGUI) {
	c.gui = gui
}

func (c *ControlPlaneServer) logEvent(format string, args ...interface{}) {
	msg := fmt.Sprintf(format, args...)
	if c.gui != nil {
		c.gui.logEvent(msg)
	} else {
		log.Print(msg)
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
	
	c.logEvent("[green]✓[white] Node registered: [cyan]%s[white] at [gray]%s[white]", req.NodeId, req.Address)
	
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
	
	c.logEvent("[yellow]⚠[white] Node removed: [cyan]%s[white]", req.NodeId)
	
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
	
	c.logEvent("[blue]⚙[white]  Reconfiguring chain with [yellow]%d[white] nodes", len(c.chain))
	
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
			c.logEvent("[cyan]⇄[white] Syncing [cyan]%s[white] from [cyan]%s[white]", node.NodeId, pred.NodeId)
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
		c.logEvent("[red]✗[white] Failed to connect to source node [gray]%s[white] for sync: %v", fromAddr, err)
		return
	}
	defer conn.Close()
	
	client := pb.NewChainReplicationClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	
	snapshot, err := client.SyncData(ctx, &emptypb.Empty{})
	if err != nil {
		c.logEvent("[red]✗[white] Failed to get snapshot from [gray]%s[white]: %v", fromAddr, err)
		return
	}
	
	c.logEvent("[cyan]ℹ[white] Snapshot: [yellow]%d[white] users, [yellow]%d[white] topics, [yellow]%d[white] messages from [gray]%s[white]", 
		len(snapshot.Users), len(snapshot.Topics), len(snapshot.Messages), fromAddr)
	
	targetConn, err := grpc.Dial(toAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		c.logEvent("[red]✗[white] Failed to connect to target node [gray]%s[white] for sync: %v", toAddr, err)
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
			c.logEvent("[red]✗[white] Failed to replicate user [cyan]%s[white]: %v", user.Name, err)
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
			c.logEvent("[red]✗[white] Failed to replicate topic [cyan]%s[white]: %v", topic.Name, err)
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
			c.logEvent("[red]✗[white] Failed to replicate message: %v", err)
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
			c.logEvent("[red]✗[white] Failed to replicate like: %v", err)
		}
		seqNum++
	}
	
	c.mu.Lock()
	if node, exists := c.nodes[nodeID]; exists {
		node.synced = true
		c.logEvent("[green]✓[white] Successfully synced node [cyan]%s[white] with [yellow]%d[white] operations", nodeID, seqNum-1)
	}
	c.mu.Unlock()
}

func (c *ControlPlaneServer) updateNodeChain(addr string, pred, succ *pb.NodeInfo, isHead, isTail bool) {
	conn, err := grpc.Dial(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		c.logEvent("[red]✗[white] Failed to update node chain: %v", err)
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
		c.logEvent("[red]✗[white] Failed to update chain for [gray]%s[white]: %v", addr, err)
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
			c.logEvent("[red]✗[white] Node [cyan]%s[white] failed (no heartbeat for [yellow]%v[white])", nodeID, now.Sub(lastSeen))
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
	
	if *useGUI {
		log.SetOutput(nil)

		gui := NewControlGUI(server)
		server.SetGUI(gui)

		go func() {
			time.Sleep(500 * time.Millisecond)

			lis, err := net.Listen("tcp", fmt.Sprintf(":%s", *port))
			if err != nil {
				panic(err)
			}

			grpcServer := grpc.NewServer()
			pb.RegisterControlPlaneServer(grpcServer, server)

			go server.startHealthCheck()

			gui.Start()
			server.logEvent("[green]✓[white] Control plane started on port [cyan]%s[white]", *port)

			if err := grpcServer.Serve(lis); err != nil {
				panic(err)
			}
		}()

		if err := gui.Run(); err != nil {
			log.Fatalf("Failed to start GUI: %v", err)
		}
	} else {
		lis, err := net.Listen("tcp", fmt.Sprintf(":%s", *port))
		if err != nil {
			log.Fatalf("Failed to listen: %v", err)
		}
		
		grpcServer := grpc.NewServer()
		pb.RegisterControlPlaneServer(grpcServer, server)
		
		go server.startHealthCheck()
		
		log.Printf("Control plane starting on port %s (headless mode)", *port)
		
		if err := grpcServer.Serve(lis); err != nil {
			log.Fatalf("Failed to serve: %v", err)
		}
	}
}