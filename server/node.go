package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"log"
	"sync"
	"time"

	pb "razpravljalnica/proto/razpravljalnica"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type Node struct {
	pb.UnimplementedMessageBoardServer
	pb.UnimplementedChainReplicationServer
	
	nodeID      string
	address     string
	controlAddr string
	
	mu            sync.RWMutex
	isHead        bool
	isTail        bool
	predecessor   *pb.NodeInfo
	successor     *pb.NodeInfo
	
	storage       *Storage
	sequenceNum   int64
	
	subscribers   map[string]*Subscriber
	subMu         sync.RWMutex
	
	tokens        map[string]*SubscriptionToken
	tokenMu       sync.RWMutex
	
	shutdownChan  chan struct{}
}

type Subscriber struct {
	userID    int64
	topicIDs  []int64
	fromSeq   int64
	stream    pb.MessageBoard_SubscribeTopicServer
	active    bool
}

type SubscriptionToken struct {
	userID   int64
	topicIDs []int64
	nodeAddr string
	created  time.Time
}

func NewNode(nodeID, address, controlAddr string) *Node {
	return &Node{
		nodeID:       nodeID,
		address:      address,
		controlAddr:  controlAddr,
		storage:      NewStorage(),
		subscribers:  make(map[string]*Subscriber),
		tokens:       make(map[string]*SubscriptionToken),
		shutdownChan: make(chan struct{}),
	}
}

func (n *Node) CreateUser(ctx context.Context, req *pb.CreateUserRequest) (*pb.User, error) {
	n.mu.Lock()
	if !n.isHead {
		n.mu.Unlock()
		return nil, fmt.Errorf("not head node")
	}
	n.mu.Unlock()
	
	user := n.storage.CreateUser(req.Name)
	
	if err := n.replicateOperation(pb.OpType_OP_POST, &pb.ReplicationRequest{
		SequenceNumber: n.nextSequence(),
		Op:             pb.OpType_OP_POST,
		Operation: &pb.ReplicationRequest_CreateUser{
			CreateUser: req,
		},
		Timestamp: timestamppb.Now(),
	}); err != nil {
		log.Printf("Replication failed: %v", err)
	}
	
	return user, nil
}

func (n *Node) CreateTopic(ctx context.Context, req *pb.CreateTopicRequest) (*pb.Topic, error) {
	n.mu.Lock()
	if !n.isHead {
		n.mu.Unlock()
		return nil, fmt.Errorf("not head node")
	}
	n.mu.Unlock()
	
	topic := n.storage.CreateTopic(req.Name)
	
	if err := n.replicateOperation(pb.OpType_OP_POST, &pb.ReplicationRequest{
		SequenceNumber: n.nextSequence(),
		Op:             pb.OpType_OP_POST,
		Operation: &pb.ReplicationRequest_CreateTopic{
			CreateTopic: req,
		},
		Timestamp: timestamppb.Now(),
	}); err != nil {
		log.Printf("Replication failed: %v", err)
	}
	
	return topic, nil
}

func (n *Node) PostMessage(ctx context.Context, req *pb.PostMessageRequest) (*pb.Message, error) {
	n.mu.Lock()
	if !n.isHead {
		n.mu.Unlock()
		return nil, fmt.Errorf("not head node")
	}
	n.mu.Unlock()
	
	msg, err := n.storage.PostMessage(req.TopicId, req.UserId, req.Text)
	if err != nil {
		return nil, err
	}
	
	seq := n.nextSequence()
	if err := n.replicateOperation(pb.OpType_OP_POST, &pb.ReplicationRequest{
		SequenceNumber: seq,
		Op:             pb.OpType_OP_POST,
		Operation: &pb.ReplicationRequest_PostMessage{
			PostMessage: req,
		},
		Timestamp: timestamppb.Now(),
	}); err != nil {
		log.Printf("Replication failed: %v", err)
	}
	
	go n.notifySubscribers(seq, pb.OpType_OP_POST, msg)
	
	return msg, nil
}

func (n *Node) LikeMessage(ctx context.Context, req *pb.LikeMessageRequest) (*pb.Message, error) {
	n.mu.Lock()
	if !n.isHead {
		n.mu.Unlock()
		return nil, fmt.Errorf("not head node")
	}
	n.mu.Unlock()
	
	msg, err := n.storage.LikeMessage(req.TopicId, req.MessageId, req.UserId)
	if err != nil {
		return nil, err
	}
	
	seq := n.nextSequence()
	if err := n.replicateOperation(pb.OpType_OP_LIKE, &pb.ReplicationRequest{
		SequenceNumber: seq,
		Op:             pb.OpType_OP_LIKE,
		Operation: &pb.ReplicationRequest_LikeMessage{
			LikeMessage: req,
		},
		Timestamp: timestamppb.Now(),
	}); err != nil {
		log.Printf("Replication failed: %v", err)
	}
	
	go n.notifySubscribers(seq, pb.OpType_OP_LIKE, msg)
	
	return msg, nil
}

func (n *Node) ListTopics(ctx context.Context, _ *emptypb.Empty) (*pb.ListTopicsResponse, error) {
	n.mu.RLock()
	if !n.isTail {
		n.mu.RUnlock()
		return nil, fmt.Errorf("not tail node")
	}
	n.mu.RUnlock()
	
	topics := n.storage.ListTopics()
	return &pb.ListTopicsResponse{Topics: topics}, nil
}

func (n *Node) GetUsers(ctx context.Context, _ *emptypb.Empty) (*pb.GetUsersResponse, error) {
	n.mu.RLock()
	if !n.isTail {
		n.mu.RUnlock()
		return nil, fmt.Errorf("not tail node")
	}
	n.mu.RUnlock()
	
	users := n.storage.GetAllUsers()
	return &pb.GetUsersResponse{Users: users}, nil
}

func (n *Node) GetMessages(ctx context.Context, req *pb.GetMessagesRequest) (*pb.GetMessagesResponse, error) {
	n.mu.RLock()
	if !n.isTail {
		n.mu.RUnlock()
		return nil, fmt.Errorf("not tail node")
	}
	n.mu.RUnlock()
	
	messages := n.storage.GetMessages(req.TopicId, req.FromMessageId, req.Limit)
	return &pb.GetMessagesResponse{Messages: messages}, nil
}

func (n *Node) GetSubscriptionNode(ctx context.Context, req *pb.SubscriptionNodeRequest) (*pb.SubscriptionNodeResponse, error) {
	n.mu.Lock()
	if !n.isHead {
		n.mu.Unlock()
		return nil, fmt.Errorf("not head node")
	}
	n.mu.Unlock()
	
	token := generateToken()
	
	nodeAddr := n.selectSubscriptionNode(req.UserId)
	
	n.tokenMu.Lock()
	n.tokens[token] = &SubscriptionToken{
		userID:   req.UserId,
		topicIDs: req.TopicId,
		nodeAddr: nodeAddr,
		created:  time.Now(),
	}
	n.tokenMu.Unlock()
	
	return &pb.SubscriptionNodeResponse{
		SubscribeToken: token,
		Node: &pb.NodeInfo{
			NodeId:  n.nodeID,
			Address: nodeAddr,
		},
	}, nil
}

func (n *Node) SubscribeTopic(req *pb.SubscribeTopicRequest, stream pb.MessageBoard_SubscribeTopicServer) error {
	n.tokenMu.RLock()
	tokenData, exists := n.tokens[req.SubscribeToken]
	n.tokenMu.RUnlock()
	
	if !exists {
		return fmt.Errorf("invalid subscription token")
	}
	
	if tokenData.userID != req.UserId {
		return fmt.Errorf("user ID mismatch")
	}
	
	subID := fmt.Sprintf("%d-%s", req.UserId, generateToken()[:8])
	subscriber := &Subscriber{
		userID:   req.UserId,
		topicIDs: req.TopicId,
		fromSeq:  req.FromMessageId,
		stream:   stream,
		active:   true,
	}
	
	n.subMu.Lock()
	n.subscribers[subID] = subscriber
	n.subMu.Unlock()
	
	log.Printf("Subscriber %s connected for topics %v", subID, req.TopicId)
	
	if req.FromMessageId > 0 {
		for _, topicID := range req.TopicId {
			messages := n.storage.GetMessages(topicID, req.FromMessageId, 1000)
			for _, msg := range messages {
				event := &pb.MessageEvent{
					SequenceNumber: msg.Id,
					Op:             pb.OpType_OP_POST,
					Message:        msg,
					EventAt:        msg.CreatedAt,
				}
				if err := stream.Send(event); err != nil {
					n.removeSubscriber(subID)
					return err
				}
			}
		}
	}
	
	<-stream.Context().Done()
	
	n.removeSubscriber(subID)
	log.Printf("Subscriber %s disconnected", subID)
	
	return nil
}

func (n *Node) Replicate(ctx context.Context, req *pb.ReplicationRequest) (*emptypb.Empty, error) {
	switch op := req.Operation.(type) {
	case *pb.ReplicationRequest_CreateUser:
		n.storage.CreateUser(op.CreateUser.Name)
	case *pb.ReplicationRequest_CreateTopic:
		n.storage.CreateTopic(op.CreateTopic.Name)
	case *pb.ReplicationRequest_PostMessage:
		msg, _ := n.storage.PostMessage(op.PostMessage.TopicId, op.PostMessage.UserId, op.PostMessage.Text)
		go n.notifySubscribers(req.SequenceNumber, req.Op, msg)
	case *pb.ReplicationRequest_LikeMessage:
		msg, _ := n.storage.LikeMessage(op.LikeMessage.TopicId, op.LikeMessage.MessageId, op.LikeMessage.UserId)
		go n.notifySubscribers(req.SequenceNumber, req.Op, msg)
	}
	
	n.mu.Lock()
	if req.SequenceNumber > n.sequenceNum {
		n.sequenceNum = req.SequenceNumber
	}
	n.mu.Unlock()
	
	n.mu.RLock()
	successor := n.successor
	isTail := n.isTail
	n.mu.RUnlock()
	
	if !isTail && successor != nil {
		if err := n.forwardReplication(successor.Address, req); err != nil {
			log.Printf("Failed to forward replication: %v", err)
		}
	}
	
	return &emptypb.Empty{}, nil
}

func (n *Node) UpdateChain(ctx context.Context, req *pb.UpdateChainRequest) (*emptypb.Empty, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	
	n.predecessor = req.Predecessor
	n.successor = req.Successor
	n.isHead = req.IsHead
	n.isTail = req.IsTail
	
	log.Printf("Chain updated: head=%v, tail=%v, pred=%v, succ=%v", 
		n.isHead, n.isTail, 
		formatNodeInfo(n.predecessor), 
		formatNodeInfo(n.successor))
	
	return &emptypb.Empty{}, nil
}

func (n *Node) SyncData(ctx context.Context, _ *emptypb.Empty) (*pb.SyncDataResponse, error) {
	return n.storage.GetFullSnapshot(), nil
}

func (n *Node) nextSequence() int64 {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.sequenceNum++
	return n.sequenceNum
}

func (n *Node) replicateOperation(opType pb.OpType, req *pb.ReplicationRequest) error {
	n.mu.RLock()
	successor := n.successor
	n.mu.RUnlock()
	
	if successor == nil {
		return nil
	}
	
	return n.forwardReplication(successor.Address, req)
}

func (n *Node) forwardReplication(addr string, req *pb.ReplicationRequest) error {
	conn, err := grpc.Dial(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	
	client := pb.NewChainReplicationClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	
	_, err = client.Replicate(ctx, req)
	return err
}

func (n *Node) notifySubscribers(seq int64, opType pb.OpType, msg *pb.Message) {
	n.subMu.RLock()
	defer n.subMu.RUnlock()
	
	for _, sub := range n.subscribers {
		if !sub.active {
			continue
		}
		
		interested := false
		for _, tid := range sub.topicIDs {
			if tid == msg.TopicId {
				interested = true
				break
			}
		}
		
		if !interested {
			continue
		}
		
		event := &pb.MessageEvent{
			SequenceNumber: seq,
			Op:             opType,
			Message:        msg,
			EventAt:        timestamppb.Now(),
		}
		
		if err := sub.stream.Send(event); err != nil {
			log.Printf("Failed to send to subscriber: %v", err)
			sub.active = false
		}
	}
}

func (n *Node) removeSubscriber(subID string) {
	n.subMu.Lock()
	defer n.subMu.Unlock()
	delete(n.subscribers, subID)
}

func (n *Node) selectSubscriptionNode(userID int64) string {
	return n.address
}

func generateToken() string {
	b := make([]byte, 16)
	rand.Read(b)
	return hex.EncodeToString(b)
}

func formatNodeInfo(info *pb.NodeInfo) string {
	if info == nil {
		return "nil"
	}
	return fmt.Sprintf("%s@%s", info.NodeId, info.Address)
}