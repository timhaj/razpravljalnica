package main

import (
	"bufio"
	"context"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"strconv"
	"strings"
	"time"

	pb "razpravljalnica/proto/razpravljalnica"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/emptypb"
)

var (
	controlAddr = flag.String("control", "localhost:50050", "Control plane address")
	useTUI      = flag.Bool("tui", true, "Use TUI interface (default: true, use -tui=false for CLI)")
)

type Client struct {
	controlAddr       string
	headAddr          string
	tailAddr          string
	currentUser       *pb.User
	scanner           *bufio.Scanner
	subscriptionCancel context.CancelFunc
	isSubscribed      bool
}

func NewClient(controlAddr string) *Client {
	return &Client{
		controlAddr:  controlAddr,
		scanner:      bufio.NewScanner(os.Stdin),
		isSubscribed: false,
	}
}

func (c *Client) updateClusterState() error {
	conn, err := grpc.Dial(c.controlAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()

	client := pb.NewControlPlaneClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	state, err := client.GetClusterState(ctx, &emptypb.Empty{})
	if err != nil {
		return err
	}

	if state.Head != nil {
		c.headAddr = state.Head.Address
	}
	if state.Tail != nil {
		c.tailAddr = state.Tail.Address
	}

	return nil
}

func (c *Client) connectToHead() (*grpc.ClientConn, pb.MessageBoardClient, error) {
	if err := c.updateClusterState(); err != nil {
		return nil, nil, err
	}

	conn, err := grpc.Dial(c.headAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, nil, err
	}

	return conn, pb.NewMessageBoardClient(conn), nil
}

func (c *Client) connectToTail() (*grpc.ClientConn, pb.MessageBoardClient, error) {
	if err := c.updateClusterState(); err != nil {
		return nil, nil, err
	}

	conn, err := grpc.Dial(c.tailAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, nil, err
	}

	return conn, pb.NewMessageBoardClient(conn), nil
}

func (c *Client) run() {
	fmt.Println("=== Razpravljalnica Client ===")
	fmt.Println("Commands:")
	fmt.Println("  1. register <name>       - Register as a new user")
	fmt.Println("  2. topic <name>          - Create a new topic")
	fmt.Println("  3. post <topic_id> <msg> - Post a message")
	fmt.Println("  4. like <topic_id> <msg_id> - Like a message")
	fmt.Println("  5. topics                - List all topics")
	fmt.Println("  6. messages <topic_id>   - Get messages in a topic")
	fmt.Println("  7. subscribe <topic_ids> - Subscribe to topics (comma-separated)")
	fmt.Println("  8. quit                  - Exit")
	fmt.Println()

	for {
		fmt.Print("> ")
		if !c.scanner.Scan() {
			break
		}

		line := strings.TrimSpace(c.scanner.Text())
		if line == "" {
			continue
		}

		parts := strings.Fields(line)
		if len(parts) == 0 {
			continue
		}

		cmd := parts[0]

		switch cmd {
		case "register":
			if len(parts) < 2 {
				fmt.Println("Usage: register <name>")
				continue
			}
			c.cmdRegister(parts[1])

		case "topic":
			if len(parts) < 2 {
				fmt.Println("Usage: topic <name>")
				continue
			}
			c.cmdCreateTopic(parts[1])

		case "post":
			if len(parts) < 3 {
				fmt.Println("Usage: post <topic_id> <message>")
				continue
			}
			topicID, err := strconv.ParseInt(parts[1], 10, 64)
			if err != nil {
				fmt.Println("Invalid topic ID")
				continue
			}
			message := strings.Join(parts[2:], " ")
			c.cmdPostMessage(topicID, message)

		case "like":
			if len(parts) < 3 {
				fmt.Println("Usage: like <topic_id> <message_id>")
				continue
			}
			topicID, err := strconv.ParseInt(parts[1], 10, 64)
			if err != nil {
				fmt.Println("Invalid topic ID")
				continue
			}
			msgID, err := strconv.ParseInt(parts[2], 10, 64)
			if err != nil {
				fmt.Println("Invalid message ID")
				continue
			}
			c.cmdLikeMessage(topicID, msgID)

		case "topics":
			c.cmdListTopics()

		case "messages":
			if len(parts) < 2 {
				fmt.Println("Usage: messages <topic_id>")
				continue
			}
			topicID, err := strconv.ParseInt(parts[1], 10, 64)
			if err != nil {
				fmt.Println("Invalid topic ID")
				continue
			}
			c.cmdGetMessages(topicID)

		case "subscribe":
			if len(parts) < 2 {
				fmt.Println("Usage: subscribe <topic_id1,topic_id2,...>")
				continue
			}
			topicIDsStr := strings.Split(parts[1], ",")
			topicIDs := make([]int64, 0)
			for _, idStr := range topicIDsStr {
				id, err := strconv.ParseInt(strings.TrimSpace(idStr), 10, 64)
				if err != nil {
					fmt.Printf("Invalid topic ID: %s\n", idStr)
					continue
				}
				topicIDs = append(topicIDs, id)
			}
			c.cmdSubscribe(topicIDs)

		case "unsubscribe":
			c.cmdUnsubscribe()

		case "quit", "exit":
			fmt.Println("Goodbye!")
			return

		default:
			fmt.Println("Unknown command. Type 'help' for commands.")
		}
	}
}

func (c *Client) cmdRegister(name string) {
	conn, client, err := c.connectToHead()
	if err != nil {
		fmt.Printf("Error: %v\n", err)
		return
	}
	defer conn.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	user, err := client.CreateUser(ctx, &pb.CreateUserRequest{Name: name})
	if err != nil {
		fmt.Printf("Error: %v\n", err)
		return
	}

	c.currentUser = user
	fmt.Printf("Registered as %s (ID: %d)\n", user.Name, user.Id)
}

func (c *Client) cmdCreateTopic(name string) {
	if c.currentUser == nil {
		fmt.Println("Please register first")
		return
	}

	conn, client, err := c.connectToHead()
	if err != nil {
		fmt.Printf("Error: %v\n", err)
		return
	}
	defer conn.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	topic, err := client.CreateTopic(ctx, &pb.CreateTopicRequest{Name: name})
	if err != nil {
		fmt.Printf("Error: %v\n", err)
		return
	}

	fmt.Printf("Created topic '%s' (ID: %d)\n", topic.Name, topic.Id)
}

func (c *Client) cmdPostMessage(topicID int64, text string) {
	if c.currentUser == nil {
		fmt.Println("Please register first")
		return
	}

	conn, client, err := c.connectToHead()
	if err != nil {
		fmt.Printf("Error: %v\n", err)
		return
	}
	defer conn.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	msg, err := client.PostMessage(ctx, &pb.PostMessageRequest{
		TopicId: topicID,
		UserId:  c.currentUser.Id,
		Text:    text,
	})
	if err != nil {
		fmt.Printf("Error: %v\n", err)
		return
	}

	fmt.Printf("Posted message (ID: %d)\n", msg.Id)
}

func (c *Client) cmdLikeMessage(topicID, messageID int64) {
	if c.currentUser == nil {
		fmt.Println("Please register first")
		return
	}

	conn, client, err := c.connectToHead()
	if err != nil {
		fmt.Printf("Error: %v\n", err)
		return
	}
	defer conn.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	msg, err := client.LikeMessage(ctx, &pb.LikeMessageRequest{
		TopicId:   topicID,
		MessageId: messageID,
		UserId:    c.currentUser.Id,
	})
	if err != nil {
		fmt.Printf("Error: %v\n", err)
		return
	}

	fmt.Printf("Liked! Message now has %d likes\n", msg.Likes)
}

func (c *Client) cmdListTopics() {
	conn, client, err := c.connectToTail()
	if err != nil {
		fmt.Printf("Error: %v\n", err)
		return
	}
	defer conn.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	resp, err := client.ListTopics(ctx, &emptypb.Empty{})
	if err != nil {
		fmt.Printf("Error: %v\n", err)
		return
	}

	fmt.Println("\nTopics:")
	for _, topic := range resp.Topics {
		fmt.Printf("  [%d] %s\n", topic.Id, topic.Name)
	}
	fmt.Println()
}

func (c *Client) cmdGetMessages(topicID int64) {
	conn, client, err := c.connectToTail()
	if err != nil {
		fmt.Printf("Error: %v\n", err)
		return
	}
	defer conn.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	resp, err := client.GetMessages(ctx, &pb.GetMessagesRequest{
		TopicId:       topicID,
		FromMessageId: 0,
		Limit:         100,
	})
	if err != nil {
		fmt.Printf("Error: %v\n", err)
		return
	}

	fmt.Printf("\nMessages in topic %d:\n", topicID)
	for _, msg := range resp.Messages {
		fmt.Printf("  [%d] User %d: %s (👍 %d)\n", msg.Id, msg.UserId, msg.Text, msg.Likes)
	}
	fmt.Println()
}

func (c *Client) cmdSubscribe(topicIDs []int64) {
	if c.currentUser == nil {
		fmt.Println("Please register first")
		return
	}

	if c.isSubscribed {
		fmt.Println("Already subscribed. Use 'unsubscribe' first.")
		return
	}

	conn, client, err := c.connectToHead()
	if err != nil {
		fmt.Printf("Error: %v\n", err)
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	subResp, err := client.GetSubscriptionNode(ctx, &pb.SubscriptionNodeRequest{
		UserId:  c.currentUser.Id,
		TopicId: topicIDs,
	})
	if err != nil {
		fmt.Printf("Error: %v\n", err)
		conn.Close()
		return
	}
	conn.Close()

	subConn, err := grpc.Dial(subResp.Node.Address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		fmt.Printf("Error: %v\n", err)
		return
	}

	subClient := pb.NewMessageBoardClient(subConn)

	streamCtx, streamCancel := context.WithCancel(context.Background())
	c.subscriptionCancel = streamCancel

	stream, err := subClient.SubscribeTopic(streamCtx, &pb.SubscribeTopicRequest{
		TopicId:        topicIDs,
		UserId:         c.currentUser.Id,
		FromMessageId:  0,
		SubscribeToken: subResp.SubscribeToken,
	})
	if err != nil {
		fmt.Printf("Error: %v\n", err)
		subConn.Close()
		streamCancel()
		return
	}

	c.isSubscribed = true
	fmt.Printf("✓ Subscribed to topics %v (running in background)\n", topicIDs)
	fmt.Println("  You can continue using other commands!")
	fmt.Println("  Type 'unsubscribe' to stop receiving events")

	go func() {
		defer subConn.Close()
		defer func() {
			c.isSubscribed = false
		}()

		for {
			event, err := stream.Recv()
			if err == io.EOF {
				fmt.Println("\n[Subscription ended]")
				return
			}
			if err != nil {
				if streamCtx.Err() == context.Canceled {
					fmt.Println("\n[Unsubscribed]")
					return
				}
				fmt.Printf("\n[Stream error: %v]\n", err)
				return
			}

			switch event.Op {
			case pb.OpType_OP_POST:
				fmt.Printf("\n🔔 [NEW MESSAGE] Topic %d - User %d: %s\n", 
					event.Message.TopicId, event.Message.UserId, event.Message.Text)
			case pb.OpType_OP_LIKE:
				fmt.Printf("\n👍 [LIKED] Message %d now has %d likes\n", 
					event.Message.Id, event.Message.Likes)
			}
			
			if c.isSubscribed {
				fmt.Print("[SUBSCRIBED] > ")
			} else {
				fmt.Print("> ")
			}
		}
	}()
}

func (c *Client) cmdUnsubscribe() {
	if !c.isSubscribed {
		fmt.Println("Not subscribed to any topics")
		return
	}

	if c.subscriptionCancel != nil {
		c.subscriptionCancel()
		c.subscriptionCancel = nil
	}
	
	c.isSubscribed = false
	fmt.Println("Unsubscribed from topics")
}

func main() {
	flag.Parse()

	if *useTUI {
		tuiClient := NewTUIClient(*controlAddr)
		if err := tuiClient.Run(); err != nil {
			log.Fatalf("TUI error: %v", err)
		}
	} else {
		client := NewClient(*controlAddr)
		client.run()
	}
}