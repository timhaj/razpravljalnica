package main

import (
	"context"
	"fmt"
	"io"
	"strconv"
	"strings"
	"sync"
	"time"

	pb "razpravljalnica/proto/razpravljalnica"

	"github.com/gdamore/tcell/v2"
	"github.com/rivo/tview"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/emptypb"
)

type TUIClient struct {
	controlAddr string
	headAddr    string
	tailAddr    string
	currentUser *pb.User
	
	mu sync.RWMutex
	
	app           *tview.Application
	chatView      *tview.TextView
	topicList     *tview.List
	inputField    *tview.InputField
	statusBar     *tview.TextView
	helpView      *tview.TextView
	
	currentTopicID    int64
	subscribedTopics  map[int64]bool
	subscriptionCancel context.CancelFunc
	isSubscribed      bool
	
	userCache map[int64]string
}

func NewTUIClient(controlAddr string) *TUIClient {
	return &TUIClient{
		controlAddr:      controlAddr,
		subscribedTopics: make(map[int64]bool),
		userCache:        make(map[int64]string),
	}
}

func (c *TUIClient) Run() error {
	c.app = tview.NewApplication()
	
	c.createUI()
	c.setupInputHandler()
	
	go func() {
		if err := c.updateClusterState(); err != nil {
			c.logError(fmt.Sprintf("Failed to connect to cluster: %v", err))
		} else {
			c.logInfo(" Povezan na strežnik.")
		}
	}()
	
	go c.startUserCacheRefresh()
	go c.startClusterStateRefresh()

	return c.app.Run()
}

func (c *TUIClient) startClusterStateRefresh() {
	ticker := time.NewTicker(3 * time.Second)
	defer ticker.Stop()
	
	for range ticker.C {
		if err := c.updateClusterState(); err != nil {
			// pass
		}
	}
}

func (c *TUIClient) createUI() {
	c.chatView = tview.NewTextView().
		SetDynamicColors(true).
		SetScrollable(true).
		SetChangedFunc(func() {
			c.app.Draw()
		})
	c.chatView.SetBorder(true).SetTitle(" Sporočila ")
	fmt.Fprintf(c.chatView, "[yellow] Pozdravljen v Razpravljalnici![white]\n\n")
	
	c.topicList = tview.NewList().
		ShowSecondaryText(false)
	c.topicList.SetBorder(true).SetTitle(" Teme ")
	c.topicList.SetSelectedFunc(func(index int, mainText, secondaryText string, shortcut rune) {
		go func() {
			var topicID int64
			
			if strings.Contains(mainText, "Subscriptions") {
				topicID = 0
				c.mu.Lock()
				c.currentTopicID = topicID
				c.mu.Unlock()
				
				c.logInfo("Viewing Subscriptions feed")
				c.updateStatusBar()
				c.showSubscriptionsFeed()
			} else {
				parts := strings.Split(mainText, "]")
				if len(parts) >= 2 {
					idStr := strings.TrimPrefix(parts[0], "[")
					if tid, err := strconv.ParseInt(idStr, 10, 64); err == nil {
						topicID = tid
						c.mu.Lock()
						c.currentTopicID = topicID
						c.mu.Unlock()
						
						c.logInfo(fmt.Sprintf(" Izbrana tema: %d", topicID))
						c.updateStatusBar()
						c.loadTopicMessages(topicID)
					}
				}
			}
			
			c.app.QueueUpdateDraw(func() {
				c.app.SetFocus(c.inputField)
			})
		}()
	})
	
	c.inputField = tview.NewInputField().
		SetLabel("> ").
		SetFieldWidth(0).
		SetFieldBackgroundColor(tcell.ColorBlack)
	c.inputField.SetBorder(true).SetTitle(" Input ")
	c.inputField.SetPlaceholder("Napiši sporočilo ali /ukaz...")
	
	c.statusBar = tview.NewTextView().
		SetDynamicColors(true).
		SetTextAlign(tview.AlignLeft)
	c.statusBar.SetText("[gray]Nisi prijavljen | Nobena tema ni izbrana")
	
	c.helpView = tview.NewTextView().
		SetDynamicColors(true).
		SetScrollable(false)
	c.helpView.SetBorder(true).SetTitle(" Ukazi ")
	c.helpView.SetText(
		"[yellow]Račun:[white]\n" +
		"/register <n>\n\n" +
		"[yellow]Teme:[white]\n" +
		"/newtopic <n>\n" +
		"/topics (refresh)\n" +
		"Tab→Enter: izbere temo\n" +
		"/subscribe: doda naročnino\n" +
		"/unsubscribe: odstrani naročnino\n\n" +
		"[yellow]Sporočila:[white]\n" +
		"<text> - pošlje sporočilo\n" +
		"/like <msg_id>\n" +
		"/refresh\n\n" +
		"[yellow]Naročnine:[white]\n" +
		"Prenos v živo vseh\n" +
		"sporočil iz naročenih tem\n" +
		"[yellow]Ostalo:[white]\n" +
		"/help\n" +
		"/quit\n\n" +
		"[gray]Tab: Zamenjaj fokus\n" +
		"Esc: Main view")
	
	mainContent := tview.NewFlex().SetDirection(tview.FlexRow).
		AddItem(c.chatView, 0, 1, false).
		AddItem(c.inputField, 3, 0, true)
	
	leftPanel := tview.NewFlex().SetDirection(tview.FlexRow).
		AddItem(c.topicList, 0, 1, false)
	
	centerAndRight := tview.NewFlex().SetDirection(tview.FlexColumn).
		AddItem(mainContent, 0, 3, true).
		AddItem(c.helpView, 30, 0, false)
	
	fullLayout := tview.NewFlex().SetDirection(tview.FlexColumn).
		AddItem(leftPanel, 25, 0, false).
		AddItem(centerAndRight, 0, 1, true)
	
	root := tview.NewFlex().SetDirection(tview.FlexRow).
		AddItem(fullLayout, 0, 1, true).
		AddItem(c.statusBar, 1, 0, false)
	
	c.app.SetRoot(root, true).SetFocus(c.inputField)
}

func (c *TUIClient) setupInputHandler() {
	c.inputField.SetInputCapture(func(event *tcell.EventKey) *tcell.EventKey {
		if event.Key() == tcell.KeyEnter {
			text := c.inputField.GetText()
			if text != "" {
				c.inputField.SetText("")
				go c.handleCommand(text)
			}
			return nil
		}
		return event
	})
	
	c.app.SetInputCapture(func(event *tcell.EventKey) *tcell.EventKey {
		switch event.Key() {
		case tcell.KeyTab:
			currentFocus := c.app.GetFocus()
			if currentFocus == c.inputField {
				c.app.SetFocus(c.topicList)
			} else if currentFocus == c.topicList {
				c.app.SetFocus(c.inputField)
			} else {
				c.app.SetFocus(c.inputField)
			}
			return nil
		case tcell.KeyEscape:
			c.app.SetFocus(c.inputField)
			return nil
		case tcell.KeyCtrlC:
			c.app.Stop()
			return nil
		}
		return event
	})
}

func (c *TUIClient) handleCommand(input string) {
	defer func() {
		c.app.QueueUpdateDraw(func() {
			c.app.SetFocus(c.inputField)
		})
	}()
	
	if strings.HasPrefix(input, "/") {
		parts := strings.Fields(input)
		cmd := parts[0]
		
		switch cmd {
		case "/register":
			if len(parts) < 2 {
				c.logError("Pravilna uporaba: /register <name>")
				return
			}
			c.cmdRegister(parts[1])
		
		case "/newtopic", "/topic":
			if len(parts) < 2 {
				c.logError("Pravilna uporaba: /newtopic <name>")
				return
			}
			c.cmdCreateTopic(strings.Join(parts[1:], " "))
		
		case "/topics":
			c.cmdListTopics()
		
		case "/like":
			if len(parts) < 2 {
				c.logError("Pravilna uporaba: /like <message_id>")
				return
			}
			msgID, err := strconv.ParseInt(parts[1], 10, 64)
			if err != nil {
				c.logError("Neveljaven message ID")
				return
			}
			c.mu.RLock()
			topicID := c.currentTopicID
			c.mu.RUnlock()
			if topicID == 0 {
				c.logError("Ne moreš like-at v Subscriptions. Odpri temo in to naredi tam.")
				return
			}
			c.cmdLikeMessage(topicID, msgID)
		
		case "/subscribe":
			c.mu.RLock()
			topicID := c.currentTopicID
			c.mu.RUnlock()
			
			if topicID == 0 {
				c.logError("Si že v Subscriptions! Pojdi v željeno temo in se naroči tam.")
				return
			}
			
			c.cmdSubscribeToTopic(topicID)
		
		case "/unsubscribe":
			c.mu.RLock()
			topicID := c.currentTopicID
			c.mu.RUnlock()
			
			if topicID == 0 {
				c.logError("Izberi željeno temo za odjavo.")
				return
			}
			
			c.cmdUnsubscribeFromTopic(topicID)
		
		case "/refresh":
			c.mu.RLock()
			topicID := c.currentTopicID
			c.mu.RUnlock()
			if topicID == 0 {
				c.showSubscriptionsFeed()
			} else if topicID > 0 {
				c.loadTopicMessages(topicID)
			}
		
		case "/help":
			c.logInfo("Ukazi so v desnem panelu. S pritiskom na Tab zamenjaš fokus.")
		
		case "/quit", "/exit":
			c.app.Stop()
		
		default:
			c.logError(fmt.Sprintf("Neznan ukaz: %s", cmd))
		}
	} else {
		if c.currentUser == nil {
			c.logError("Najprej se registriraj z /register")
			return
		}
		c.mu.RLock()
		topicID := c.currentTopicID
		c.mu.RUnlock()
		if topicID == 0 {
			c.logError("Ne moreš poslati sporočila v Subscriptions. Izberi željeno temo in pošlji sporočilo tam.")
			return
		}
		c.cmdPostMessage(topicID, input)
	}
}

func (c *TUIClient) connectToTail(maxRetries int) (*grpc.ClientConn, pb.MessageBoardClient, error) {
	for attempt := 0; attempt < maxRetries; attempt++ {
		if err := c.updateClusterState(); err != nil {
			c.logError(fmt.Sprintf("Failed to get cluster state (attempt %d/%d)", attempt+1, maxRetries))
			if attempt < maxRetries-1 {
				time.Sleep(500 * time.Millisecond)
				continue
			}
			return nil, nil, fmt.Errorf("failed to get cluster state: %v", err)
		}
		
		c.mu.RLock()
		tailAddr := c.tailAddr
		c.mu.RUnlock()
		
		if tailAddr == "" {
			c.logError(fmt.Sprintf("No tail address available (attempt %d/%d)", attempt+1, maxRetries))
			if attempt < maxRetries-1 {
				time.Sleep(500 * time.Millisecond)
				continue
			}
			return nil, nil, fmt.Errorf("tail address not available")
		}
		
		conn, err := grpc.Dial(tailAddr, 
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithBlock(),
			grpc.WithTimeout(2*time.Second))
		if err != nil {
			c.logError(fmt.Sprintf("Failed to connect to tail %s (attempt %d/%d): %v", 
				tailAddr, attempt+1, maxRetries, err))
			if attempt < maxRetries-1 {
				time.Sleep(500 * time.Millisecond)
				continue
			}
			return nil, nil, fmt.Errorf("failed to connect to tail: %v", err)
		}
		
		client := pb.NewMessageBoardClient(conn)
		return conn, client, nil
	}
	
	return nil, nil, fmt.Errorf("failed to connect to tail after %d attempts", maxRetries)
}

func (c *TUIClient) connectToHead(maxRetries int) (*grpc.ClientConn, pb.MessageBoardClient, error) {
	for attempt := 0; attempt < maxRetries; attempt++ {
		if err := c.updateClusterState(); err != nil {
			c.logError(fmt.Sprintf("Failed to get cluster state (attempt %d/%d)", attempt+1, maxRetries))
			if attempt < maxRetries-1 {
				time.Sleep(500 * time.Millisecond)
				continue
			}
			return nil, nil, fmt.Errorf("failed to get cluster state: %v", err)
		}
		
		c.mu.RLock()
		headAddr := c.headAddr
		c.mu.RUnlock()
		
		if headAddr == "" {
			c.logError(fmt.Sprintf("No head address available (attempt %d/%d)", attempt+1, maxRetries))
			if attempt < maxRetries-1 {
				time.Sleep(500 * time.Millisecond)
				continue
			}
			return nil, nil, fmt.Errorf("head address not available")
		}
		
		conn, err := grpc.Dial(headAddr, 
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithBlock(),
			grpc.WithTimeout(2*time.Second))
		if err != nil {
			c.logError(fmt.Sprintf("Failed to connect to head %s (attempt %d/%d): %v", 
				headAddr, attempt+1, maxRetries, err))
			if attempt < maxRetries-1 {
				time.Sleep(500 * time.Millisecond)
				continue
			}
			return nil, nil, fmt.Errorf("failed to connect to head: %v", err)
		}
		
		client := pb.NewMessageBoardClient(conn)
		return conn, client, nil
	}
	
	return nil, nil, fmt.Errorf("failed to connect to head after %d attempts", maxRetries)
}

func (c *TUIClient) cmdRegister(name string) {
	if err := c.updateClusterState(); err != nil {
		c.logError(fmt.Sprintf("Failed to connect: %v", err))
		return
	}
	
	conn, client, err := c.connectToHead(3)
	if err != nil {
		c.logError(fmt.Sprintf("Connection error: %v", err))
		return
	}
	defer conn.Close()
	
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	
	user, err := client.CreateUser(ctx, &pb.CreateUserRequest{Name: name})
	if err != nil {
		c.logError(fmt.Sprintf("Registration failed: %v", err))
		return
	}
	
	c.currentUser = user
	
	c.mu.Lock()
	c.userCache[user.Id] = user.Name
	c.mu.Unlock()
	
	c.updateStatusBar()
	c.logSuccess(fmt.Sprintf("Prijavljen kot %s (ID: %d)", user.Name, user.Id))
	c.cmdListTopics()
}

func (c *TUIClient) cmdCreateTopic(name string) {
	if c.currentUser == nil {
		c.logError("Najprej se registriraj z /register")
		return
	}
	
	conn, client, err := c.connectToHead(3)
	if err != nil {
		c.logError(fmt.Sprintf("Connection error: %v", err))
		return
	}
	defer conn.Close()
	
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	
	topic, err := client.CreateTopic(ctx, &pb.CreateTopicRequest{Name: name})
	if err != nil {
		c.logError(fmt.Sprintf("Napaka pri ustvarjanju teme: %v", err))
		return
	}
	
	c.logSuccess(fmt.Sprintf("Ustvaril temo: '%s' (ID: %d)", topic.Name, topic.Id))
	c.cmdListTopics()
}

func (c *TUIClient) cmdListTopics() {
	conn, client, err := c.connectToTail(3)
	if err != nil {
		c.logError(fmt.Sprintf("Connection error: %v", err))
		return
	}
	defer conn.Close()
	
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	
	resp, err := client.ListTopics(ctx, &emptypb.Empty{})
	if err != nil {
		c.logError(fmt.Sprintf("Napaka pri izpisu tem: %v", err))
		return
	}
	
	c.app.QueueUpdateDraw(func() {
		c.topicList.Clear()
		
		c.topicList.AddItem("[📬 Subscriptions]", "", 0, nil)
		
		for _, topic := range resp.Topics {
			text := fmt.Sprintf("[%d] %s", topic.Id, topic.Name)
			c.topicList.AddItem(text, "", 0, nil)
		}
	})
	
	c.logInfo(fmt.Sprintf(" Naložil %d tem", len(resp.Topics)))
}

func (c *TUIClient) cmdPostMessage(topicID int64, text string) {
	conn, client, err := c.connectToHead(3)
	if err != nil {
		c.logError(fmt.Sprintf("Connection error: %v", err))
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
		c.logError(fmt.Sprintf("Napaka pri pošiljanju sporočila: %v", err))
		return
	}
	
	c.mu.RLock()
	isSubscribedToTopic := c.subscribedTopics[topicID]
	c.mu.RUnlock()
	
	if !isSubscribedToTopic {
		userName := c.loadUserWithRetry(msg.UserId, 3)
		c.app.QueueUpdateDraw(func() {
			fmt.Fprintf(c.chatView, "[cyan]#%d[white] [gray]%s:[white] %s [yellow] ❤  %d[white]\n", 
				msg.Id, userName, msg.Text, msg.Likes)
			c.chatView.ScrollToEnd()
		})
	}
}

func (c *TUIClient) cmdLikeMessage(topicID, messageID int64) {
	if c.currentUser == nil {
		c.logError("Najprej se registriraj z /register")
		return
	}
	
	conn, client, err := c.connectToHead(3)
	if err != nil {
		c.logError(fmt.Sprintf("Connection error: %v", err))
		return
	}
	defer conn.Close()
	
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	
	_, err = client.LikeMessage(ctx, &pb.LikeMessageRequest{
		TopicId:   topicID,
		MessageId: messageID,
		UserId:    c.currentUser.Id,
	})
	if err != nil {
		c.logError(fmt.Sprintf("Napaka pri všečkanju: %v", err))
		return
	}
	
	c.logSuccess(fmt.Sprintf("Všečkal sporočilo %d", messageID))
}

func (c *TUIClient) cmdSubscribeToTopic(topicID int64) {
	if c.currentUser == nil {
		c.logError("Najprej se registriraj z /register")
		return
	}
	
	c.mu.RLock()
	alreadySubscribed := c.subscribedTopics[topicID]
	wasSubscribed := c.isSubscribed
	c.mu.RUnlock()
	
	if alreadySubscribed {
		c.logError(fmt.Sprintf("Si že naročen na temo %d!", topicID))
		return
	}
	
	c.mu.Lock()
	c.subscribedTopics[topicID] = true
	c.mu.Unlock()
	
	c.logSuccess(fmt.Sprintf(" Naročen na temo %d", topicID))
	c.updateStatusBar()
	
	if wasSubscribed {
		c.stopSubscriptionStream()
	}
	c.startSubscriptionStream()
}

func (c *TUIClient) cmdUnsubscribeFromTopic(topicID int64) {
	c.mu.Lock()
	_, wasSubscribed := c.subscribedTopics[topicID]
	if wasSubscribed {
		delete(c.subscribedTopics, topicID)
	}
	noMoreSubs := len(c.subscribedTopics) == 0
	c.mu.Unlock()
	
	if !wasSubscribed {
		c.logError(fmt.Sprintf("Nisi naročen na temo %d!", topicID))
		return
	}
	
	c.logSuccess(fmt.Sprintf("Odjava naročnine iz teme %d", topicID))
	c.updateStatusBar()
	
	if noMoreSubs {
		c.stopSubscriptionStream()
	} else {
		c.stopSubscriptionStream()
		c.startSubscriptionStream()
	}
}

func (c *TUIClient) startSubscriptionStream() {
	c.mu.RLock()
	topicIDs := make([]int64, 0, len(c.subscribedTopics))
	for tid := range c.subscribedTopics {
		topicIDs = append(topicIDs, tid)
	}
	userID := c.currentUser.Id
	c.mu.RUnlock()
	
	if len(topicIDs) == 0 {
		return
	}
	
	conn, client, err := c.connectToHead(3)
	if err != nil {
		c.logError(fmt.Sprintf("Connection error: %v", err))
		return
	}
	
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	
	subResp, err := client.GetSubscriptionNode(ctx, &pb.SubscriptionNodeRequest{
		UserId:  userID,
		TopicId: topicIDs,
	})
	if err != nil {
		c.logError(fmt.Sprintf("Napaka pri naročevanju: %v", err))
		conn.Close()
		return
	}
	conn.Close()
	
	subConn, err := grpc.Dial(subResp.Node.Address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		c.logError(fmt.Sprintf("Connection error: %v", err))
		return
	}
	
	streamCtx, streamCancel := context.WithCancel(context.Background())
	c.mu.Lock()
	c.subscriptionCancel = streamCancel
	c.mu.Unlock()
	
	subClient := pb.NewMessageBoardClient(subConn)
	stream, err := subClient.SubscribeTopic(streamCtx, &pb.SubscribeTopicRequest{
		TopicId:        topicIDs,
		UserId:         userID,
		FromMessageId:  0,
		SubscribeToken: subResp.SubscribeToken,
	})
	if err != nil {
		c.logError(fmt.Sprintf("Stream failed: %v", err))
		subConn.Close()
		streamCancel()
		return
	}
	
	c.mu.Lock()
	c.isSubscribed = true
	c.mu.Unlock()
	
	c.updateStatusBar()
	
	go func() {
		time.Sleep(300 * time.Millisecond)
		c.loadUsersSync()
	}()
	
	go func() {
		defer subConn.Close()
		defer func() {
			c.mu.Lock()
			c.isSubscribed = false
			c.mu.Unlock()
			c.updateStatusBar()
		}()
		
		for {
			event, err := stream.Recv()
			if err == io.EOF {
				c.logInfo("Subscription ended")
				return
			}
			if err != nil {
				if streamCtx.Err() == context.Canceled {
					return
				}
				c.logError(fmt.Sprintf("Stream error: %v", err))
				return
			}
			
			c.handleEvent(event)
		}
	}()
}

func (c *TUIClient) stopSubscriptionStream() {
	c.mu.Lock()
	if c.subscriptionCancel != nil {
		c.subscriptionCancel()
		c.subscriptionCancel = nil
	}
	c.isSubscribed = false
	c.mu.Unlock()
	
	c.updateStatusBar()
}

func (c *TUIClient) showSubscriptionsFeed() {
	c.app.QueueUpdateDraw(func() {
		c.chatView.Clear()
		
		c.mu.RLock()
		subCount := len(c.subscribedTopics)
		c.mu.RUnlock()
		
		fmt.Fprintf(c.chatView, "[yellow]═══ Subscriptions ═══[white]\n\n")
		
		if subCount == 0 {
			fmt.Fprintf(c.chatView, "[gray]Trenutno še brez naročnin!\n\n")
			fmt.Fprintf(c.chatView, "Da se naročiš:\n")
			fmt.Fprintf(c.chatView, "1. Pritisni Tab da prideš v seznam tem\n")
			fmt.Fprintf(c.chatView, "2. Izberi temo (Enter)\n")
			fmt.Fprintf(c.chatView, "3. Napiši /subscribe\n")
			fmt.Fprintf(c.chatView, "4. Vrni se tukaj za sporočila v živo![white]\n")
		} else {
			fmt.Fprintf(c.chatView, "[green]Naročen na %d tem[white]\n\n", subCount)
			fmt.Fprintf(c.chatView, "[gray]Sporočila se bodo pokazala spodaj...[white]\n\n")
		}
	})
}

func (c *TUIClient) loadTopicMessages(topicID int64) {
	c.loadUsersSync()
	
	conn, client, err := c.connectToTail(3)
	if err != nil {
		c.logError(fmt.Sprintf("Connection error: %v", err))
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
		c.logError(fmt.Sprintf("Napaka pri nalaganju sporočil: %v", err))
		return
	}
	
	c.app.QueueUpdateDraw(func() {
		c.chatView.Clear()
		fmt.Fprintf(c.chatView, "[yellow]═══ Sporočila %d teme ═══[white]\n\n", topicID)
		if len(resp.Messages) == 0 {
			fmt.Fprintf(c.chatView, "[gray]Brez sporočil trenutno. Bodi prvi ki kaj napiše![white]\n")
		} else {
			for _, msg := range resp.Messages {
				userName := c.getUserName(msg.UserId)
				fmt.Fprintf(c.chatView, "[cyan]#%d[white] [gray]%s:[white] %s [yellow] ❤  %d[white]\n", 
					msg.Id, userName, msg.Text, msg.Likes)
			}
		}
	})
}

func (c *TUIClient) handleEvent(event *pb.MessageEvent) {
	switch event.Op {
	case pb.OpType_OP_POST:
		c.mu.RLock()
		isSubscribedToTopic := c.subscribedTopics[event.Message.TopicId]
		currentTopic := c.currentTopicID
		c.mu.RUnlock()
		
		if !isSubscribedToTopic {
			return
		}
		
		userName := c.loadUserWithRetry(event.Message.UserId, 3)
		
		if currentTopic == 0 || currentTopic == event.Message.TopicId {
			c.app.QueueUpdateDraw(func() {
				fmt.Fprintf(c.chatView, "[cyan]#%d[white] [gray]%s:[white] %s [yellow]❤  %d[white]\n", 
					event.Message.Id, userName, event.Message.Text, event.Message.Likes)
				c.chatView.ScrollToEnd()
			})
		}
		
	case pb.OpType_OP_LIKE:
		c.mu.RLock()
		currentTopic := c.currentTopicID
		c.mu.RUnlock()
		
		if currentTopic == 0 || currentTopic == event.Message.TopicId {
			c.app.QueueUpdateDraw(func() {
				c.chatView.ScrollToEnd()
			})
		}
	}
}

func (c *TUIClient) loadUsers() {
	conn, client, err := c.connectToTail(2)
	if err != nil {
		return
	}
	defer conn.Close()
	
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	
	resp, err := client.GetUsers(ctx, &emptypb.Empty{})
	if err != nil {
		return
	}
	
	c.mu.Lock()
	for _, user := range resp.Users {
		c.userCache[user.Id] = user.Name
	}
	c.mu.Unlock()
}

func (c *TUIClient) loadUsersSync() {
	conn, client, err := c.connectToTail(2)
	if err != nil {
		return
	}
	defer conn.Close()
	
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	
	resp, err := client.GetUsers(ctx, &emptypb.Empty{})
	if err != nil {
		return
	}
	
	c.mu.Lock()
	for _, user := range resp.Users {
		c.userCache[user.Id] = user.Name
	}
	c.mu.Unlock()
}

func (c *TUIClient) loadUserWithRetry(userID int64, maxRetries int) string {
	for i := 0; i < maxRetries; i++ {
		c.loadUsersSync()
		
		c.mu.RLock()
		name, exists := c.userCache[userID]
		c.mu.RUnlock()
		
		if exists {
			return name
		}
		
		if i < maxRetries-1 {
			time.Sleep(200 * time.Millisecond)
		}
	}
	
	c.loadUsersSync()
	c.mu.RLock()
	name, exists := c.userCache[userID]
	c.mu.RUnlock()
	
	if exists {
		return name
	}
	
	return fmt.Sprintf("Uporabnik %d", userID)
}

func (c *TUIClient) getUserName(userID int64) string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	
	if name, ok := c.userCache[userID]; ok {
		return name
	}
	return fmt.Sprintf("Uporabnik %d", userID)
}

func (c *TUIClient) logInfo(msg string) {
	c.app.QueueUpdateDraw(func() {
		fmt.Fprintf(c.chatView, "[blue]ℹ %s[white]\n", msg)
		c.chatView.ScrollToEnd()
	})
}

func (c *TUIClient) logSuccess(msg string) {
	c.app.QueueUpdateDraw(func() {
		fmt.Fprintf(c.chatView, "[green]✓ %s[white]\n", msg)
		c.chatView.ScrollToEnd()
	})
}

func (c *TUIClient) logError(msg string) {
	c.app.QueueUpdateDraw(func() {
		fmt.Fprintf(c.chatView, "[red]✗ %s[white]\n", msg)
		c.chatView.ScrollToEnd()
	})
}

func (c *TUIClient) updateStatusBar() {
	c.mu.RLock()
	topicID := c.currentTopicID
	subCount := len(c.subscribedTopics)
	c.mu.RUnlock()
	
	status := ""
	if c.currentUser != nil {
		status = fmt.Sprintf("[green]Uporabnik: %s (ID:%d)[white]", c.currentUser.Name, c.currentUser.Id)
	} else {
		status = "[gray]Nisi prijavljen[white]"
	}
	
	if topicID == 0 {
		status += " | [yellow]Naročnine[white]"
	} else if topicID > 0 {
		status += fmt.Sprintf(" | [cyan]Tema: %d[white]", topicID)
	}
	
	if subCount > 0 {
		status += fmt.Sprintf(" | [green]%d naročnin[white]", subCount)
	}
	
	c.app.QueueUpdateDraw(func() {
		c.statusBar.SetText(status)
	})
}

func (c *TUIClient) updateClusterState() error {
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
	
	c.mu.Lock()
	if state.Head != nil {
		c.headAddr = state.Head.Address
	}
	if state.Tail != nil {
		c.tailAddr = state.Tail.Address
	}
	c.mu.Unlock()
	
	return nil
}

func (c *TUIClient) startUserCacheRefresh() {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	
	for range ticker.C {
		c.mu.RLock()
		tailAddr := c.tailAddr
		c.mu.RUnlock()
		
		if tailAddr != "" {
			c.loadUsers()
		}
	}
}