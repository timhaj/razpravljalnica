package main

import (
	"fmt"
	"sync"
	"time"

	pb "razpravljalnica/proto/razpravljalnica"

	"google.golang.org/protobuf/types/known/timestamppb"
)

type Storage struct {
	mu       sync.RWMutex
	users    map[int64]*pb.User
	topics   map[int64]*pb.Topic
	messages map[int64]*pb.Message
	likes    map[string]*pb.Like
	
	nextUserID    int64
	nextTopicID   int64
	nextMessageID int64
	
	messagesByTopic map[int64][]*pb.Message
}

func NewStorage() *Storage {
	return &Storage{
		users:           make(map[int64]*pb.User),
		topics:          make(map[int64]*pb.Topic),
		messages:        make(map[int64]*pb.Message),
		likes:           make(map[string]*pb.Like),
		messagesByTopic: make(map[int64][]*pb.Message),
		nextUserID:      1,
		nextTopicID:     1,
		nextMessageID:   1,
	}
}

func (s *Storage) CreateUser(name string) *pb.User {
	s.mu.Lock()
	defer s.mu.Unlock()
	
	user := &pb.User{
		Id:   s.nextUserID,
		Name: name,
	}
	s.users[user.Id] = user
	s.nextUserID++
	
	return user
}

func (s *Storage) CreateTopic(name string) *pb.Topic {
	s.mu.Lock()
	defer s.mu.Unlock()
	
	topic := &pb.Topic{
		Id:   s.nextTopicID,
		Name: name,
	}
	s.topics[topic.Id] = topic
	s.nextTopicID++
	s.messagesByTopic[topic.Id] = make([]*pb.Message, 0)
	
	return topic
}

func (s *Storage) PostMessage(topicID, userID int64, text string) (*pb.Message, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	
	if _, exists := s.topics[topicID]; !exists {
		return nil, fmt.Errorf("topic not found")
	}
	
	if _, exists := s.users[userID]; !exists {
		return nil, fmt.Errorf("user not found")
	}
	
	msg := &pb.Message{
		Id:        s.nextMessageID,
		TopicId:   topicID,
		UserId:    userID,
		Text:      text,
		CreatedAt: timestamppb.New(time.Now()),
		Likes:     0,
	}
	
	s.messages[msg.Id] = msg
	s.messagesByTopic[topicID] = append(s.messagesByTopic[topicID], msg)
	s.nextMessageID++
	
	return msg, nil
}

func (s *Storage) LikeMessage(topicID, messageID, userID int64) (*pb.Message, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	
	msg, exists := s.messages[messageID]
	if !exists {
		return nil, fmt.Errorf("message not found")
	}
	
	if msg.TopicId != topicID {
		return nil, fmt.Errorf("message not in topic")
	}
	
	likeKey := fmt.Sprintf("%d-%d-%d", topicID, messageID, userID)
	if _, exists := s.likes[likeKey]; exists {
		return msg, nil
	}
	
	like := &pb.Like{
		TopicId:   topicID,
		MessageId: messageID,
		UserId:    userID,
	}
	s.likes[likeKey] = like
	msg.Likes++
	
	return msg, nil
}

func (s *Storage) ListTopics() []*pb.Topic {
	s.mu.RLock()
	defer s.mu.RUnlock()
	
	topics := make([]*pb.Topic, 0, len(s.topics))
	for _, topic := range s.topics {
		topics = append(topics, topic)
	}
	
	return topics
}

func (s *Storage) GetAllUsers() []*pb.User {
	s.mu.RLock()
	defer s.mu.RUnlock()
	
	users := make([]*pb.User, 0, len(s.users))
	for _, user := range s.users {
		users = append(users, user)
	}
	
	return users
}

func (s *Storage) GetMessages(topicID, fromID int64, limit int32) []*pb.Message {
	s.mu.RLock()
	defer s.mu.RUnlock()
	
	messages, exists := s.messagesByTopic[topicID]
	if !exists {
		return []*pb.Message{}
	}
	
	result := make([]*pb.Message, 0)
	for _, msg := range messages {
		if msg.Id >= fromID {
			result = append(result, msg)
			if limit > 0 && len(result) >= int(limit) {
				break
			}
		}
	}
	
	return result
}

func (s *Storage) GetUser(userID int64) *pb.User {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.users[userID]
}

func (s *Storage) GetFullSnapshot() *pb.SyncDataResponse {
	s.mu.RLock()
	defer s.mu.RUnlock()
	
	users := make([]*pb.User, 0, len(s.users))
	for _, u := range s.users {
		users = append(users, u)
	}
	
	topics := make([]*pb.Topic, 0, len(s.topics))
	for _, t := range s.topics {
		topics = append(topics, t)
	}
	
	messages := make([]*pb.Message, 0, len(s.messages))
	for _, m := range s.messages {
		messages = append(messages, m)
	}
	
	likes := make([]*pb.Like, 0, len(s.likes))
	for _, l := range s.likes {
		likes = append(likes, l)
	}
	
	return &pb.SyncDataResponse{
		Users:        users,
		Topics:       topics,
		Messages:     messages,
		Likes:        likes,
		LastSequence: s.nextMessageID - 1,
	}
}

func (s *Storage) LoadSnapshot(snap *pb.SyncDataResponse) {
	s.mu.Lock()
	defer s.mu.Unlock()
	
	s.users = make(map[int64]*pb.User)
	s.topics = make(map[int64]*pb.Topic)
	s.messages = make(map[int64]*pb.Message)
	s.likes = make(map[string]*pb.Like)
	s.messagesByTopic = make(map[int64][]*pb.Message)
	
	for _, u := range snap.Users {
		s.users[u.Id] = u
		if u.Id >= s.nextUserID {
			s.nextUserID = u.Id + 1
		}
	}
	
	for _, t := range snap.Topics {
		s.topics[t.Id] = t
		s.messagesByTopic[t.Id] = make([]*pb.Message, 0)
		if t.Id >= s.nextTopicID {
			s.nextTopicID = t.Id + 1
		}
	}
	
	for _, m := range snap.Messages {
		s.messages[m.Id] = m
		s.messagesByTopic[m.TopicId] = append(s.messagesByTopic[m.TopicId], m)
		if m.Id >= s.nextMessageID {
			s.nextMessageID = m.Id + 1
		}
	}
	
	for _, l := range snap.Likes {
		likeKey := fmt.Sprintf("%d-%d-%d", l.TopicId, l.MessageId, l.UserId)
		s.likes[likeKey] = l
	}
}