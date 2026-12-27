package queue

import (
	"log"
	"sync"
	"time"

	"github.com/Aadithya-J/goMQ/internal/storage"
)

type Queue struct {
	mu         sync.Mutex
	Name       string
	messages   []Message
	inFlight   map[string]Delivery
	wal        *storage.WAL
	totalBytes int64
	DLQ        *Queue
	MaxRetries int
}

func NewQueue(name string, wal *storage.WAL) *Queue {
	return &Queue{
		Name:       name,
		messages:   make([]Message, 0),
		inFlight:   make(map[string]Delivery),
		wal:        wal,
		totalBytes: 0,
		MaxRetries: 5,
	}
}

func (q *Queue) SetDLQ(dlq *Queue) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.DLQ = dlq
}

// Close flushes and closes the queue's log.
func (q *Queue) Close() error {
	if q.wal == nil {
		return nil
	}
	return q.wal.Close()
}

func (q *Queue) Enqueue(msg Message) error {
	q.mu.Lock()
	defer q.mu.Unlock()

	if msg.Timestamp == 0 {
		msg.Timestamp = time.Now().UnixNano()
	}

	if q.wal != nil {
		data, err := encodeMessage(msg)
		if err != nil {
			return err
		}
		err = q.wal.Write(storage.Record{
			Type:  storage.RecordTypePublish,
			Key:   msg.ID,
			Value: data,
		})
		if err != nil {
			return err
		}
	}

	q.messages = append(q.messages, msg)
	q.totalBytes += int64(len(msg.Body))
	return nil
}

func (q *Queue) Dequeue(consumerID string, visibility time.Duration) (Message, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()

	if len(q.messages) == 0 {
		return Message{}, false
	}

	msg := q.messages[0]
	q.messages = q.messages[1:]

	msg.DeliveryCount++

	q.inFlight[msg.ID] = Delivery{
		Msg:        msg,
		ConsumerID: consumerID,
		ExpiresAt:  time.Now().Add(visibility),
	}

	return msg, true
}

func (q *Queue) Ack(msgID string) error {
	q.mu.Lock()
	defer q.mu.Unlock()

	if delivery, exists := q.inFlight[msgID]; exists {
		q.totalBytes -= int64(len(delivery.Msg.Body))
		delete(q.inFlight, msgID)
	} else {

		return nil
	}

	if q.wal != nil {
		err := q.wal.Write(storage.Record{
			Type:  storage.RecordTypeAck,
			Key:   msgID,
			Value: nil,
		})
		if err != nil {
			return err
		}
	}

	return nil
}

func (q *Queue) Nack(msgID string) {
	q.mu.Lock()
	defer q.mu.Unlock()

	delivery, exists := q.inFlight[msgID]
	if !exists {
		return
	}

	delete(q.inFlight, msgID)

	if delivery.Msg.DeliveryCount >= q.MaxRetries && q.DLQ != nil {

		msg := delivery.Msg
		q.mu.Unlock()

		if err := q.DLQ.Enqueue(msg); err != nil {

			q.mu.Lock()
			q.messages = append(q.messages, msg)
			return
		}

		q.mu.Lock()
		return
	}

	q.messages = append(q.messages, delivery.Msg)
}

func (q *Queue) RestoreFromWAL() error {
	q.mu.Lock()
	defer q.mu.Unlock()

	if q.wal == nil {
		return nil
	}

	liveMsgs := make(map[string]Message)

	var order []string

	q.totalBytes = 0

	err := q.wal.Replay(func(rec storage.Record) error {
		switch rec.Type {
		case storage.RecordTypePublish:
			msg, err := decodeMessage(rec.Value)
			if err != nil {
				return err
			}
			if _, exists := liveMsgs[msg.ID]; !exists {
				order = append(order, msg.ID)
				q.totalBytes += int64(len(msg.Body))
			}
			liveMsgs[msg.ID] = msg

		case storage.RecordTypeAck:
			if msg, exists := liveMsgs[rec.Key]; exists {
				q.totalBytes -= int64(len(msg.Body))
				delete(liveMsgs, rec.Key)
			}
		}
		return nil
	})

	if err != nil {
		return err
	}

	q.messages = make([]Message, 0, len(liveMsgs))
	for _, id := range order {
		if msg, ok := liveMsgs[id]; ok {
			q.messages = append(q.messages, msg)
		}
	}

	log.Printf("Restored queue %s: %d messages loaded", q.Name, len(q.messages))
	return nil
}

func (q *Queue) RequeueConsumer(consumerID string) {
	q.mu.Lock()
	defer q.mu.Unlock()

	for id, delivery := range q.inFlight {
		if delivery.ConsumerID == consumerID {
			delete(q.inFlight, id)
			q.messages = append(q.messages, delivery.Msg)
		}
	}
}

func (q *Queue) GetExpired() []Delivery {
	q.mu.Lock()
	defer q.mu.Unlock()

	var expired []Delivery
	now := time.Now()

	for _, delivery := range q.inFlight {
		if now.After(delivery.ExpiresAt) {
			expired = append(expired, delivery)
		}
	}
	return expired
}

func (q *Queue) Depth() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.messages)
}

func (q *Queue) CheckCompaction() {
	if q.wal == nil {
		return
	}

	const compactionThreshold = 10 * 1024 * 1024

	size, err := q.wal.Size()
	if err != nil {
		log.Printf("Queue %s: failed to get WAL size: %v", q.Name, err)
		return
	}

	if size > compactionThreshold {
		log.Printf("Queue %s: WAL size %.2f MB exceeds threshold, compacting...", q.Name, float64(size)/(1024*1024))
		start := time.Now()
		if err := q.Compact(); err != nil {
			log.Printf("Queue %s: Compaction failed: %v", q.Name, err)
		} else {
			duration := time.Since(start)
			newSize, _ := q.wal.Size()
			log.Printf("Queue %s: Compaction completed in %v. New size: %.2f MB", q.Name, duration, float64(newSize)/(1024*1024))
		}
	}
}

func (q *Queue) Compact() error {
	q.mu.Lock()
	defer q.mu.Unlock()

	if q.wal == nil {
		return nil
	}

	capacity := len(q.messages) + len(q.inFlight)
	snapshot := make([]storage.Record, 0, capacity)

	for _, delivery := range q.inFlight {
		data, err := encodeMessage(delivery.Msg)
		if err != nil {
			return err
		}
		snapshot = append(snapshot, storage.Record{
			Type:      storage.RecordTypePublish,
			Timestamp: delivery.Msg.Timestamp,
			Key:       delivery.Msg.ID,
			Value:     data,
		})
	}

	for _, msg := range q.messages {
		data, err := encodeMessage(msg)
		if err != nil {
			return err
		}
		snapshot = append(snapshot, storage.Record{
			Type:      storage.RecordTypePublish,
			Timestamp: msg.Timestamp,
			Key:       msg.ID,
			Value:     data,
		})
	}

	return q.wal.Compact(snapshot)
}
