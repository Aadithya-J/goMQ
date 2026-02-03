package broker

import (
	"context"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/Aadithya-J/goMQ/internal/queue"
	"github.com/Aadithya-J/goMQ/internal/storage"
)

type Broker struct {
	mu        sync.RWMutex
	queues    map[string]*queue.Queue
	exchanges map[string]Exchange
	consumers map[string]*Consumer
	cmdCh     chan BrokerCommand
	dataDir   string
}

type Consumer struct {
	consumerId    string
	queueName     string
	sendCh        chan queue.Message
	credit        uint64
	lastHeartbeat time.Time
}

func NewBroker(dataDir string) *Broker {
	if err := os.MkdirAll(dataDir, 0755); err != nil {
		log.Fatalf("Failed to create data directory: %v", err)
	}

	b := &Broker{
		queues:    make(map[string]*queue.Queue),
		exchanges: make(map[string]Exchange),
		consumers: map[string]*Consumer{},
		cmdCh:     make(chan BrokerCommand, 1000),
		dataDir:   dataDir,
	}

	b.exchanges["default"] = &DirectExchange{bindings: make(map[string][]string)}

	b.recover()
	return b
}

func (b *Broker) recover() {
	log.Println("Recovering state from disk...")
	files, err := os.ReadDir(b.dataDir)
	if err != nil {
		log.Printf("Failed to read data dir: %v", err)
		return
	}

	for _, f := range files {
		if filepath.Ext(f.Name()) == ".wal" {
			queueName := f.Name()[:len(f.Name())-4]
			walPath := filepath.Join(b.dataDir, f.Name())

			wal, err := storage.OpenWAL(walPath)
			if err != nil {
				log.Printf("Failed to open WAL for %s: %v", queueName, err)
				continue
			}

			q := queue.NewQueue(queueName, wal)

			if err := q.RestoreFromWAL(); err != nil {
				log.Printf("Failed to restore queue %s: %v", queueName, err)

				wal.Close()
				continue
			}

			b.queues[queueName] = q

			if ex, ok := b.exchanges["default"]; ok {
				if dex, ok := ex.(*DirectExchange); ok {
					dex.Bind(queueName, queueName)
				}
			}
		}
	}
}

func (b *Broker) getQueue(name string) (*queue.Queue, error) {
	b.mu.RLock()
	if q, exists := b.queues[name]; exists {
		b.mu.RUnlock()
		return q, nil
	}
	b.mu.RUnlock()

	b.mu.Lock()
	defer b.mu.Unlock()
	return b.getQueueLocked(name)
}

func (b *Broker) getQueueLocked(name string) (*queue.Queue, error) {
	if q, exists := b.queues[name]; exists {
		return q, nil
	}

	walPath := filepath.Join(b.dataDir, fmt.Sprintf("%s.wal", name))
	wal, err := storage.OpenWAL(walPath)
	if err != nil {
		return nil, err
	}

	q := queue.NewQueue(name, wal)
	b.queues[name] = q

	if !isDLQ(name) {
		dlqName := name + ".dlq"

		dlq, err := b.getQueueLocked(dlqName)
		if err == nil {
			q.SetDLQ(dlq)
		} else {
			log.Printf("Failed to create/get DLQ %s for %s: %v", dlqName, name, err)
		}
	}

	return q, nil
}

func isDLQ(name string) bool {

	return len(name) > 4 && name[len(name)-4:] == ".dlq"
}

func (b *Broker) deliver(queueName string) {
	b.mu.RLock()
	q, exists := b.queues[queueName]
	consumers := make([]*Consumer, 0)
	for _, c := range b.consumers {
		if c.queueName == queueName {
			consumers = append(consumers, c)
		}
	}
	b.mu.RUnlock()

	if !exists {

		return
	}
	if len(consumers) == 0 {

		return
	}

	if len(consumers) == 1 {
		c := consumers[0]
		for {
			msg, ok := q.Dequeue(c.consumerId, 30*time.Second)
			if !ok {
				break
			}
			select {
			case c.sendCh <- msg:

			default:
				q.Nack(msg.ID)
				return
			}
		}
		return
	}

	startIdx := 0
	numConsumers := len(consumers)
	batchSize := 50

	for {

		deliveredAny := false

		for i := 0; i < numConsumers; i++ {
			c := consumers[(startIdx+i)%numConsumers]

			for j := 0; j < batchSize; j++ {
				msg, ok := q.Dequeue(c.consumerId, 30*time.Second)
				if !ok {
					return
				}

				select {
				case c.sendCh <- msg:
					deliveredAny = true

				default:
					q.Nack(msg.ID)

					goto NextConsumer
				}
			}
		NextConsumer:
		}

		if !deliveredAny {

			break
		}

		startIdx = (startIdx + 1) % numConsumers
	}
}

func (b *Broker) checkExpired() {
	for _, q := range b.queues {
		expired := q.GetExpired()
		for _, delivery := range expired {
			q.Nack(delivery.Msg.ID)
		}
	}
}

func (b *Broker) Run(ctx context.Context) {
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():

			return
		case cmd := <-b.cmdCh:
			cmd.Execute(b)
		case <-ticker.C:
			b.checkExpired()
			b.checkCompaction()
		}
	}
}

func (b *Broker) checkCompaction() {
	b.mu.RLock()
	defer b.mu.RUnlock()

	for _, q := range b.queues {
		q.CheckCompaction()
	}
}

func (b *Broker) Publish(exchange, routingKey string, msg queue.Message) {
	b.cmdCh <- &PublishCommand{
		ExchangeName: exchange,
		RoutingKey:   routingKey,
		Message:      msg,
	}
}

func (b *Broker) Subscribe(consumerID, queueName string, sendCh chan queue.Message) {
	b.cmdCh <- &SubscribeCommand{
		ConsumerID: consumerID,
		QueueName:  queueName,
		SendCh:     sendCh,
	}
}

func (b *Broker) Ack(consumerID, deliveryID string) {
	b.cmdCh <- &AckCommand{
		ConsumerID: consumerID,
		DeliveryID: deliveryID,
	}
}

func (b *Broker) Nack(consumerID, deliveryID string) {
	b.cmdCh <- &NackCommand{
		ConsumerID: consumerID,
		DeliveryID: deliveryID,
	}
}

func (b *Broker) RemoveConsumer(consumerID string, sendCh chan queue.Message) {
	b.cmdCh <- &RemoveConsumerCommand{
		ConsumerID: consumerID,
		ConnCh:     sendCh,
	}
}
