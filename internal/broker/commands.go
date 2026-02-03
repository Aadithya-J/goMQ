package broker

import (
	"log"
	"time"

	"github.com/Aadithya-J/goMQ/internal/queue"
)

type BrokerCommand interface {
	Execute(b *Broker)
}

type PublishCommand struct {
	ExchangeName string
	RoutingKey   string
	Message      queue.Message
}

func (p *PublishCommand) Execute(b *Broker) {
	exchange, exists := b.exchanges[p.ExchangeName]
	if !exists {
		return
	}
	queueNames := exchange.Route(p.RoutingKey)

	if len(queueNames) == 0 && p.ExchangeName == "default" {
		q, err := b.getQueue(p.RoutingKey)
		if err != nil {
			log.Printf("Failed to get/create queue %s: %v", p.RoutingKey, err)
			return
		}

		if dex, ok := exchange.(*DirectExchange); ok {
			dex.Bind(p.RoutingKey, p.RoutingKey)
		}
		queueNames = []string{p.RoutingKey}

		if _, ok := b.queues[p.RoutingKey]; !ok {
			b.queues[p.RoutingKey] = q
		}
	}

	for _, queueName := range queueNames {
		q, err := b.getQueue(queueName)
		if err != nil {
			log.Printf("Error getting queue %s: %v", queueName, err)
			continue
		}

		if err := q.Enqueue(p.Message); err != nil {
			log.Printf("Error enqueuing to %s: %v", queueName, err)
			continue
		}

		if depth := q.Depth(); depth > 10000 {

			if depth%1000 == 0 {
				log.Printf("Warning: Queue %s depth high (%d)", queueName, depth)
			}
		}

		b.deliver(queueName)
	}
}

type SubscribeCommand struct {
	ConsumerID string
	QueueName  string
	SendCh     chan queue.Message
}

func (s *SubscribeCommand) Execute(b *Broker) {
	_, err := b.getQueue(s.QueueName)
	if err != nil {
		log.Printf("Failed to setup queue %s for subscribe: %v", s.QueueName, err)
		return
	}

	b.mu.Lock()
	if ex, ok := b.exchanges["default"]; ok {
		if dex, ok := ex.(*DirectExchange); ok {
			dex.Bind(s.QueueName, s.QueueName)
		}
	}

	consumer := &Consumer{
		consumerId:    s.ConsumerID,
		queueName:     s.QueueName,
		sendCh:        s.SendCh,
		credit:        100,
		lastHeartbeat: time.Now(),
	}
	b.consumers[s.ConsumerID] = consumer
	b.mu.Unlock()

	log.Printf("Consumer %s subscribed to %s", s.ConsumerID, s.QueueName)

	b.deliver(s.QueueName)
}

type AckCommand struct {
	ConsumerID string
	DeliveryID string
}

func (a *AckCommand) Execute(b *Broker) {
	consumer, exists := b.consumers[a.ConsumerID]
	if !exists {
		return
	}
	q, exists := b.queues[consumer.queueName]
	if !exists {
		return
	}
	if err := q.Ack(a.DeliveryID); err != nil {
		log.Printf("Error acking %s: %v", a.DeliveryID, err)
	} else {
		b.deliver(consumer.queueName)
	}
}

type NackCommand struct {
	ConsumerID string
	DeliveryID string
}

func (n *NackCommand) Execute(b *Broker) {
	consumer, exists := b.consumers[n.ConsumerID]
	if !exists {
		return
	}
	q, exists := b.queues[consumer.queueName]
	if !exists {
		return
	}

	q.Nack(n.DeliveryID)

	b.deliver(consumer.queueName)
}

type RemoveConsumerCommand struct {
	ConsumerID string
	ConnCh     chan queue.Message
}

func (r *RemoveConsumerCommand) Execute(b *Broker) {
	b.mu.Lock()
	c, ok := b.consumers[r.ConsumerID]
	if ok {
		if c.sendCh == r.ConnCh {
			close(c.sendCh)
			delete(b.consumers, r.ConsumerID)
			b.mu.Unlock()
			log.Printf("Consumer %s removed", r.ConsumerID)

			if q, exists := b.queues[c.queueName]; exists {
				q.RequeueConsumer(r.ConsumerID)
				b.deliver(c.queueName)
			}
		} else {
			b.mu.Unlock()
			log.Printf("Ignored stale RemoveConsumer for %s", r.ConsumerID)
		}
	} else {
		b.mu.Unlock()
	}
}
