package broker

import (
	"fmt"
	"testing"
	"time"

	"github.com/Aadithya-J/goMQ/internal/queue"
)

func publish(b *Broker, key, id string) {
	(&PublishCommand{ExchangeName: "default", RoutingKey: key, Message: queue.Message{ID: id, Body: []byte(id)}}).Execute(b)
}

func closeWALs(b *Broker) {
	for _, q := range b.queues {
		q.Close()
	}
}

func TestUnackedMessagesSurviveRestart(t *testing.T) {
	dir := t.TempDir()
	b := NewBroker(dir)
	for _, id := range []string{"m1", "m2", "m3"} {
		publish(b, "orders", id)
	}
	if _, ok := b.queues["orders"].Dequeue("c1", time.Minute); !ok {
		t.Fatal("expected a message")
	}
	if err := b.queues["orders"].Ack("m1"); err != nil {
		t.Fatal(err)
	}
	closeWALs(b)

	b = NewBroker(dir)
	defer closeWALs(b)
	if got := b.queues["orders"].Depth(); got != 2 {
		t.Fatalf("depth after restart = %d, want 2", got)
	}
}

func TestDeadLetterQueueSurvivesRestart(t *testing.T) {
	dir := t.TempDir()
	b := NewBroker(dir)
	publish(b, "orders", "bad")
	closeWALs(b)

	b = NewBroker(dir)
	defer closeWALs(b)
	q := b.queues["orders"]
	for i := 0; i < q.MaxRetries; i++ {
		msg, ok := q.Dequeue("c1", time.Minute)
		if !ok {
			t.Fatalf("attempt %d: no message", i+1)
		}
		q.Nack(msg.ID)
	}
	if got := q.Depth(); got != 0 {
		t.Fatalf("main queue depth = %d, want 0", got)
	}
	if got := b.queues["orders.dlq"].Depth(); got != 1 {
		t.Fatalf("dlq depth = %d, want 1", got)
	}
}

func TestExpiredMessageIsRedelivered(t *testing.T) {
	b := NewBroker(t.TempDir())
	defer closeWALs(b)
	publish(b, "orders", "m1")
	if _, ok := b.queues["orders"].Dequeue("gone", -time.Second); !ok {
		t.Fatal("expected a message")
	}
	ch := make(chan queue.Message, 1)
	(&SubscribeCommand{ConsumerID: "c1", QueueName: "orders", SendCh: ch}).Execute(b)

	b.checkExpired()
	select {
	case msg := <-ch:
		if msg.ID != "m1" {
			t.Fatalf("got %s, want m1", msg.ID)
		}
	default:
		t.Fatal("expired message was not redelivered")
	}
}

// A consumer whose buffer is full never saw the message, so it must not count
// as a failed delivery or lose its place in the queue.
func TestSlowConsumerDoesNotDeadLetter(t *testing.T) {
	b := NewBroker(t.TempDir())
	defer closeWALs(b)
	ch := make(chan queue.Message, 1)
	(&SubscribeCommand{ConsumerID: "slow", QueueName: "orders", SendCh: ch}).Execute(b)
	const n = 20
	for i := 0; i < n; i++ {
		publish(b, "orders", fmt.Sprintf("m%d", i))
	}
	if got := b.queues["orders.dlq"].Depth(); got != 0 {
		t.Fatalf("dlq depth = %d, want 0", got)
	}
	for i := 0; i < n; i++ {
		msg := <-ch
		if want := fmt.Sprintf("m%d", i); msg.ID != want {
			t.Fatalf("got %s, want %s", msg.ID, want)
		}
		(&AckCommand{ConsumerID: "slow", DeliveryID: msg.ID}).Execute(b)
	}
}
