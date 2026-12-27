package server

import (
	"bufio"
	"fmt"
	"io"
	"log"
	"net"
	"strings"
	"sync/atomic"
	"time"

	"github.com/Aadithya-J/goMQ/internal/queue"
	"github.com/Aadithya-J/goMQ/internal/wire"
)

// The start time keeps IDs unique across restarts and the counter keeps them
// unique within a run. The clock alone repeats when publishes arrive quickly.
var (
	startedAt = time.Now().UnixNano()
	messageN  atomic.Uint64
)

func nextMessageID() string {
	return fmt.Sprintf("msg-%d-%d", startedAt, messageN.Add(1))
}

func (s *Server) handleConnection(conn net.Conn) {
	reader := bufio.NewReader(conn)
	sendCh := make(chan queue.Message, 100)
	var clientID string

	defer func() {
		conn.Close()
		if clientID != "" {
			s.broker.RemoveConsumer(clientID, sendCh)
		}
	}()

	go s.writeLoop(conn, sendCh)

	for {
		frameData, err := wire.ReadFrame(reader)
		if err != nil {
			if err != io.EOF {
				log.Printf("Read error: %v", err)
			}
			return
		}

		cmdStr := string(frameData)
		parts := strings.SplitN(cmdStr, " ", 2)
		verb := parts[0]

		switch verb {
		case "CONNECT":
			if len(parts) > 1 {
				clientID = strings.TrimSpace(parts[1])
				log.Printf("Client identified as %s", clientID)
			}
		case "PUBLISH":
			s.handlePublish(cmdStr)
		case "SUBSCRIBE":
			if len(parts) < 2 {
				continue
			}
			queueName := strings.TrimSpace(parts[1])
			if clientID == "" {
				clientID = conn.RemoteAddr().String()
			}
			s.broker.Subscribe(clientID, queueName, sendCh)
		case "ACK":
			if len(parts) < 2 {
				continue
			}
			msgID := strings.TrimSpace(parts[1])
			if clientID != "" {
				s.broker.Ack(clientID, msgID)
			}
		default:
			log.Printf("Unknown command: %s", verb)
		}
	}
}

func (s *Server) writeLoop(conn net.Conn, sendCh chan queue.Message) {

	w := bufio.NewWriterSize(conn, 4096)

	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case msg, ok := <-sendCh:
			if !ok {
				return
			}
			payload := fmt.Sprintf("DELIVER %s %s", msg.ID, string(msg.Body))
			if err := wire.WriteFrame(w, []byte(payload)); err != nil {
				conn.Close()
				return
			}

			if len(sendCh) == 0 {
				w.Flush()
			}
		case <-ticker.C:
			w.Flush()
		}
	}
}

func (s *Server) handlePublish(cmdStr string) {
	rest := strings.TrimPrefix(cmdStr, "PUBLISH")
	rest = strings.TrimSpace(rest)

	msgParts := strings.SplitN(rest, " ", 3)
	if len(msgParts) < 3 {
		log.Printf("Invalid PUBLISH args. Got: %v", msgParts)
		return
	}

	exch := strings.TrimSpace(msgParts[0])
	key := strings.TrimSpace(msgParts[1])
	body := strings.TrimSpace(msgParts[2])

	s.broker.Publish(exch, key, queue.Message{
		ID:   nextMessageID(),
		Body: []byte(body),
	})
}
