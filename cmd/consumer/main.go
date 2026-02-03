package main

import (
	"bufio"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"strings"

	"github.com/Aadithya-J/goMQ/internal/wire"
)

func main() {
	if len(os.Args) < 2 {
		log.Fatal("Usage: ./consumer <queue_name>")
	}
	queueName := os.Args[1]

	conn, err := net.Dial("tcp", "localhost:5672")
	if err != nil {
		log.Fatalf("Failed to connect: %v", err)
	}
	defer conn.Close()

	clientID := fmt.Sprintf("consumer-%d", os.Getpid())
	send(conn, fmt.Sprintf("CONNECT %s", clientID))

	fmt.Printf("Subscribing to queue: %s\n", queueName)
	send(conn, fmt.Sprintf("SUBSCRIBE %s", queueName))

	reader := bufio.NewReader(conn)
	for {
		frame, err := wire.ReadFrame(reader)
		if err != nil {
			if err == io.EOF {
				log.Println("Connection closed")
				return
			}
			log.Fatalf("Read error: %v", err)
		}

		payload := string(frame)
		fmt.Printf("Received: %s\n", payload)

		if strings.HasPrefix(payload, "DELIVER") {
			parts := strings.Split(payload, " ")
			if len(parts) >= 2 {
				msgID := parts[1]
				send(conn, fmt.Sprintf("ACK %s", msgID))
				fmt.Printf("Sent ACK for %s\n", msgID)
			}
		}
	}
}

func send(conn net.Conn, cmd string) {
	err := wire.WriteFrame(conn, []byte(cmd))
	if err != nil {
		log.Printf("Write error: %v", err)
	}
}
