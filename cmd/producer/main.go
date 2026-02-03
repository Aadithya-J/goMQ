package main

import (
	"bufio"
	"fmt"
	"log"
	"net"
	"os"

	"github.com/Aadithya-J/goMQ/internal/wire"
)

func main() {
	conn, err := net.Dial("tcp", "localhost:5672")
	if err != nil {
		log.Fatalf("Failed to connect: %v", err)
	}
	defer conn.Close()

	send(conn, "CONNECT producer-1")

	scanner := bufio.NewScanner(os.Stdin)
	fmt.Println("Enter messages to publish (format: <exchange> <key> <message>)")
	fmt.Println("Example: default myqueue hello world")

	for scanner.Scan() {
		text := scanner.Text()
		if text == "" {
			continue
		}
		cmd := fmt.Sprintf("PUBLISH %s", text)
		send(conn, cmd)
	}
}

func send(conn net.Conn, cmd string) {
	err := wire.WriteFrame(conn, []byte(cmd))
	if err != nil {
		log.Printf("Write error: %v", err)
	}
}
