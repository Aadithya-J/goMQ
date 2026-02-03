package server

import (
	"log"
	"net"

	"github.com/Aadithya-J/goMQ/internal/broker"
)

type Server struct {
	broker *broker.Broker
	addr   string
}

func NewServer(b *broker.Broker, addr string) *Server {
	return &Server{
		broker: b,
		addr:   addr,
	}
}

func (s *Server) Start() error {
	ln, err := net.Listen("tcp", s.addr)
	if err != nil {
		return err
	}
	log.Printf("Listening on %s", s.addr)

	for {
		conn, err := ln.Accept()
		if err != nil {
			log.Printf("Accept error: %v", err)
			continue
		}
		go s.handleConnection(conn)
	}
}
