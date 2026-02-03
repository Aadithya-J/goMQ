package queue

import (
	"bytes"
	"encoding/gob"
	"time"
)

type Message struct {
	ID            string
	Body          []byte
	Timestamp     int64
	DeliveryCount int
}

type Delivery struct {
	Msg        Message
	ConsumerID string
	ExpiresAt  time.Time
}


func encodeMessage(m Message) ([]byte, error) {
	var buf bytes.Buffer
	enc := gob.NewEncoder(&buf)
	if err := enc.Encode(m); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func decodeMessage(data []byte) (Message, error) {
	var m Message
	buf := bytes.NewBuffer(data)
	dec := gob.NewDecoder(buf)
	if err := dec.Decode(&m); err != nil {
		return Message{}, err
	}
	return m, nil
}
