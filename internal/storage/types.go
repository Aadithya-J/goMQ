package storage

import "errors"

var (
	ErrCRCMismatch = errors.New("storage: crc mismatch")
	ErrShortRead   = errors.New("storage: short read")
)

const (
	RecordTypePublish byte = 1
	RecordTypeAck     byte = 2
)

type Record struct {
	Type      byte
	Key       string
	Value     []byte
	Timestamp int64
}
