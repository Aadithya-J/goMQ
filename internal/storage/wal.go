package storage

import (
	"bufio"
	"encoding/binary"
	"hash/crc32"
	"io"
	"os"
	"sync"
	"time"
)

type WAL struct {
	mu     sync.Mutex
	file   *os.File
	bw     *bufio.Writer
	syncCh chan struct{}
}

func OpenWAL(path string) (*WAL, error) {
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_RDWR, 0644)
	if err != nil {
		return nil, err
	}

	w := &WAL{
		file:   f,
		bw:     bufio.NewWriter(f),
		syncCh: make(chan struct{}, 1),
	}

	go w.syncLoop()
	return w, nil
}

func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()

	close(w.syncCh)

	if err := w.bw.Flush(); err != nil {
		w.file.Close()
		return err
	}

	if err := w.file.Sync(); err != nil {
		w.file.Close()
		return err
	}

	return w.file.Close()
}

func (w *WAL) Path() string {
	return w.file.Name()
}

func (w *WAL) Size() (int64, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	info, err := w.file.Stat()
	if err != nil {
		return 0, err
	}
	return info.Size(), nil
}

func (w *WAL) Compact(snapshot []Record) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	path := w.file.Name()
	tmpPath := path + ".tmp"

	f, err := os.OpenFile(tmpPath, os.O_APPEND|os.O_CREATE|os.O_RDWR, 0644)
	if err != nil {
		return err
	}

	defer func() {
		if f != nil {
			f.Close()
			os.Remove(tmpPath)
		}
	}()

	bw := bufio.NewWriter(f)

	for _, rec := range snapshot {
		if err := writeRecord(bw, rec); err != nil {
			return err
		}
	}

	if err := bw.Flush(); err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		return err
	}

	if err := w.bw.Flush(); err != nil {

	}
	w.file.Close()

	f.Close()
	f = nil

	if err := os.Rename(tmpPath, path); err != nil {

		return err
	}

	newF, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_RDWR, 0644)
	if err != nil {
		return err
	}

	w.file = newF
	w.bw = bufio.NewWriter(newF)

	return nil
}

func (w *WAL) Write(rec Record) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if rec.Timestamp == 0 {
		rec.Timestamp = time.Now().UnixNano()
	}

	if err := writeRecord(w.bw, rec); err != nil {
		return err
	}

	return nil
}

func writeRecord(w io.Writer, rec Record) error {
	keyBytes := []byte(rec.Key)
	keyLen := len(keyBytes)
	valLen := len(rec.Value)
	payloadSize := 1 + 8 + 2 + keyLen + 4 + valLen

	buf := make([]byte, 4+payloadSize)

	buf[4] = rec.Type
	binary.BigEndian.PutUint64(buf[5:13], uint64(rec.Timestamp))
	binary.BigEndian.PutUint16(buf[13:15], uint16(keyLen))
	copy(buf[15:], keyBytes)
	offset := 15 + keyLen
	binary.BigEndian.PutUint32(buf[offset:offset+4], uint32(valLen))
	copy(buf[offset+4:], rec.Value)

	crc := crc32.ChecksumIEEE(buf[4:])
	binary.BigEndian.PutUint32(buf[0:4], crc)

	_, err := w.Write(buf)
	return err
}

func (w *WAL) syncLoop() {
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case _, ok := <-w.syncCh:
			if !ok {
				return
			}
		case <-ticker.C:
			w.mu.Lock()

			if err := w.bw.Flush(); err != nil {

			}

			w.file.Sync()
			w.mu.Unlock()
		}
	}
}

func (w *WAL) Replay(handler func(Record) error) error {
	w.mu.Lock()

	defer w.mu.Unlock()

	if _, err := w.file.Seek(0, 0); err != nil {
		return err
	}

	reader := bufio.NewReader(w.file)
	header := make([]byte, 4)

	for {
		if _, err := io.ReadFull(reader, header); err != nil {
			if err == io.EOF {
				break
			}
			return err
		}

		storedCRC := binary.BigEndian.Uint32(header)

		typeByte, err := reader.ReadByte()
		if err != nil {
			return err
		}

		var tsBuf [8]byte
		if _, err := io.ReadFull(reader, tsBuf[:]); err != nil {
			return err
		}
		ts := int64(binary.BigEndian.Uint64(tsBuf[:]))

		var kLenBuf [2]byte
		if _, err := io.ReadFull(reader, kLenBuf[:]); err != nil {
			return err
		}
		kLen := int(binary.BigEndian.Uint16(kLenBuf[:]))

		keyBuf := make([]byte, kLen)
		if _, err := io.ReadFull(reader, keyBuf); err != nil {
			return err
		}

		var vLenBuf [4]byte
		if _, err := io.ReadFull(reader, vLenBuf[:]); err != nil {
			return err
		}
		vLen := int(binary.BigEndian.Uint32(vLenBuf[:]))

		valBuf := make([]byte, vLen)
		if _, err := io.ReadFull(reader, valBuf); err != nil {
			return err
		}

		totalPayloadLen := 1 + 8 + 2 + kLen + 4 + vLen
		checkBuf := make([]byte, totalPayloadLen)

		checkBuf[0] = typeByte
		copy(checkBuf[1:], tsBuf[:])
		copy(checkBuf[9:], kLenBuf[:])
		copy(checkBuf[11:], keyBuf)
		copy(checkBuf[11+kLen:], vLenBuf[:])
		copy(checkBuf[11+kLen+4:], valBuf)

		if crc32.ChecksumIEEE(checkBuf) != storedCRC {
			return ErrCRCMismatch
		}

		err = handler(Record{
			Type:      typeByte,
			Timestamp: ts,
			Key:       string(keyBuf),
			Value:     valBuf,
		})
		if err != nil {
			return err
		}
	}

	_, err := w.file.Seek(0, 2)
	return err
}
