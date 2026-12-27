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

// Replay reads every record from the start of the log. If the last record is
// incomplete, which happens when the process dies mid-write, it is cut off so
// that new writes start on a clean boundary.
func (w *WAL) Replay(handler func(Record) error) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if _, err := w.file.Seek(0, io.SeekStart); err != nil {
		return err
	}

	reader := bufio.NewReader(w.file)
	var offset int64

	for {
		rec, size, err := readRecord(reader)
		if err == io.EOF {
			break
		}
		if err == io.ErrUnexpectedEOF {
			if err := w.file.Truncate(offset); err != nil {
				return err
			}
			break
		}
		if err != nil {
			return err
		}
		if err := handler(rec); err != nil {
			return err
		}
		offset += size
	}

	_, err := w.file.Seek(0, io.SeekEnd)
	return err
}

// readRecord returns the next record and its size on disk. It returns io.EOF
// at the end of the log and io.ErrUnexpectedEOF if a record is cut short.
func readRecord(r io.Reader) (Record, int64, error) {
	// crc(4) type(1) timestamp(8) key length(2)
	head := make([]byte, 15)
	if _, err := io.ReadFull(r, head); err != nil {
		return Record{}, 0, err
	}
	keyLen := int(binary.BigEndian.Uint16(head[13:15]))

	key := make([]byte, keyLen+4) // key, then value length
	if _, err := io.ReadFull(r, key); err != nil {
		return Record{}, 0, unexpected(err)
	}
	valLen := binary.BigEndian.Uint32(key[keyLen:])

	val := make([]byte, valLen)
	if _, err := io.ReadFull(r, val); err != nil {
		return Record{}, 0, unexpected(err)
	}

	crc := crc32.ChecksumIEEE(head[4:])
	crc = crc32.Update(crc, crc32.IEEETable, key)
	crc = crc32.Update(crc, crc32.IEEETable, val)
	if crc != binary.BigEndian.Uint32(head[:4]) {
		return Record{}, 0, ErrCRCMismatch
	}

	return Record{
		Type:      head[4],
		Timestamp: int64(binary.BigEndian.Uint64(head[5:13])),
		Key:       string(key[:keyLen]),
		Value:     val,
	}, int64(len(head) + len(key) + len(val)), nil
}

func unexpected(err error) error {
	if err == io.EOF {
		return io.ErrUnexpectedEOF
	}
	return err
}
