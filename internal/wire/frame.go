package wire

import (
	"encoding/binary"
	"io"
)

func WriteFrame(w io.Writer, data []byte) error {
	if err := WriteFrameHeader(w, uint32(len(data))); err != nil {
		return err
	}
	_, err := w.Write(data)
	return err
}

func WriteFrameHeader(w io.Writer, length uint32) error {
	var lenBuf [4]byte
	binary.BigEndian.PutUint32(lenBuf[:], length)
	_, err := w.Write(lenBuf[:])
	return err
}

func ReadFrame(r io.Reader) ([]byte, error) {
	var lenBuf [4]byte
	if _, err := io.ReadFull(r, lenBuf[:]); err != nil {
		return nil, err
	}
	n := binary.BigEndian.Uint32(lenBuf[:])
	buf := make([]byte, n)
	if _, err := io.ReadFull(r, buf); err != nil {
		return nil, err
	}
	return buf, nil
}
