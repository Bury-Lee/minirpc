package codec

import (
	"encoding/binary"
	"fmt"
	"io"
)

const (
	TypeRequest   = 0x01
	TypeResponse  = 0x02
	TypeHeartbeat = 0x03

	MaxMessageSize = 10 * 1024 * 1024
)

func WriteMessage(w io.Writer, msgType byte, body []byte) error {
	totalLen := uint32(4 + 1 + len(body))
	header := make([]byte, 4)
	binary.BigEndian.PutUint32(header, totalLen)
	if _, err := w.Write(header); err != nil {
		return err
	}
	if _, err := w.Write([]byte{msgType}); err != nil {
		return err
	}
	if _, err := w.Write(body); err != nil {
		return err
	}
	return nil
}

func ReadMessage(r io.Reader) (msgType byte, body []byte, err error) {
	header := make([]byte, 4)
	if _, err := io.ReadFull(r, header); err != nil {
		return 0, nil, err
	}
	totalLen := binary.BigEndian.Uint32(header)
	if totalLen < 5 || totalLen > MaxMessageSize {
		return 0, nil, fmt.Errorf("消息长度异常: %d", totalLen)
	}
	remaining := totalLen - 4
	data := make([]byte, remaining)
	if _, err := io.ReadFull(r, data); err != nil {
		return 0, nil, err
	}
	return data[0], data[1:], nil
}
