package storage

import (
	"bufio"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"

	"kafkalog/internal/proto"
)

// Frame layout (big endian). len and crc cover everything after the crc field:
//
//	len u32 | crc32 u32 | offset i64 | epoch u64 | ts i64 | pid i64 | seq i64 | flags u8 | keyLen u32 | key | value
const (
	headerLen = 8  // len + crc
	fixedBody = 45 // offset, epoch, ts, pid, seq, flags, keyLen
	maxFrame  = 64 << 20
)

var errCorrupt = errors.New("storage: corrupt frame")

func encode(r proto.Record) []byte {
	n := fixedBody + len(r.Key) + len(r.Value)
	frame := make([]byte, headerLen+n)
	body := frame[headerLen:]
	binary.BigEndian.PutUint64(body[0:], uint64(r.Offset))
	binary.BigEndian.PutUint64(body[8:], r.Epoch)
	binary.BigEndian.PutUint64(body[16:], uint64(r.Ts))
	binary.BigEndian.PutUint64(body[24:], uint64(r.PID))
	binary.BigEndian.PutUint64(body[32:], uint64(r.Seq))
	if r.Last {
		body[40] = 1
	}
	binary.BigEndian.PutUint32(body[41:], uint32(len(r.Key)))
	copy(body[fixedBody:], r.Key)
	copy(body[fixedBody+len(r.Key):], r.Value)
	binary.BigEndian.PutUint32(frame[0:], uint32(n))
	binary.BigEndian.PutUint32(frame[4:], crc32.ChecksumIEEE(body))
	return frame
}

// decode parses one frame at the start of data and returns the record and the
// frame's length.
func decode(data []byte) (proto.Record, int64, error) {
	if len(data) < headerLen {
		return proto.Record{}, 0, errCorrupt
	}
	n := binary.BigEndian.Uint32(data[0:])
	if n < fixedBody || int64(n) > int64(len(data)-headerLen) {
		return proto.Record{}, 0, errCorrupt
	}
	body := data[headerLen : headerLen+n]
	if crc32.ChecksumIEEE(body) != binary.BigEndian.Uint32(data[4:]) {
		return proto.Record{}, 0, errCorrupt
	}
	klen := binary.BigEndian.Uint32(body[41:])
	if fixedBody+int64(klen) > int64(n) {
		return proto.Record{}, 0, errCorrupt
	}
	return proto.Record{
		Offset: int64(binary.BigEndian.Uint64(body[0:])),
		Epoch:  binary.BigEndian.Uint64(body[8:]),
		Ts:     int64(binary.BigEndian.Uint64(body[16:])),
		PID:    int64(binary.BigEndian.Uint64(body[24:])),
		Seq:    int64(binary.BigEndian.Uint64(body[32:])),
		Last:   body[40] == 1,
		Key:    string(body[fixedBody : fixedBody+klen]),
		Value:  string(body[fixedBody+klen:]),
	}, int64(headerLen + n), nil
}

// readFrame reads the next frame from r. A short read is io.EOF (a torn tail
// looks like the end of the file); a bad checksum is errCorrupt. Frames that
// fit the reader's buffer are decoded in place, without an extra copy.
func readFrame(r *bufio.Reader) (proto.Record, int64, error) {
	hdr, err := r.Peek(headerLen)
	if err != nil {
		return proto.Record{}, 0, io.EOF
	}
	n := int(binary.BigEndian.Uint32(hdr))
	if n < fixedBody || n > maxFrame {
		return proto.Record{}, 0, errCorrupt
	}
	if total := headerLen + n; total <= r.Size() {
		frame, err := r.Peek(total)
		if err != nil {
			return proto.Record{}, 0, io.EOF
		}
		rec, sz, err := decode(frame)
		if err == nil {
			r.Discard(total)
		}
		return rec, sz, err
	}
	frame := make([]byte, headerLen+n)
	if _, err := io.ReadFull(r, frame); err != nil {
		return proto.Record{}, 0, io.EOF
	}
	return decode(frame)
}
