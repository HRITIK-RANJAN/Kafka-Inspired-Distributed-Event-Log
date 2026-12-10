package storage

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"

	"kafkalog/internal/proto"
)

// A partition log is a directory of segments. Segment <base>.log holds the
// frames of offsets base..next-1; <base>.index is a sparse index of
// (offset, file position) pairs, one roughly every Options.IndexIntervalBytes
// of log. Reading an offset seeks to the nearest earlier index entry and
// scans forward, so the index stays small however many records a segment has.

const indexEntryLen = 16

type indexEntry struct{ offset, pos int64 }

type segment struct {
	base, next int64 // offsets [base, next)
	size       int64 // valid bytes in the .log file
	idx        []indexEntry
	sinceIdx   int64 // bytes appended since the last index entry

	logPath, idxPath string
	f                *os.File // nil once closed (sealed segments are reopened for reads)
	ixf              *os.File // append handle, active segment only
}

func segmentPaths(dir string, base int64) (logPath, idxPath string) {
	n := fmt.Sprintf("%020d", base)
	return filepath.Join(dir, n+".log"), filepath.Join(dir, n+".index")
}

// listSegments returns the base offsets of the .log files in dir, ascending.
func listSegments(dir string) ([]int64, error) {
	ents, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var bases []int64
	for _, e := range ents {
		name := e.Name()
		if !strings.HasSuffix(name, ".log") {
			continue
		}
		var base int64
		if _, err := fmt.Sscanf(strings.TrimSuffix(name, ".log"), "%d", &base); err == nil {
			bases = append(bases, base)
		}
	}
	sort.Slice(bases, func(i, j int) bool { return bases[i] < bases[j] })
	return bases, nil
}

// createSegment makes an empty, writable segment.
func createSegment(dir string, base int64) (*segment, error) {
	s := &segment{base: base, next: base}
	s.logPath, s.idxPath = segmentPaths(dir, base)
	if err := os.WriteFile(s.idxPath, nil, 0o644); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(s.logPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o644)
	if err != nil {
		return nil, err
	}
	s.f = f
	if err := s.openIndexForAppend(); err != nil {
		f.Close()
		return nil, err
	}
	return s, nil
}

func (s *segment) openIndexForAppend() error {
	ixf, err := os.OpenFile(s.idxPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	s.ixf = ixf
	return nil
}

// activate opens the segment for appending (after a Truncate made it the last).
func (s *segment) activate() error {
	if s.f == nil {
		f, err := os.OpenFile(s.logPath, os.O_RDWR, 0o644)
		if err != nil {
			return err
		}
		s.f = f
	}
	if s.ixf == nil {
		return s.openIndexForAppend()
	}
	return nil
}

func (s *segment) closeIndex() {
	if s.ixf != nil {
		s.ixf.Close()
		s.ixf = nil
	}
}

func (s *segment) closeAll() {
	s.closeIndex()
	if s.f != nil {
		s.f.Close()
		s.f = nil
	}
}

func (s *segment) remove() {
	s.closeAll()
	os.Remove(s.logPath)
	os.Remove(s.idxPath)
}

// reader returns a file to read the log from, and a function that releases it.
func (s *segment) reader() (*os.File, func(), error) {
	if s.f != nil {
		return s.f, func() {}, nil
	}
	f, err := os.Open(s.logPath)
	if err != nil {
		return nil, nil, err
	}
	return f, func() { f.Close() }, nil
}

// lookup returns the index entry at or before offset o.
func (s *segment) lookup(o int64) indexEntry {
	i := sort.Search(len(s.idx), func(i int) bool { return s.idx[i].offset > o })
	if i == 0 {
		return indexEntry{offset: s.base}
	}
	return s.idx[i-1]
}

var readerPool = sync.Pool{New: func() any { return bufio.NewReaderSize(nil, 64<<10) }}

// scan decodes the frames of the segment from file position pos, calling
// visit(record, endPosition) until it returns false or the valid data ends.
func (s *segment) scan(pos int64, visit func(r recordAt) bool) error {
	f, release, err := s.reader()
	if err != nil {
		return err
	}
	defer release()
	br := readerPool.Get().(*bufio.Reader)
	br.Reset(io.NewSectionReader(f, pos, s.size-pos))
	defer func() { br.Reset(nil); readerPool.Put(br) }()
	for at := pos; at < s.size; {
		rec, n, err := readFrame(br)
		if err != nil {
			return err
		}
		if !visit(recordAt{rec: rec, pos: at, end: at + n}) {
			return nil
		}
		at += n
	}
	return nil
}

type recordAt struct {
	rec      proto.Record
	pos, end int64
}

// recover rescans a whole segment file (the active one after a crash, or a
// sealed one whose index is missing or damaged), stops at the first torn or
// corrupt frame, and rebuilds the sparse index. It fixes next and size.
func (s *segment) recoverFromFile(interval int64, visit func(proto.Record)) error {
	f, err := os.Open(s.logPath)
	if err != nil {
		return err
	}
	defer f.Close()
	br := bufio.NewReaderSize(f, 1<<20)
	s.idx, s.sinceIdx, s.size, s.next = nil, 0, 0, s.base
	for {
		rec, n, err := readFrame(br)
		if err != nil || rec.Offset != s.next {
			break // EOF, torn tail or corruption: keep what precedes it
		}
		if s.next == s.base || s.sinceIdx >= interval {
			s.idx = append(s.idx, indexEntry{rec.Offset, s.size})
			s.sinceIdx = 0
		}
		s.sinceIdx += n
		s.size += n
		s.next++
		if visit != nil {
			visit(rec)
		}
	}
	return nil
}

func (s *segment) writeIndexFile() error {
	buf := make([]byte, 0, len(s.idx)*indexEntryLen)
	for _, e := range s.idx {
		buf = binary.BigEndian.AppendUint64(buf, uint64(e.offset))
		buf = binary.BigEndian.AppendUint64(buf, uint64(e.pos))
	}
	s.closeIndex()
	return os.WriteFile(s.idxPath, buf, 0o644)
}

// loadIndex reads the index file of a sealed segment. ok is false if it is
// missing or inconsistent (then the caller rebuilds it by scanning).
func (s *segment) loadIndex() (ok bool) {
	data, err := os.ReadFile(s.idxPath)
	if err != nil || len(data) == 0 || len(data)%indexEntryLen != 0 {
		return false
	}
	idx := make([]indexEntry, 0, len(data)/indexEntryLen)
	for i := 0; i < len(data); i += indexEntryLen {
		e := indexEntry{int64(binary.BigEndian.Uint64(data[i:])), int64(binary.BigEndian.Uint64(data[i+8:]))}
		if e.offset < s.base || e.offset >= s.next || e.pos < 0 || e.pos >= s.size {
			return false
		}
		if n := len(idx); n > 0 && (e.offset <= idx[n-1].offset || e.pos <= idx[n-1].pos) {
			return false
		}
		idx = append(idx, e)
	}
	if idx[0].offset != s.base || idx[0].pos != 0 {
		return false
	}
	s.idx = idx
	return true
}

func (s *segment) appendIndex(entries []indexEntry) error {
	if len(entries) == 0 {
		return nil
	}
	buf := make([]byte, 0, len(entries)*indexEntryLen)
	for _, e := range entries {
		buf = binary.BigEndian.AppendUint64(buf, uint64(e.offset))
		buf = binary.BigEndian.AppendUint64(buf, uint64(e.pos))
	}
	_, err := s.ixf.Write(buf)
	return err
}
