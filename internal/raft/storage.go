package raft

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

// hardState is the part of Raft state that must survive a crash besides the log.
type hardState struct {
	Term     uint64 `json:"term"`
	VotedFor int    `json:"votedFor"`
}

// storage persists hard state (atomic file replace) and the log (append-only
// JSON lines). A torn final line from a crash is detected and truncated on open.
type storage struct {
	dir   string
	fsync bool
	f     *os.File
	gen   int // bumped when the file is replaced by rewrite
}

func openStorage(dir string, fsync bool) (*storage, hardState, []Entry, error) {
	var hs hardState
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, hs, nil, err
	}
	if b, err := os.ReadFile(filepath.Join(dir, "state.json")); err == nil {
		if err := json.Unmarshal(b, &hs); err != nil {
			return nil, hs, nil, fmt.Errorf("corrupt state.json: %w", err)
		}
	} else if !os.IsNotExist(err) {
		return nil, hs, nil, err
	}

	f, err := os.OpenFile(filepath.Join(dir, "log.jsonl"), os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return nil, hs, nil, err
	}
	data, err := io.ReadAll(f)
	if err != nil {
		return nil, hs, nil, err
	}
	var entries []Entry
	var valid int
	for valid < len(data) {
		nl := bytes.IndexByte(data[valid:], '\n')
		if nl < 0 {
			break // torn tail: the crash happened mid-write
		}
		var e Entry
		if json.Unmarshal(data[valid:valid+nl], &e) != nil || e.Index != uint64(len(entries))+1 {
			break
		}
		entries = append(entries, e)
		valid += nl + 1
	}
	if err := f.Truncate(int64(valid)); err != nil {
		return nil, hs, nil, err
	}
	return &storage{dir: dir, fsync: fsync, f: f}, hs, entries, nil
}

func (s *storage) saveHardState(hs hardState) error {
	b, _ := json.Marshal(hs)
	return writeFileAtomic(filepath.Join(s.dir, "state.json"), b, s.fsync)
}

// append writes entries to the end of the log and (optionally) fsyncs once.
func (s *storage) append(entries []Entry) error {
	if err := s.write(entries); err != nil {
		return err
	}
	if s.fsync {
		return s.f.Sync()
	}
	return nil
}

// write appends entries without forcing them to disk; the leader's persister
// goroutine fsyncs later, covering every entry written in the meantime.
func (s *storage) write(entries []Entry) error {
	if len(entries) == 0 {
		return nil
	}
	var buf bytes.Buffer
	for _, e := range entries {
		b, _ := json.Marshal(e)
		buf.Write(b)
		buf.WriteByte('\n')
	}
	_, err := s.f.Write(buf.Bytes())
	return err
}

// rewrite atomically replaces the whole log (used after truncating a conflict).
func (s *storage) rewrite(entries []Entry) error {
	path := filepath.Join(s.dir, "log.jsonl")
	var buf bytes.Buffer
	for _, e := range entries {
		b, _ := json.Marshal(e)
		buf.Write(b)
		buf.WriteByte('\n')
	}
	if err := writeFileAtomic(path, buf.Bytes(), s.fsync); err != nil {
		return err
	}
	s.f.Close()
	f, err := os.OpenFile(path, os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	s.f = f
	s.gen++
	return nil
}

func (s *storage) close() error { return s.f.Close() }

func writeFileAtomic(path string, data []byte, fsync bool) error {
	tmp := path + ".tmp"
	f, err := os.Create(tmp)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		return err
	}
	if fsync {
		if err := f.Sync(); err != nil {
			f.Close()
			return err
		}
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}
