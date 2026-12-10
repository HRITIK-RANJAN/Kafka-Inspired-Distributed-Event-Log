// Package durable batches fsyncs from many files into shared flushes.
//
// Each partition replica has its own log file. Group commit inside one
// partition lets concurrent batches share an fsync, and Flusher also batches
// across partitions: one full-device flush per round instead of one per
// partition. Every caller that arrives while a flush is running is served by the
// next one, which makes all of their files durable at once.
package durable

import (
	"os"
	"sync"
)

// Flusher serialises and batches durability requests. The zero value is not
// usable; call New.
type Flusher struct {
	mu      sync.Mutex
	pending map[*os.File][]chan error
	kick    chan struct{}

	// Flushes counts physical flush rounds, for diagnostics.
	flushes int64
}

func New() *Flusher {
	f := &Flusher{pending: map[*os.File][]chan error{}, kick: make(chan struct{}, 1)}
	go f.loop()
	return f
}

// Sync returns once everything written to file before the call is on stable
// storage.
func (f *Flusher) Sync(file *os.File) error {
	done := make(chan error, 1)
	f.mu.Lock()
	f.pending[file] = append(f.pending[file], done)
	f.mu.Unlock()
	select {
	case f.kick <- struct{}{}:
	default:
	}
	return <-done
}

// Flushes returns how many flush rounds have run.
func (f *Flusher) Flushes() int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.flushes
}

func (f *Flusher) loop() {
	for range f.kick {
		f.mu.Lock()
		batch := f.pending
		f.pending = map[*os.File][]chan error{}
		if len(batch) > 0 {
			f.flushes++
		}
		f.mu.Unlock()
		if len(batch) == 0 {
			continue
		}
		files := make([]*os.File, 0, len(batch))
		for file := range batch {
			files = append(files, file)
		}
		errs := flush(files)
		for file, waiters := range batch {
			for _, w := range waiters {
				w <- errs[file]
			}
		}
	}
}
