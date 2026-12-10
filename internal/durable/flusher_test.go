package durable

import (
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func TestConcurrentSyncsShareFlushes(t *testing.T) {
	dir := t.TempDir()
	fl := New()
	var files []*os.File
	for i := range 8 {
		f, err := os.Create(filepath.Join(dir, string(rune('a'+i))))
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		files = append(files, f)
	}
	var wg sync.WaitGroup
	const rounds = 20
	for _, f := range files {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range rounds {
				f.WriteString("x\n")
				if err := fl.Sync(f); err != nil {
					t.Error(err)
				}
			}
		}()
	}
	wg.Wait()
	if n := fl.Flushes(); n >= int64(len(files)*rounds) {
		t.Fatalf("%d flushes for %d syncs: no batching", n, len(files)*rounds)
	} else {
		t.Logf("%d syncs served by %d flushes", len(files)*rounds, n)
	}
}

func TestClosedFileReportsError(t *testing.T) {
	f, _ := os.Create(filepath.Join(t.TempDir(), "x"))
	f.Close()
	if err := New().Sync(f); err == nil {
		t.Fatal("expected error for closed file")
	}
}
