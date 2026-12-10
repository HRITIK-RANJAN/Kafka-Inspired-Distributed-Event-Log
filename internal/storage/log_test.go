package storage

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"kafkalog/internal/proto"
)

func kvs(n int, prefix string) []proto.KV {
	out := make([]proto.KV, n)
	for i := range out {
		out[i] = proto.KV{Key: fmt.Sprintf("k%d", i), Value: fmt.Sprintf("%s%d", prefix, i)}
	}
	return out
}

func open(t *testing.T, dir string, opt Options) *Log {
	t.Helper()
	l, err := Open(dir, opt)
	if err != nil {
		t.Fatal(err)
	}
	return l
}

func appendN(t *testing.T, l *Log, epoch uint64, n int, prefix string) {
	t.Helper()
	if _, err := l.Append(epoch, 0, 0, kvs(n, prefix)); err != nil {
		t.Fatal(err)
	}
}

func TestAppendReadReopen(t *testing.T) {
	dir := t.TempDir()
	l := open(t, dir, Options{})
	if base, _ := l.Append(1, 0, 0, kvs(5, "a")); base != 0 {
		t.Fatalf("base %d", base)
	}
	if base, _ := l.Append(3, 0, 0, kvs(3, "b")); base != 5 {
		t.Fatalf("base %d", base)
	}
	recs, err := l.Read(3, 7, 100)
	if err != nil || len(recs) != 4 || recs[0].Value != "a3" || recs[2].Value != "b0" || recs[2].Epoch != 3 {
		t.Fatalf("read: %v %+v", err, recs)
	}
	d1, _ := l.Digest(0, 8)
	l.Close()

	l = open(t, dir, Options{})
	if l.LEO() != 8 || l.LastEpoch() != 3 {
		t.Fatalf("reopen LEO=%d epoch=%d", l.LEO(), l.LastEpoch())
	}
	if d2, _ := l.Digest(0, 8); d1 != d2 {
		t.Fatal("digest changed across reopen")
	}
}

// Small segments: the log rolls, every record stays readable, and reopening
// reproduces the same offsets, index and epochs.
func TestSegmentRollAndSparseIndex(t *testing.T) {
	dir := t.TempDir()
	opt := Options{SegmentBytes: 2000, IndexIntervalBytes: 300}
	l := open(t, dir, opt)
	for i := 0; i < 20; i++ {
		appendN(t, l, uint64(1+i/10), 25, fmt.Sprintf("b%d-", i))
	}
	if l.LEO() != 500 || l.Segments() < 5 || !l.contiguous() {
		t.Fatalf("LEO %d segments %d contiguous %v", l.LEO(), l.Segments(), l.contiguous())
	}
	check := func(l *Log) {
		t.Helper()
		for _, from := range []int64{0, 1, 77, 249, 250, 499} {
			recs, err := l.Read(from, 500, 10)
			if err != nil || len(recs) != int(min(10, 500-from)) {
				t.Fatalf("read from %d: %v n=%d", from, err, len(recs))
			}
			for i, r := range recs {
				if r.Offset != from+int64(i) {
					t.Fatalf("from %d: record %d has offset %d", from, i, r.Offset)
				}
			}
		}
		// A read that crosses segment boundaries.
		recs, _ := l.Read(10, 400, 1000)
		if len(recs) != 390 || recs[389].Offset != 399 {
			t.Fatalf("cross-segment read returned %d records", len(recs))
		}
		if e, end := l.EndOffsetFor(1); e != 1 || end != 250 {
			t.Fatalf("EndOffsetFor(1) = %d,%d", e, end)
		}
	}
	check(l)
	segs := l.Segments()
	l.Close()
	l = open(t, dir, opt)
	if l.Segments() != segs || l.LEO() != 500 {
		t.Fatalf("reopen: segments %d (want %d) LEO %d", l.Segments(), segs, l.LEO())
	}
	check(l)
}

func TestTornTailAndCorruptionInActiveSegment(t *testing.T) {
	dir := t.TempDir()
	opt := Options{SegmentBytes: 1500}
	l := open(t, dir, opt)
	appendN(t, l, 1, 60, "x") // several segments
	l.Close()
	bases, _ := listSegments(dir)
	lastLog, _ := segmentPaths(dir, bases[len(bases)-1])

	f, _ := os.OpenFile(lastLog, os.O_APPEND|os.O_WRONLY, 0)
	f.Write([]byte{0, 0, 0, 90, 1, 2, 3}) // half a frame
	f.Close()
	l = open(t, dir, opt)
	if l.LEO() != 60 {
		t.Fatalf("LEO %d after torn tail", l.LEO())
	}
	// Flip a byte inside the third-from-last record of the active segment.
	target := l.LEO() - 3
	ent := l.active().lookup(target)
	var pos int64
	l.active().scan(ent.pos, func(r recordAt) bool {
		if r.rec.Offset == target {
			pos = r.pos
			return false
		}
		return true
	})
	l.Close()
	f, _ = os.OpenFile(lastLog, os.O_RDWR, 0)
	f.WriteAt([]byte{0xFF}, pos+30)
	f.Close()
	l = open(t, dir, opt)
	if l.LEO() != target {
		t.Fatalf("LEO %d after corruption, want %d", l.LEO(), target)
	}
	if _, err := l.Append(2, 0, 0, kvs(1, "y")); err != nil || l.LEO() != target+1 {
		t.Fatal("cannot append after repair")
	}
}

func TestMissingOrDamagedIndexIsRebuilt(t *testing.T) {
	dir := t.TempDir()
	opt := Options{SegmentBytes: 1500, IndexIntervalBytes: 200}
	l := open(t, dir, opt)
	appendN(t, l, 1, 80, "v")
	l.Close()
	bases, _ := listSegments(dir)
	_, idx0 := segmentPaths(dir, bases[0])
	_, idx1 := segmentPaths(dir, bases[1])
	os.Remove(idx0)                               // missing
	os.WriteFile(idx1, []byte("garbage!"), 0o644) // damaged
	l = open(t, dir, opt)
	if l.LEO() != 80 {
		t.Fatalf("LEO %d", l.LEO())
	}
	recs, err := l.Read(0, 80, 1000)
	if err != nil || len(recs) != 80 {
		t.Fatalf("read after index rebuild: %v %d", err, len(recs))
	}
}

// An index that parses but points into the middle of a frame is caught when a
// read verifies the first frame it finds, and repaired.
func TestIndexPointingIntoAFrameIsRepaired(t *testing.T) {
	dir := t.TempDir()
	opt := Options{SegmentBytes: 1500, IndexIntervalBytes: 200}
	l := open(t, dir, opt)
	appendN(t, l, 1, 80, "v")
	l.Close()
	bases, _ := listSegments(dir)
	_, idx0 := segmentPaths(dir, bases[0])
	bad := make([]byte, 0, 32)
	for _, e := range []indexEntry{{bases[0], 0}, {bases[0] + 3, 5}} { // position 5 is inside the first frame
		bad = append(bad, byte(e.offset>>56), byte(e.offset>>48), byte(e.offset>>40), byte(e.offset>>32),
			byte(e.offset>>24), byte(e.offset>>16), byte(e.offset>>8), byte(e.offset))
		bad = append(bad, byte(e.pos>>56), byte(e.pos>>48), byte(e.pos>>40), byte(e.pos>>32),
			byte(e.pos>>24), byte(e.pos>>16), byte(e.pos>>8), byte(e.pos))
	}
	os.WriteFile(idx0, bad, 0o644)
	l = open(t, dir, opt)
	recs, err := l.Read(5, 20, 100)
	if err != nil || len(recs) != 15 || recs[0].Offset != 5 {
		t.Fatalf("read through a bad index: %v %d", err, len(recs))
	}
}

func TestEpochCheckpointSurvivesReopenAndRebuilds(t *testing.T) {
	dir := t.TempDir()
	opt := Options{SegmentBytes: 1200}
	l := open(t, dir, opt)
	appendN(t, l, 1, 10, "a")
	appendN(t, l, 4, 10, "b")
	appendN(t, l, 7, 10, "c")
	l.Close()
	for _, remove := range []bool{false, true} {
		if remove {
			os.Remove(filepath.Join(dir, "epochs.json"))
		}
		l = open(t, dir, opt)
		if e, end := l.EndOffsetFor(5); e != 4 || end != 20 {
			t.Fatalf("remove=%v EndOffsetFor(5) = %d,%d", remove, e, end)
		}
		if l.LastEpoch() != 7 || l.EpochStartOffset(7) != 20 {
			t.Fatalf("remove=%v last epoch %d", remove, l.LastEpoch())
		}
		l.Close()
	}
}

func TestEpochEndAndTruncateAcrossSegments(t *testing.T) {
	dir := t.TempDir()
	l := open(t, dir, Options{SegmentBytes: 500})
	appendN(t, l, 1, 30, "a") // 0..29
	appendN(t, l, 2, 20, "b") // 30..49
	appendN(t, l, 5, 20, "c") // 50..69
	if l.Segments() < 4 {
		t.Fatalf("want several segments, got %d", l.Segments())
	}
	cases := []struct {
		ask       uint64
		wantEpoch uint64
		wantEnd   int64
	}{{1, 1, 30}, {2, 2, 50}, {3, 2, 50}, {4, 2, 50}, {5, 5, 70}, {9, 5, 70}, {0, 0, 0}}
	for _, c := range cases {
		if e, end := l.EndOffsetFor(c.ask); e != c.wantEpoch || end != c.wantEnd {
			t.Errorf("EndOffsetFor(%d) = (%d,%d), want (%d,%d)", c.ask, e, end, c.wantEpoch, c.wantEnd)
		}
	}
	segsBefore := l.Segments()
	if err := l.Truncate(35); err != nil {
		t.Fatal(err)
	}
	if l.LEO() != 35 || l.LastEpoch() != 2 || l.EpochStartOffset(5) != 35 || l.Segments() >= segsBefore || !l.contiguous() {
		t.Fatalf("after truncate LEO=%d last=%d segments %d", l.LEO(), l.LastEpoch(), l.Segments())
	}
	if recs, _ := l.Read(30, 100, 100); len(recs) != 5 {
		t.Fatalf("read after truncate: %d records", len(recs))
	}
	if err := l.AppendRecords([]proto.Record{{Offset: 35, Epoch: 6, Key: "k", Value: "new"}}); err != nil {
		t.Fatal(err)
	}
	if err := l.AppendRecords([]proto.Record{{Offset: 99}}); err == nil {
		t.Fatal("gap accepted")
	}
	got, _ := l.Read(35, 36, 10)
	if len(got) != 1 || got[0].Value != "new" || got[0].Epoch != 6 {
		t.Fatalf("%+v", got)
	}
	// Truncating exactly at a segment boundary, then reopening.
	b := l.segs[len(l.segs)-1].base
	if err := l.Truncate(b); err != nil {
		t.Fatal(err)
	}
	if l.LEO() != b {
		t.Fatalf("LEO %d, want %d", l.LEO(), b)
	}
	appendN(t, l, 7, 3, "z")
	l.Close()
	l = open(t, dir, Options{SegmentBytes: 500})
	if l.LEO() != b+3 || !l.contiguous() {
		t.Fatalf("reopen after boundary truncate: LEO %d", l.LEO())
	}
}

func TestRetentionBySizeAndTimeNeverTouchesUncommitted(t *testing.T) {
	dir := t.TempDir()
	opt := Options{SegmentBytes: 1000, RetentionBytes: 3500}
	l := open(t, dir, opt)
	appendN(t, l, 1, 400, "r") // about 20 segments
	if l.Segments() < 10 {
		t.Fatalf("segments %d", l.Segments())
	}
	// Nothing is safe yet (HW 0): nothing may be deleted.
	if n, _ := l.EnforceRetention(time.Now(), 0); n != 0 {
		t.Fatalf("deleted %d segments below HW 0", n)
	}
	// Only the first 100 offsets are committed: at most those segments go.
	n, err := l.EnforceRetention(time.Now(), 100)
	if err != nil || n == 0 {
		t.Fatalf("deleted %d, %v", n, err)
	}
	if l.LogStart() > 100 {
		t.Fatalf("log start %d beyond the safe offset", l.LogStart())
	}
	// Everything committed: the log shrinks to the byte limit (plus the active segment).
	if _, err := l.EnforceRetention(time.Now(), l.LEO()); err != nil {
		t.Fatal(err)
	}
	if l.Size() > opt.RetentionBytes {
		t.Fatalf("size %d > retention %d", l.Size(), opt.RetentionBytes)
	}
	start := l.LogStart()
	if start == 0 {
		t.Fatal("log start did not advance")
	}
	if _, err := l.Read(0, 10, 10); err != ErrBeforeStart {
		t.Fatalf("read of deleted offset: %v", err)
	}
	if recs, err := l.Read(start, l.LEO(), 10_000); err != nil || int64(len(recs)) != l.LEO()-start {
		t.Fatalf("read retained range: %v %d", err, len(recs))
	}
	l.Close()
	l = open(t, dir, opt)
	if l.LogStart() != start || l.LEO() != 400 {
		t.Fatalf("reopen: start %d (want %d) LEO %d", l.LogStart(), start, l.LEO())
	}

	// Time retention: age every sealed segment, the active one survives.
	old := time.Now().Add(-time.Hour)
	for _, s := range l.segs {
		os.Chtimes(s.logPath, old, old)
	}
	l.opt.RetentionBytes, l.opt.RetentionTime = 0, time.Minute
	if _, err := l.EnforceRetention(time.Now(), l.LEO()); err != nil {
		t.Fatal(err)
	}
	if l.Segments() != 1 || l.LogStart() != l.active().base {
		t.Fatalf("after time retention: %d segments, start %d", l.Segments(), l.LogStart())
	}
	appendN(t, l, 1, 5, "after") // still writable
}

func TestResetRestartsAtOffset(t *testing.T) {
	l := open(t, t.TempDir(), Options{SegmentBytes: 800})
	appendN(t, l, 1, 100, "a")
	if err := l.Reset(500); err != nil {
		t.Fatal(err)
	}
	if l.LEO() != 500 || l.LogStart() != 500 || l.Segments() != 1 {
		t.Fatalf("LEO %d start %d", l.LEO(), l.LogStart())
	}
	if err := l.AppendRecords([]proto.Record{{Offset: 500, Epoch: 3, Value: "x"}}); err != nil {
		t.Fatal(err)
	}
	// A truncate at or below the start resets rather than failing.
	if err := l.Truncate(400); err != nil || l.LEO() != 400 {
		t.Fatalf("truncate below start: %v LEO %d", err, l.LEO())
	}
}

func TestProducerTableIsDerivedFromTheLog(t *testing.T) {
	dir := t.TempDir()
	l := open(t, dir, Options{SegmentBytes: 800})
	l.Append(1, 77, 0, kvs(10, "p")) // seq 0..9 at offsets 0..9
	l.Append(1, 0, 0, kvs(3, "n"))   // non-idempotent writes leave no state
	l.Append(1, 77, 10, kvs(5, "q")) // seq 10..14 at offsets 13..17
	l.Append(1, 88, 0, kvs(2, "o"))  // another producer
	if st, ok := l.Producer(77); !ok || st.LastSeq != 14 || st.LastOffset != 17 {
		t.Fatalf("producer 77: %+v %v", st, ok)
	}
	l.Close()
	l = open(t, dir, Options{SegmentBytes: 800})
	if st, ok := l.Producer(88); !ok || st.LastSeq != 1 || st.LastOffset != 19 {
		t.Fatalf("after reopen, producer 88: %+v %v", st, ok)
	}
	// Truncating the log forgets writes beyond the cut.
	if err := l.Truncate(15); err != nil {
		t.Fatal(err)
	}
	if st, _ := l.Producer(77); st.LastSeq != 11 || st.LastOffset != 14 {
		t.Fatalf("after truncate, producer 77: %+v", st)
	}
	if _, ok := l.Producer(88); ok {
		t.Fatal("producer 88 survived the truncate")
	}
}

func TestDigestRangeIgnoresStart(t *testing.T) {
	a := open(t, t.TempDir(), Options{SegmentBytes: 600})
	b := open(t, t.TempDir(), Options{SegmentBytes: 600, RetentionBytes: 1500})
	appendN(t, a, 1, 200, "d")
	appendN(t, b, 1, 200, "d")
	b.EnforceRetention(time.Now(), 200)
	if b.LogStart() == 0 {
		t.Fatal("retention did not run")
	}
	da, _ := a.Digest(b.LogStart(), 200)
	db, _ := b.Digest(b.LogStart(), 200)
	if da != db {
		t.Fatal("digests of the common range differ")
	}
}
