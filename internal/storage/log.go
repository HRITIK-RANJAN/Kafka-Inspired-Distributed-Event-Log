// Package storage is the on-disk partition log.
//
// A log is a directory of segment files (see segment.go). Records are
// CRC-protected binary frames (see record.go). Open scans the newest segment,
// stops at the first torn or corrupt frame and truncates there; older
// segments are trusted through their sparse index files, and an index that is
// missing or damaged is rebuilt by scanning.
//
// Besides the records the log keeps three pieces of derived state:
//
//   - the leader-epoch cache (epoch → first offset), checkpointed to
//     epochs.json, which answers "where does leader epoch e end?" so that a
//     follower can truncate a divergent tail after a leader change;
//   - the producer table (producer id → last sequence and offset) used for
//     idempotent produces, rebuilt from the records themselves;
//   - the log start offset: retention deletes whole old segments, never the
//     active one, and never anything at or above the caller's safe offset.
package storage

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"time"

	"kafkalog/internal/proto"
)

// Options configures segment rolling and retention. Zero values mean defaults
// (retention: keep everything).
type Options struct {
	SegmentBytes       int64         // roll the active segment once it would exceed this; default 64 MiB
	IndexIntervalBytes int64         // one sparse index entry per this many bytes; default 4096
	RetentionBytes     int64         // delete oldest segments while the log is larger than this (0 = unlimited)
	RetentionTime      time.Duration // delete segments whose last write is older than this (0 = unlimited)
}

func (o *Options) fill() {
	if o.SegmentBytes <= 0 {
		o.SegmentBytes = 64 << 20
	}
	if o.IndexIntervalBytes <= 0 {
		o.IndexIntervalBytes = 4096
	}
}

// ErrBeforeStart means the requested offset was deleted by retention.
var ErrBeforeStart = errors.New("storage: offset is before the log start")

// EpochStart records the first offset written under a leader epoch.
type EpochStart struct {
	Epoch uint64 `json:"epoch"`
	Start int64  `json:"start"`
}

// ProducerState is the last write of an idempotent producer.
type ProducerState struct {
	LastSeq    int64 // sequence number of the producer's newest record
	LastOffset int64 // its offset
}

// producerWindow bounds how much of the log tail is scanned to rebuild the
// producer table after a reopen or a truncation. A retried batch is always
// recent (the producer has one batch in flight per partition), so a window of
// this many records is far more than a retry needs.
const producerWindow = 200_000

// keepOpen is how many sealed segments keep their file handle, so that a
// flush started just before a roll still finds its file open.
const keepOpen = 8

// Log is not safe for concurrent use; the partition serialises access.
type Log struct {
	dir       string
	opt       Options
	segs      []*segment // ascending; the last one is active
	leo       int64
	epochs    []EpochStart
	producers map[int64]ProducerState
}

// Open loads (or creates) the log in dir.
func Open(dir string, opt Options) (*Log, error) {
	opt.fill()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	l := &Log{dir: dir, opt: opt, producers: map[int64]ProducerState{}}
	bases, err := listSegments(dir)
	if err != nil {
		return nil, err
	}
	if len(bases) == 0 {
		s, err := createSegment(dir, 0)
		if err != nil {
			return nil, err
		}
		l.segs = []*segment{s}
		return l, nil
	}
	var scannedEpochs []EpochStart
	noteScanned := func(r proto.Record) {
		if n := len(scannedEpochs); n == 0 || scannedEpochs[n-1].Epoch != r.Epoch {
			scannedEpochs = append(scannedEpochs, EpochStart{r.Epoch, r.Offset})
		}
	}
	for i, base := range bases {
		s := &segment{base: base}
		s.logPath, s.idxPath = segmentPaths(dir, base)
		last := i == len(bases)-1
		st, err := os.Stat(s.logPath)
		if err != nil {
			return nil, err
		}
		if !last {
			s.size, s.next = st.Size(), bases[i+1]
			if s.loadIndex() {
				l.segs = append(l.segs, s)
				continue
			}
		}
		// Active segment, or a sealed one without a usable index: scan it.
		if err := s.recoverFromFile(opt.IndexIntervalBytes, nil); err != nil {
			return nil, err
		}
		if !last && s.next != bases[i+1] {
			// Corruption inside a sealed segment: everything after it is
			// unreachable. Keep the valid prefix and drop the rest.
			for _, b := range bases[i+1:] {
				lp, ip := segmentPaths(dir, b)
				os.Remove(lp)
				os.Remove(ip)
			}
			last = true
		}
		if last {
			if err := os.Truncate(s.logPath, s.size); err != nil {
				return nil, err
			}
		}
		if err := s.writeIndexFile(); err != nil {
			return nil, err
		}
		l.segs = append(l.segs, s)
		if last {
			break
		}
	}
	act := l.active()
	if err := act.activate(); err != nil {
		return nil, err
	}
	l.leo = act.next
	if err := l.loadEpochs(noteScanned); err != nil {
		return nil, err
	}
	l.rebuildProducers()
	return l, nil
}

func (l *Log) active() *segment { return l.segs[len(l.segs)-1] }

// LEO is the log end offset: the offset the next record will get.
func (l *Log) LEO() int64 { return l.leo }

// LogStart is the first offset still on disk.
func (l *Log) LogStart() int64 { return l.segs[0].base }

// Segments is the number of segment files.
func (l *Log) Segments() int { return len(l.segs) }

// Size is the total size of the log files in bytes.
func (l *Log) Size() int64 {
	var n int64
	for _, s := range l.segs {
		n += s.size
	}
	return n
}

// ---------------------------------------------------------------- epochs

func (l *Log) epochPath() string { return filepath.Join(l.dir, "epochs.json") }

func (l *Log) saveEpochs() error {
	b, _ := json.Marshal(l.epochs)
	tmp := l.epochPath() + ".tmp"
	if err := os.WriteFile(tmp, b, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, l.epochPath())
}

// loadEpochs restores the epoch cache from its checkpoint. A missing or
// inconsistent checkpoint is rebuilt by scanning every segment. Epochs seen
// while scanning the active segment (written after the last checkpoint) are
// merged in.
func (l *Log) loadEpochs(scannedActive func(proto.Record)) error {
	var cp []EpochStart
	data, err := os.ReadFile(l.epochPath())
	ok := err == nil && json.Unmarshal(data, &cp) == nil && validEpochs(cp, l.LogStart(), l.leo)
	if !ok {
		l.epochs = nil
		return l.rescanEpochs()
	}
	l.epochs = cp
	// Records of the active segment may carry a newer epoch than the checkpoint.
	act := l.active()
	var tail []EpochStart
	err = act.scan(0, func(r recordAt) bool {
		if n := len(tail); n == 0 || tail[n-1].Epoch != r.rec.Epoch {
			tail = append(tail, EpochStart{r.rec.Epoch, r.rec.Offset})
		}
		return true
	})
	if err != nil && !errors.Is(err, errCorrupt) {
		return err
	}
	changed := false
	for _, e := range tail {
		if n := len(l.epochs); n == 0 || e.Epoch > l.epochs[n-1].Epoch {
			l.epochs = append(l.epochs, e)
			changed = true
		}
	}
	if changed {
		return l.saveEpochs()
	}
	return nil
}

func validEpochs(cp []EpochStart, logStart, leo int64) bool {
	for i, e := range cp {
		if e.Start >= leo && leo > logStart {
			return false
		}
		if i > 0 && (e.Start <= cp[i-1].Start || e.Epoch <= cp[i-1].Epoch) {
			return false
		}
	}
	return len(cp) > 0 || leo == logStart
}

func (l *Log) rescanEpochs() error {
	l.epochs = nil
	for _, s := range l.segs {
		err := s.scan(0, func(r recordAt) bool {
			l.noteEpochMem(r.rec.Epoch, r.rec.Offset)
			return true
		})
		if err != nil && !errors.Is(err, errCorrupt) {
			return err
		}
	}
	return l.saveEpochs()
}

func (l *Log) noteEpochMem(epoch uint64, offset int64) bool {
	if len(l.epochs) == 0 || l.epochs[len(l.epochs)-1].Epoch != epoch {
		l.epochs = append(l.epochs, EpochStart{Epoch: epoch, Start: offset})
		return true
	}
	return false
}

// LastEpoch is the epoch of the last record (0 for an empty log).
func (l *Log) LastEpoch() uint64 {
	if len(l.epochs) == 0 {
		return 0
	}
	return l.epochs[len(l.epochs)-1].Epoch
}

// EpochStartOffset is where epoch e begins, or LEO if it has no records yet.
func (l *Log) EpochStartOffset(e uint64) int64 {
	for _, es := range l.epochs {
		if es.Epoch == e {
			return es.Start
		}
	}
	return l.LEO()
}

// EndOffsetFor answers OffsetForLeaderEpoch: the largest epoch <= e present
// in the log and the offset where it ends (the next epoch's start, or LEO).
// If no such epoch exists the answer is (0, 0): truncate everything.
func (l *Log) EndOffsetFor(e uint64) (uint64, int64) {
	for i := len(l.epochs) - 1; i >= 0; i-- {
		if l.epochs[i].Epoch <= e {
			if i+1 < len(l.epochs) {
				return l.epochs[i].Epoch, l.epochs[i+1].Start
			}
			return l.epochs[i].Epoch, l.LEO()
		}
	}
	if len(l.epochs) > 0 {
		return 0, l.epochs[0].Start
	}
	return 0, l.LogStart()
}

// ---------------------------------------------------------------- producers

// Producer returns the last write of an idempotent producer.
func (l *Log) Producer(pid int64) (ProducerState, bool) {
	st, ok := l.producers[pid]
	return st, ok
}

// rebuildProducers recomputes the producer table from the log tail.
func (l *Log) rebuildProducers() {
	l.producers = map[int64]ProducerState{}
	from := max(l.LogStart(), l.leo-producerWindow)
	for from < l.leo {
		recs, err := l.Read(from, l.leo, 10_000)
		if err != nil || len(recs) == 0 {
			return
		}
		for _, r := range recs {
			if r.PID != 0 {
				l.producers[r.PID] = ProducerState{LastSeq: r.Seq, LastOffset: r.Offset}
			}
		}
		from = recs[len(recs)-1].Offset + 1
	}
}

// ---------------------------------------------------------------- append

// Append writes records as leader under epoch, assigning offsets. pid and
// baseSeq (both 0 for a non-idempotent producer) are stored with each record:
// record i gets sequence baseSeq+i. It returns the first offset. Data reaches
// the OS; call Sync for disk durability.
func (l *Log) Append(epoch uint64, pid, baseSeq int64, kvs []proto.KV) (int64, error) {
	base := l.LEO()
	recs := make([]proto.Record, len(kvs))
	for i, kv := range kvs {
		recs[i] = proto.Record{Offset: base + int64(i), Epoch: epoch, Key: kv.Key, Value: kv.Value, Ts: kv.Ts, Last: i == len(kvs)-1}
		if pid != 0 {
			recs[i].PID, recs[i].Seq = pid, baseSeq+int64(i)
		}
	}
	return base, l.AppendRecords(recs)
}

// AppendRecords writes records that already carry offsets (a follower copying
// the leader). They must start at LEO and be contiguous.
func (l *Log) AppendRecords(recs []proto.Record) error {
	if len(recs) == 0 {
		return nil
	}
	for i, r := range recs {
		if r.Offset != l.leo+int64(i) {
			return fmt.Errorf("storage: append offset %d at LEO %d", r.Offset, l.leo+int64(i))
		}
	}
	act := l.active()
	var buf []byte
	var pending []indexEntry
	flush := func() error {
		if len(buf) > 0 {
			if _, err := act.f.WriteAt(buf, act.size); err != nil {
				return err
			}
			act.size += int64(len(buf))
		}
		if len(pending) > 0 {
			if err := act.appendIndex(pending); err != nil {
				return err
			}
			act.idx = append(act.idx, pending...)
		}
		buf, pending = buf[:0], pending[:0]
		return nil
	}
	for _, r := range recs {
		frame := encode(r)
		if act.size+int64(len(buf))+int64(len(frame)) > l.opt.SegmentBytes && r.Offset > act.base {
			if err := flush(); err != nil {
				return err
			}
			act.next = r.Offset
			if err := l.roll(); err != nil {
				return err
			}
			act = l.active()
		}
		if r.Offset == act.base || act.sinceIdx >= l.opt.IndexIntervalBytes {
			pending = append(pending, indexEntry{r.Offset, act.size + int64(len(buf))})
			act.sinceIdx = 0
		}
		act.sinceIdx += int64(len(frame))
		buf = append(buf, frame...)
	}
	if err := flush(); err != nil {
		return err
	}
	last := recs[len(recs)-1].Offset
	act.next = last + 1
	l.leo = last + 1
	changed := false
	for _, r := range recs {
		changed = l.noteEpochMem(r.Epoch, r.Offset) || changed
		if r.PID != 0 {
			l.producers[r.PID] = ProducerState{LastSeq: r.Seq, LastOffset: r.Offset}
		}
	}
	if changed {
		return l.saveEpochs()
	}
	return nil
}

// roll seals the active segment and starts a new one at the current end.
func (l *Log) roll() error {
	old := l.active()
	if err := old.f.Sync(); err != nil {
		return err
	}
	old.closeIndex()
	s, err := createSegment(l.dir, old.next)
	if err != nil {
		return err
	}
	l.segs = append(l.segs, s)
	if n := len(l.segs) - 1 - keepOpen; n >= 0 && l.segs[n].f != nil {
		l.segs[n].f.Close()
		l.segs[n].f = nil
	}
	return nil
}

// ---------------------------------------------------------------- read

// Read returns up to max records with from <= offset < upto.
func (l *Log) Read(from, upto int64, max int) ([]proto.Record, error) {
	upto = min(upto, l.leo)
	if from >= upto {
		return nil, nil
	}
	if from < l.LogStart() {
		return nil, ErrBeforeStart
	}
	if from < 0 {
		return nil, nil
	}
	out := make([]proto.Record, 0, min(int64(max), upto-from))
	si := sort.Search(len(l.segs), func(i int) bool { return l.segs[i].base > from }) - 1
	for ; si < len(l.segs) && len(out) < max; si++ {
		s := l.segs[si]
		if from >= s.next {
			continue
		}
		if err := l.readSegment(s, from, upto, max, &out); err != nil {
			return nil, err
		}
		if len(out) > 0 {
			from = out[len(out)-1].Offset + 1
		}
	}
	return out, nil
}

func (l *Log) readSegment(s *segment, from, upto int64, max int, out *[]proto.Record) error {
	start := len(*out)
	for attempt := 0; ; attempt++ {
		ent := s.lookup(from)
		first := true
		bad := false
		err := s.scan(ent.pos, func(r recordAt) bool {
			if first {
				first = false
				if r.rec.Offset != ent.offset {
					bad = true // the index points into the wrong place
					return false
				}
			}
			if r.rec.Offset < from {
				return true
			}
			if r.rec.Offset >= upto || len(*out) >= max {
				return false
			}
			*out = append(*out, r.rec)
			return true
		})
		if (bad || (first && err != nil)) && attempt == 0 {
			// The index pointed into the middle of a frame (or past the data):
			// rebuild it by scanning the segment, then retry once.
			*out = (*out)[:start]
			if rerr := s.recoverFromFile(l.opt.IndexIntervalBytes, nil); rerr != nil {
				return rerr
			}
			continue
		}
		return err
	}
}

// ---------------------------------------------------------------- truncate, reset

// Truncate removes every record at or after offset to.
func (l *Log) Truncate(to int64) error {
	if to >= l.leo {
		return nil
	}
	if to <= l.LogStart() {
		return l.Reset(max(to, 0))
	}
	i := sort.Search(len(l.segs), func(i int) bool { return l.segs[i].base > to }) - 1
	for _, s := range l.segs[i+1:] {
		s.remove()
	}
	l.segs = l.segs[:i+1]
	s := l.segs[i]
	if s.base == to { // the cut is exactly at a segment boundary: drop it too
		s.remove()
		l.segs = l.segs[:i]
		s = l.segs[i-1]
	} else {
		pos := int64(-1)
		ent := s.lookup(to)
		err := s.scan(ent.pos, func(r recordAt) bool {
			if r.rec.Offset == to {
				pos = r.pos
				return false
			}
			return true
		})
		if pos < 0 {
			return fmt.Errorf("storage: cannot locate offset %d in segment %d (%v)", to, s.base, err)
		}
		if err := s.activateTruncate(pos, to); err != nil {
			return err
		}
	}
	if err := s.activate(); err != nil {
		return err
	}
	l.leo = to
	for len(l.epochs) > 0 && l.epochs[len(l.epochs)-1].Start >= to {
		l.epochs = l.epochs[:len(l.epochs)-1]
	}
	if err := l.saveEpochs(); err != nil {
		return err
	}
	l.rebuildProducers()
	return nil
}

// activateTruncate cuts the segment at file position pos (offset to).
func (s *segment) activateTruncate(pos, to int64) error {
	s.closeAll()
	if err := os.Truncate(s.logPath, pos); err != nil {
		return err
	}
	s.size, s.next, s.sinceIdx = pos, to, 0
	n := sort.Search(len(s.idx), func(i int) bool { return s.idx[i].offset >= to })
	s.idx = s.idx[:n]
	return s.writeIndexFile()
}

// Reset deletes every record and restarts the log empty at offset start. A
// follower does this when the leader's log begins after the follower's end
// (retention deleted what the follower still needs).
func (l *Log) Reset(start int64) error {
	for _, s := range l.segs {
		s.remove()
	}
	s, err := createSegment(l.dir, start)
	if err != nil {
		return err
	}
	l.segs, l.leo, l.epochs = []*segment{s}, start, nil
	l.producers = map[int64]ProducerState{}
	return l.saveEpochs()
}

// ---------------------------------------------------------------- retention

// EnforceRetention deletes the oldest sealed segments that fall outside the
// retention limits. It never deletes the active segment, and never a segment
// holding any record at or above safe (pass the high watermark: only
// committed data is ever deleted). It returns how many segments it removed.
func (l *Log) EnforceRetention(now time.Time, safe int64) (int, error) {
	removed := 0
	for len(l.segs) > 1 {
		s := l.segs[0]
		if s.next > safe {
			break
		}
		expired := false
		if l.opt.RetentionTime > 0 {
			if st, err := os.Stat(s.logPath); err == nil {
				expired = now.Sub(st.ModTime()) > l.opt.RetentionTime
			}
		}
		oversize := l.opt.RetentionBytes > 0 && l.Size() > l.opt.RetentionBytes
		if !expired && !oversize {
			break
		}
		s.remove()
		l.segs = l.segs[1:]
		removed++
	}
	if removed > 0 {
		start := l.LogStart()
		for len(l.epochs) > 1 && l.epochs[1].Start <= start {
			l.epochs = l.epochs[1:]
		}
		if err := l.saveEpochs(); err != nil {
			return removed, err
		}
	}
	return removed, nil
}

// ---------------------------------------------------------------- misc

func (l *Log) Sync() error { return l.active().f.Sync() }

// File exposes the active segment's file for batched fsyncs. Sealed segments
// are synced when they are sealed.
func (l *Log) File() *os.File { return l.active().f }

func (l *Log) Close() error {
	for _, s := range l.segs {
		s.closeAll()
	}
	return nil
}

// Digest hashes offsets, keys and values of records in [from, upto), so
// replicas can be compared. from is raised to the log start.
func (l *Log) Digest(from, upto int64) (string, error) {
	h := sha256.New()
	const chunk = 4096
	upto = min(upto, l.leo)
	for off := max(from, l.LogStart()); off < upto; {
		recs, err := l.Read(off, upto, chunk)
		if err != nil {
			return "", err
		}
		if len(recs) == 0 {
			break
		}
		for _, r := range recs {
			fmt.Fprintf(h, "%d|%s|%s\n", r.Offset, r.Key, r.Value)
		}
		off = recs[len(recs)-1].Offset + 1
	}
	return hex.EncodeToString(h.Sum(nil))[:16], nil
}

// contiguous reports whether the segments tile the offset space without gaps
// (used by tests).
func (l *Log) contiguous() bool {
	for i := 1; i < len(l.segs); i++ {
		if l.segs[i].base != l.segs[i-1].next {
			return false
		}
	}
	return slices.IsSortedFunc(l.segs, func(a, b *segment) int { return int(a.base - b.base) })
}
