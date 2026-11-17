package storage

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"

	"github.com/kelyonn/cerberus/internal/raft"
)

// On-disk layout, one directory per node (ARCHITECTURE.md §4):
//
//	hardstate        currentTerm, votedFor, commit + crc, replaced atomically
//	snapshot         latest snapshot + crc, replaced atomically
//	log/NNNNNN.log   append-only segments of [len u32][crc32 u32][payload]
//
// Record payloads start with a kind byte: recEntry or recReset. A log record
// whose index is at or below the stored tail overwrites that suffix, so
// conflict resolution needs no in-place truncation and a crash can never leave
// a half-truncated file — only, at worst, a torn final record, which the CRC
// detects and recovery cuts off. A torn record was never acknowledged (the
// fsync had not returned), so dropping it loses nothing a client was told.
const (
	recEntry byte = 1
	recReset byte = 2

	frameHeader = 8
	// maxRecord bounds a single record so a corrupt length cannot make
	// recovery allocate gigabytes.
	maxRecord = 64 << 20

	DefaultSegmentBytes = 4 << 20
)

// File is the durable Storage. Every mutating method fsyncs before returning.
type File struct {
	mu  sync.Mutex
	dir string
	v   *view
	hs  raft.HardState

	segMax int64
	segs   []segInfo // ordered; last is the active segment
	active *os.File
	size   int64
	closed bool
}

type segInfo struct {
	num      int
	maxIndex uint64
}

// OpenFile opens (creating if needed) the storage directory and recovers state.
func OpenFile(dir string) (*File, error) { return openFile(dir, DefaultSegmentBytes) }

func openFile(dir string, segMax int64) (*File, error) {
	if err := os.MkdirAll(filepath.Join(dir, "log"), 0o755); err != nil {
		return nil, fmt.Errorf("storage: creating %s: %w", dir, err)
	}
	f := &File{dir: dir, v: newView(), segMax: segMax}
	if err := f.recover(); err != nil {
		return nil, err
	}
	return f, nil
}

func (f *File) logDir() string { return filepath.Join(f.dir, "log") }
func (f *File) segPath(n int) string {
	return filepath.Join(f.logDir(), fmt.Sprintf("%06d.log", n))
}

// --- recovery ---------------------------------------------------------------

func (f *File) recover() error {
	hs, err := readHardState(filepath.Join(f.dir, "hardstate"))
	if err != nil {
		return err
	}
	f.hs = hs

	snap, err := readSnapshot(filepath.Join(f.dir, "snapshot"))
	if err != nil {
		return err
	}
	nums, err := f.listSegments()
	if err != nil {
		return err
	}
	for i, n := range nums {
		last := i == len(nums)-1
		maxIdx, err := f.replaySegment(n, last)
		if err != nil {
			return err
		}
		f.segs = append(f.segs, segInfo{num: n, maxIndex: maxIdx})
	}

	// A snapshot is saved before the log is reconciled with it, so a crash in
	// between leaves entries the snapshot already covers. Reconcile now.
	if snap != nil {
		f.v.applySnapshot(*snap)
	}

	if len(f.segs) == 0 {
		f.segs = append(f.segs, segInfo{num: 1})
	}
	cur := f.segs[len(f.segs)-1]
	fh, err := os.OpenFile(f.segPath(cur.num), os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return fmt.Errorf("storage: opening active segment: %w", err)
	}
	st, err := fh.Stat()
	if err != nil {
		return fmt.Errorf("storage: stat active segment: %w", err)
	}
	f.active, f.size = fh, st.Size()
	return syncDir(f.logDir())
}

func (f *File) listSegments() ([]int, error) {
	ents, err := os.ReadDir(f.logDir())
	if err != nil {
		return nil, fmt.Errorf("storage: listing log dir: %w", err)
	}
	var nums []int
	for _, e := range ents {
		name, ok := strings.CutSuffix(e.Name(), ".log")
		if !ok {
			continue
		}
		n, err := strconv.Atoi(name)
		if err != nil {
			continue
		}
		nums = append(nums, n)
	}
	sort.Ints(nums)
	return nums, nil
}

// replaySegment feeds one segment's records into the view. In the final segment
// a bad or short record is a torn write: the file is truncated there. In any
// earlier segment it is real corruption, because later segments exist, which
// means that segment was complete and fsync'd.
func (f *File) replaySegment(num int, last bool) (uint64, error) {
	path := f.segPath(num)
	fh, err := os.OpenFile(path, os.O_RDWR, 0o644)
	if err != nil {
		return 0, fmt.Errorf("storage: opening %s: %w", path, err)
	}
	defer fh.Close()

	r := bufio.NewReader(fh)
	var good int64
	var maxIdx uint64
	for {
		payload, n, err := readFrame(r)
		if err == io.EOF {
			break
		}
		if err != nil {
			if !last {
				return 0, fmt.Errorf("storage: corrupt record in non-final segment %s at offset %d: %w", path, good, err)
			}
			// Torn write at the tail: cut it off.
			if terr := fh.Truncate(good); terr != nil {
				return 0, fmt.Errorf("storage: truncating torn tail of %s: %w", path, terr)
			}
			if serr := fh.Sync(); serr != nil {
				return 0, fmt.Errorf("storage: syncing %s: %w", path, serr)
			}
			break
		}
		idx, err := f.applyRecord(payload)
		if err != nil {
			return 0, fmt.Errorf("storage: %s at offset %d: %w", path, good, err)
		}
		maxIdx = max(maxIdx, idx)
		good += n
	}
	return maxIdx, nil
}

func (f *File) applyRecord(p []byte) (uint64, error) {
	if len(p) == 0 {
		return 0, errors.New("empty record")
	}
	switch p[0] {
	case recEntry:
		e, err := decodeEntry(p[1:])
		if err != nil {
			return 0, err
		}
		return e.Index, f.v.put(e)
	case recReset:
		if len(p) != 9 {
			return 0, errors.New("bad reset record")
		}
		idx := binary.BigEndian.Uint64(p[1:])
		f.v.resetTo(idx)
		return idx, nil
	}
	return 0, fmt.Errorf("unknown record kind %d", p[0])
}

// --- framing ----------------------------------------------------------------

func frame(payload []byte) []byte {
	b := make([]byte, frameHeader+len(payload))
	binary.BigEndian.PutUint32(b[0:], uint32(len(payload)))
	binary.BigEndian.PutUint32(b[4:], crc32.ChecksumIEEE(payload))
	copy(b[frameHeader:], payload)
	return b
}

// readFrame returns the payload and the total bytes consumed. io.EOF means a
// clean end; any other error means a torn or corrupt record.
func readFrame(r *bufio.Reader) ([]byte, int64, error) {
	var hdr [frameHeader]byte
	n, err := io.ReadFull(r, hdr[:])
	if err == io.EOF && n == 0 {
		return nil, 0, io.EOF
	}
	if err != nil {
		return nil, 0, fmt.Errorf("short header: %w", err)
	}
	l := binary.BigEndian.Uint32(hdr[0:])
	if l > maxRecord {
		return nil, 0, fmt.Errorf("record length %d exceeds limit", l)
	}
	payload := make([]byte, l)
	if _, err := io.ReadFull(r, payload); err != nil {
		return nil, 0, fmt.Errorf("short payload: %w", err)
	}
	if crc32.ChecksumIEEE(payload) != binary.BigEndian.Uint32(hdr[4:]) {
		return nil, 0, errors.New("crc mismatch")
	}
	return payload, int64(frameHeader) + int64(l), nil
}

// --- Storage ----------------------------------------------------------------

func (f *File) InitialState() (raft.HardState, *raft.Snapshot, []raft.Entry, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var snap *raft.Snapshot
	if f.v.snap != nil {
		cp := *f.v.snap
		snap = &cp
	}
	return f.hs, snap, f.v.copyEntries(), nil
}

func (f *File) SetHardState(hs raft.HardState) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return errors.New("storage: closed")
	}
	if err := writeFileAtomic(filepath.Join(f.dir, "hardstate"), encodeHardState(hs)); err != nil {
		return fmt.Errorf("storage: writing hardstate: %w", err)
	}
	f.hs = hs
	return nil
}

func (f *File) Append(ents []raft.Entry) error {
	if len(ents) == 0 {
		return nil
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return errors.New("storage: closed")
	}
	var buf []byte
	var maxIdx uint64
	for _, e := range ents {
		if err := f.v.put(e); err != nil {
			return err
		}
		buf = append(buf, frame(append([]byte{recEntry}, encodeEntry(e)...))...)
		maxIdx = max(maxIdx, e.Index)
	}
	return f.write(buf, maxIdx)
}

// write appends already-framed bytes to the active segment and fsyncs.
func (f *File) write(buf []byte, maxIdx uint64) error {
	if f.size > 0 && f.size+int64(len(buf)) > f.segMax {
		if err := f.roll(); err != nil {
			return err
		}
	}
	if _, err := f.active.Write(buf); err != nil {
		return fmt.Errorf("storage: writing log: %w", err)
	}
	if err := f.active.Sync(); err != nil {
		return fmt.Errorf("storage: fsync log: %w", err)
	}
	f.size += int64(len(buf))
	cur := &f.segs[len(f.segs)-1]
	cur.maxIndex = max(cur.maxIndex, maxIdx)
	return nil
}

func (f *File) roll() error {
	if err := f.active.Close(); err != nil {
		return fmt.Errorf("storage: closing segment: %w", err)
	}
	next := f.segs[len(f.segs)-1].num + 1
	fh, err := os.OpenFile(f.segPath(next), os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return fmt.Errorf("storage: creating segment: %w", err)
	}
	if err := syncDir(f.logDir()); err != nil {
		return err
	}
	f.active, f.size = fh, 0
	f.segs = append(f.segs, segInfo{num: next})
	return nil
}

func (f *File) SaveSnapshot(s raft.Snapshot) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return errors.New("storage: closed")
	}
	// Snapshot first, durably. If we crash before the log catches up, recovery
	// reconciles the two (see recover).
	if err := writeFileAtomic(filepath.Join(f.dir, "snapshot"), encodeSnapshot(s)); err != nil {
		return fmt.Errorf("storage: writing snapshot: %w", err)
	}
	if f.v.applySnapshot(s) {
		// The log was discarded, not just trimmed. Record that in the stream so
		// a replay does not resurrect the stale entries before it.
		p := make([]byte, 9)
		p[0] = recReset
		binary.BigEndian.PutUint64(p[1:], s.Index)
		if err := f.write(frame(p), s.Index); err != nil {
			return err
		}
	}
	// Segments holding only covered entries are garbage.
	keep := f.segs[:0:0]
	for i, sg := range f.segs {
		if i < len(f.segs)-1 && sg.maxIndex <= s.Index {
			if err := os.Remove(f.segPath(sg.num)); err != nil && !errors.Is(err, os.ErrNotExist) {
				return fmt.Errorf("storage: removing segment: %w", err)
			}
			continue
		}
		keep = append(keep, sg)
	}
	f.segs = keep
	return syncDir(f.logDir())
}

func (f *File) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return nil
	}
	f.closed = true
	return f.active.Close()
}

// --- hardstate and snapshot files -------------------------------------------

func encodeHardState(hs raft.HardState) []byte {
	b := make([]byte, 24)
	binary.BigEndian.PutUint64(b[0:], hs.Term)
	binary.BigEndian.PutUint64(b[8:], hs.Vote)
	binary.BigEndian.PutUint64(b[16:], hs.Commit)
	return frame(b)
}

func readHardState(path string) (raft.HardState, error) {
	b, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return raft.HardState{}, nil
	}
	if err != nil {
		return raft.HardState{}, fmt.Errorf("storage: reading hardstate: %w", err)
	}
	p, _, err := readFrame(bufio.NewReader(strings.NewReader(string(b))))
	if err != nil || len(p) != 24 {
		return raft.HardState{}, fmt.Errorf("storage: corrupt hardstate file: %v", err)
	}
	return raft.HardState{
		Term:   binary.BigEndian.Uint64(p[0:]),
		Vote:   binary.BigEndian.Uint64(p[8:]),
		Commit: binary.BigEndian.Uint64(p[16:]),
	}, nil
}

func encodeSnapshot(s raft.Snapshot) []byte {
	var b []byte
	b = binary.BigEndian.AppendUint64(b, s.Index)
	b = binary.BigEndian.AppendUint64(b, s.Term)
	for _, ids := range [][]uint64{s.Conf.Voters, s.Conf.Learners} {
		b = binary.BigEndian.AppendUint32(b, uint32(len(ids)))
		for _, id := range ids {
			b = binary.BigEndian.AppendUint64(b, id)
		}
	}
	b = binary.BigEndian.AppendUint32(b, uint32(len(s.Data)))
	b = append(b, s.Data...)
	return frame(b)
}

func readSnapshot(path string) (*raft.Snapshot, error) {
	b, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("storage: reading snapshot: %w", err)
	}
	p, _, err := readFrame(bufio.NewReader(strings.NewReader(string(b))))
	if err != nil {
		return nil, fmt.Errorf("storage: corrupt snapshot file: %w", err)
	}
	s, err := decodeSnapshot(p)
	if err != nil {
		return nil, err
	}
	return &s, nil
}

func decodeSnapshot(p []byte) (raft.Snapshot, error) {
	bad := errors.New("storage: malformed snapshot")
	if len(p) < 16 {
		return raft.Snapshot{}, bad
	}
	s := raft.Snapshot{Index: binary.BigEndian.Uint64(p[0:]), Term: binary.BigEndian.Uint64(p[8:])}
	p = p[16:]
	for _, dst := range []*[]uint64{&s.Conf.Voters, &s.Conf.Learners} {
		if len(p) < 4 {
			return raft.Snapshot{}, bad
		}
		n := int(binary.BigEndian.Uint32(p))
		p = p[4:]
		if len(p) < n*8 {
			return raft.Snapshot{}, bad
		}
		for i := 0; i < n; i++ {
			*dst = append(*dst, binary.BigEndian.Uint64(p))
			p = p[8:]
		}
	}
	if len(p) < 4 {
		return raft.Snapshot{}, bad
	}
	n := int(binary.BigEndian.Uint32(p))
	p = p[4:]
	if len(p) != n {
		return raft.Snapshot{}, bad
	}
	s.Data = slices.Clone(p)
	return s, nil
}

// writeFileAtomic replaces path with data: write a temp file, fsync it, rename
// over the target, fsync the directory. A crash at any point leaves either the
// old file or the new one, never a mix.
func writeFileAtomic(path string, data []byte) error {
	tmp := path + ".tmp"
	fh, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := fh.Write(data); err != nil {
		fh.Close()
		return err
	}
	if err := fh.Sync(); err != nil {
		fh.Close()
		return err
	}
	if err := fh.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	return syncDir(filepath.Dir(path))
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return fmt.Errorf("storage: opening dir for sync: %w", err)
	}
	defer d.Close()
	if err := d.Sync(); err != nil {
		return fmt.Errorf("storage: fsync dir: %w", err)
	}
	return nil
}
