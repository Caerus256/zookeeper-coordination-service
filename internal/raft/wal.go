package raft

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
)

// The log file inside a node's data dir.
const walFile = "raft.wal"

// Each record is [u32 len][u32 crc32c(payload)][payload]. The payload is a
// type byte and then a big-endian body.
const recordHeader = 8

// A record bigger than this can only be garbage, so loading stops there.
const maxRecord = 64 << 20

const (
	recHardState byte = 1 // term u64, vote i64
	recEntry     byte = 2 // index u64, term u64, hasData u8, data
	recTruncate  byte = 3 // from u64
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// FileStorage keeps Raft's state in one append-only file, and a copy in
// memory for LoadState. Every call is on disk (fsynced, unless fsync is off)
// before it returns.
type FileStorage struct {
	mu    sync.Mutex
	f     *os.File
	fsync bool
	mem   MemStorage // what the file says, replayed
}

// OpenFileStorage opens (or creates) the log in dir. If the file ends with a
// half-written or corrupt record, from a crash in the middle of a write,
// everything from there on is cut off and we carry on from the last good
// record.
func OpenFileStorage(dir string, fsync bool) (*FileStorage, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("raft: creating %s: %w", dir, err)
	}
	path := filepath.Join(dir, walFile)
	_, statErr := os.Stat(path)
	created := errors.Is(statErr, os.ErrNotExist)

	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_APPEND, 0o644)
	if err != nil {
		return nil, fmt.Errorf("raft: opening %s: %w", path, err)
	}
	s := &FileStorage{f: f, fsync: fsync}
	if err := s.load(path); err != nil {
		f.Close()
		return nil, err
	}
	if created && fsync {
		// The new file's name only survives a crash once the directory is synced.
		if err := syncDir(dir); err != nil {
			f.Close()
			return nil, err
		}
	}
	return s, nil
}

func (s *FileStorage) load(path string) error {
	raw, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("raft: reading %s: %w", path, err)
	}
	good := 0
	for good < len(raw) {
		payload, ok := nextRecord(raw[good:])
		if !ok || s.replay(payload) != nil {
			break
		}
		good += recordHeader + len(payload)
	}
	if good < len(raw) {
		slog.Warn("raft: cutting off a damaged end of the log", "file", path, "kept_bytes", good, "dropped_bytes", len(raw)-good)
		if err := s.f.Truncate(int64(good)); err != nil {
			return fmt.Errorf("raft: cutting off the damaged end of %s: %w", path, err)
		}
		if err := s.f.Sync(); err != nil {
			return fmt.Errorf("raft: syncing %s: %w", path, err)
		}
	}
	return nil
}

// nextRecord returns the payload of the record at the start of b, or false
// if it's cut short or its checksum doesn't match.
func nextRecord(b []byte) ([]byte, bool) {
	if len(b) < recordHeader {
		return nil, false
	}
	n := binary.BigEndian.Uint32(b)
	if n == 0 || n > maxRecord || uint64(len(b)-recordHeader) < uint64(n) {
		return nil, false
	}
	payload := b[recordHeader : recordHeader+int(n)]
	if crc32.Checksum(payload, crcTable) != binary.BigEndian.Uint32(b[4:]) {
		return nil, false
	}
	return payload, true
}

// replay applies one record to the in-memory copy.
func (s *FileStorage) replay(p []byte) error {
	bad := errors.New("raft: malformed record")
	switch p[0] {
	case recHardState:
		if len(p) != 17 {
			return bad
		}
		s.mem.hs = HardState{Term: binary.BigEndian.Uint64(p[1:]), VotedFor: int(int64(binary.BigEndian.Uint64(p[9:])))}
	case recEntry:
		if len(p) < 18 {
			return bad
		}
		e := Entry{Index: binary.BigEndian.Uint64(p[1:]), Term: binary.BigEndian.Uint64(p[9:])}
		if p[17] == 1 {
			e.Data = append([]byte{}, p[18:]...)
		}
		// An entry replaces anything at or after its index. Only truncate when
		// there is something to replace, since TruncateFrom scans the whole
		// log and doing that for every record made loading quadratic.
		if n := len(s.mem.entries); n > 0 && s.mem.entries[n-1].Index >= e.Index {
			s.mem.TruncateFrom(e.Index)
		}
		s.mem.entries = append(s.mem.entries, e)
	case recTruncate:
		if len(p) != 9 {
			return bad
		}
		s.mem.TruncateFrom(binary.BigEndian.Uint64(p[1:]))
	default:
		return bad
	}
	return nil
}

func appendRecord(buf []byte, payload []byte) []byte {
	buf = binary.BigEndian.AppendUint32(buf, uint32(len(payload)))
	buf = binary.BigEndian.AppendUint32(buf, crc32.Checksum(payload, crcTable))
	return append(buf, payload...)
}

// write puts records on disk with one write and one fsync.
func (s *FileStorage) write(buf []byte) error {
	if _, err := s.f.Write(buf); err != nil {
		return fmt.Errorf("raft: writing the log: %w", err)
	}
	if s.fsync {
		if err := s.f.Sync(); err != nil {
			return fmt.Errorf("raft: syncing the log: %w", err)
		}
	}
	return nil
}

func (s *FileStorage) LoadState() (HardState, []Entry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.mem.LoadState()
}

func (s *FileStorage) SaveHardState(hs HardState) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	p := []byte{recHardState}
	p = binary.BigEndian.AppendUint64(p, hs.Term)
	p = binary.BigEndian.AppendUint64(p, uint64(int64(hs.VotedFor)))
	if err := s.write(appendRecord(nil, p)); err != nil {
		return err
	}
	return s.mem.SaveHardState(hs)
}

func (s *FileStorage) Append(es []Entry) error {
	if len(es) == 0 {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var buf []byte
	for _, e := range es {
		p := []byte{recEntry}
		p = binary.BigEndian.AppendUint64(p, e.Index)
		p = binary.BigEndian.AppendUint64(p, e.Term)
		if e.Data == nil {
			p = append(p, 0) // a leader's no-op, which is not the same as empty data
		} else {
			p = append(append(p, 1), e.Data...)
		}
		buf = appendRecord(buf, p)
	}
	if err := s.write(buf); err != nil {
		return err
	}
	return s.mem.Append(es)
}

func (s *FileStorage) TruncateFrom(index uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	p := binary.BigEndian.AppendUint64([]byte{recTruncate}, index)
	if err := s.write(appendRecord(nil, p)); err != nil {
		return err
	}
	return s.mem.TruncateFrom(index)
}

func (s *FileStorage) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.f.Close()
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return fmt.Errorf("raft: opening %s to sync it: %w", dir, err)
	}
	defer d.Close()
	if err := d.Sync(); err != nil {
		return fmt.Errorf("raft: syncing %s: %w", dir, err)
	}
	return nil
}
