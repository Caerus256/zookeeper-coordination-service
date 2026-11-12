package raft

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	tu "github.com/Caerus256/zookeeper-coordination-service/internal/testutil"
)

func entry(index, term uint64) Entry {
	return Entry{Index: index, Term: term, Data: cmd("e%d.%d", index, term)}
}

func openWAL(t *testing.T, dir string) *FileStorage {
	t.Helper()
	fs, err := OpenFileStorage(dir, true)
	tu.NoErr(t, err)
	t.Cleanup(func() { fs.Close() })
	return fs
}

func reload(t *testing.T, fs *FileStorage, dir string) (HardState, []Entry) {
	t.Helper()
	tu.NoErr(t, fs.Close())
	again := openWAL(t, dir)
	hs, entries, err := again.LoadState()
	tu.NoErr(t, err)
	return hs, entries
}

func TestWALRoundTrip(t *testing.T) {
	dir := t.TempDir()
	fs := openWAL(t, dir)
	tu.NoErr(t, fs.SaveHardState(HardState{Term: 3, VotedFor: 2}))
	for i := uint64(1); i <= 5; i++ {
		tu.NoErr(t, fs.Append([]Entry{entry(i, 1)}))
	}
	tu.NoErr(t, fs.TruncateFrom(4))
	tu.NoErr(t, fs.Append([]Entry{entry(4, 4), {Index: 5, Term: 4}})) // a no-op keeps nil data

	hs, entries := reload(t, fs, dir)
	tu.Eq(t, hs, HardState{Term: 3, VotedFor: 2})
	tu.Eq(t, entries, []Entry{entry(1, 1), entry(2, 1), entry(3, 1), entry(4, 4), {Index: 5, Term: 4}})
}

func TestWALEmptyDir(t *testing.T) {
	hs, entries, err := openWAL(t, filepath.Join(t.TempDir(), "new", "node")).LoadState()
	tu.NoErr(t, err)
	tu.Eq(t, hs, HardState{})
	tu.Eq(t, len(entries), 0)
}

// A crash in the middle of a write leaves half a record at the end. We keep
// everything before it and carry on writing from there.
func TestWALTornTail(t *testing.T) {
	dir := t.TempDir()
	fs := openWAL(t, dir)
	for i := uint64(1); i <= 3; i++ {
		tu.NoErr(t, fs.Append([]Entry{entry(i, 1)}))
	}
	tu.NoErr(t, fs.Close())
	f, err := os.OpenFile(filepath.Join(dir, walFile), os.O_APPEND|os.O_WRONLY, 0)
	tu.NoErr(t, err)
	_, err = f.Write([]byte{0, 0, 0, 40, 1, 2, 3})
	tu.NoErr(t, err)
	tu.NoErr(t, f.Close())

	again := openWAL(t, dir)
	_, entries, _ := again.LoadState()
	tu.Eq(t, len(entries), 3)
	tu.NoErr(t, again.Append([]Entry{entry(4, 1)}))
	_, entries = reload(t, again, dir)
	tu.Eq(t, entries, []Entry{entry(1, 1), entry(2, 1), entry(3, 1), entry(4, 1)})
}

func TestWALCorruptCRC(t *testing.T) {
	dir := t.TempDir()
	fs := openWAL(t, dir)
	for i := uint64(1); i <= 5; i++ {
		tu.NoErr(t, fs.Append([]Entry{entry(i, 1)}))
	}
	tu.NoErr(t, fs.Close())

	// Every record here has the same size, so record 3 starts at 2*size.
	path := filepath.Join(dir, walFile)
	raw, err := os.ReadFile(path)
	tu.NoErr(t, err)
	size := len(raw) / 5
	raw[2*size+recordHeader+3] ^= 0xff
	tu.NoErr(t, os.WriteFile(path, raw, 0o644))

	_, entries, _ := openWAL(t, dir).LoadState()
	tu.Eq(t, entries, []Entry{entry(1, 1), entry(2, 1)})
}

// Loading used to scan the whole log for every record, so a long log took
// tens of seconds to open (100,000 entries took about 23 s).
func TestWALLoadIsNotQuadratic(t *testing.T) {
	dir := t.TempDir()
	fs, err := OpenFileStorage(dir, false)
	tu.NoErr(t, err)
	const n = 50000
	batch := make([]Entry, 0, 1000)
	for i := uint64(1); i <= n; i++ {
		batch = append(batch, Entry{Index: i, Term: 1, Data: []byte("x")})
		if len(batch) == cap(batch) {
			tu.NoErr(t, fs.Append(batch))
			batch = batch[:0]
		}
	}
	tu.NoErr(t, fs.Close())

	start := time.Now()
	again := openWAL(t, dir)
	took := time.Since(start)
	_, entries, err := again.LoadState()
	tu.NoErr(t, err)
	tu.Eq(t, len(entries), n)
	if took > 2*time.Second {
		t.Fatalf("opening a log of %d entries took %v", n, took)
	}
}
