package state

import (
	"strings"
	"testing"

	"github.com/Caerus256/zookeeper-coordination-service/internal/proto"
	tu "github.com/Caerus256/zookeeper-coordination-service/internal/testutil"
)

// mustCreate creates a node and fails the test if that doesn't work.
func mustCreate(t *testing.T, tr *Tree, path string, mode proto.CreateMode, zxid int64) string {
	t.Helper()
	got, code := tr.Create(path, nil, mode, 0, zxid, 0)
	tu.Eq(t, code, proto.OK)
	return got
}

func TestCreateSetsStat(t *testing.T) {
	tr := NewTree()
	path, code := tr.Create("/a", []byte("x"), proto.ModePersistent, 0, 7, 1000)
	tu.Eq(t, code, proto.OK)
	tu.Eq(t, path, "/a")

	st, ok := tr.Stat("/a")
	tu.Eq(t, ok, true)
	tu.Eq(t, st, proto.Stat{Czxid: 7, Mzxid: 7, Pzxid: 7, Ctime: 1000, Mtime: 1000, DataLength: 1})

	root, _ := tr.Stat("/")
	tu.Eq(t, root.Cversion, int32(1))
	tu.Eq(t, root.Pzxid, int64(7))
	tu.Eq(t, root.NumChildren, int32(1))
}

func TestCreateErrors(t *testing.T) {
	tr := NewTree()
	mustCreate(t, tr, "/a", proto.ModePersistent, 1)

	_, code := tr.Create("/x/y", nil, proto.ModePersistent, 0, 2, 0)
	tu.Eq(t, code, proto.ErrNoNode)
	_, code = tr.Create("/a", nil, proto.ModePersistent, 0, 3, 0)
	tu.Eq(t, code, proto.ErrNodeExists)
	_, code = tr.Create("/big", make([]byte, proto.MaxDataSize+1), proto.ModePersistent, 0, 4, 0)
	tu.Eq(t, code, proto.ErrBadArguments)
	_, code = tr.Create("bad", nil, proto.ModePersistent, 0, 5, 0)
	tu.Eq(t, code, proto.ErrBadArguments)
}

func TestSequentialNames(t *testing.T) {
	tr := NewTree()
	mustCreate(t, tr, "/q", proto.ModePersistent, 1)

	tu.Eq(t, mustCreate(t, tr, "/q/n-", proto.ModeSequential, 2), "/q/n-0000000000")
	tu.Eq(t, mustCreate(t, tr, "/q/n-", proto.ModeSequential, 3), "/q/n-0000000001")
	tu.Eq(t, tr.Delete("/q/n-0000000000", -1, 4), proto.OK)
	// the counter is the parent's cversion, which deletes bump too
	tu.Eq(t, mustCreate(t, tr, "/q/n-", proto.ModeSequential, 5), "/q/n-0000000003")
}

func TestEphemeralOwnerAndNoChildren(t *testing.T) {
	tr := NewTree()
	_, code := tr.Create("/e", nil, proto.ModeEphemeral, 42, 1, 0)
	tu.Eq(t, code, proto.OK)
	st, _ := tr.Stat("/e")
	tu.Eq(t, st.EphemeralOwner, int64(42))

	_, code = tr.Create("/e/c", nil, proto.ModePersistent, 0, 2, 0)
	tu.Eq(t, code, proto.ErrNoChildrenForEphemerals)
}

func TestSetDataVersions(t *testing.T) {
	tr := NewTree()
	mustCreate(t, tr, "/a", proto.ModePersistent, 1)

	_, code := tr.SetData("/a", []byte("v1"), 1, 2, 2000)
	tu.Eq(t, code, proto.ErrBadVersion)

	st, code := tr.SetData("/a", []byte("v1"), 0, 3, 3000)
	tu.Eq(t, code, proto.OK)
	tu.Eq(t, st.Version, int32(1))
	tu.Eq(t, st.Mzxid, int64(3))
	tu.Eq(t, st.Mtime, int64(3000))
	tu.Eq(t, st.DataLength, int32(2))

	st, code = tr.SetData("/a", []byte("v2"), -1, 4, 4000)
	tu.Eq(t, code, proto.OK)
	tu.Eq(t, st.Version, int32(2))

	root, _ := tr.Stat("/")
	tu.Eq(t, root.Pzxid, int64(1)) // only child changes move pzxid

	_, code = tr.SetData("/missing", nil, -1, 5, 0)
	tu.Eq(t, code, proto.ErrNoNode)
}

func TestDelete(t *testing.T) {
	tr := NewTree()
	mustCreate(t, tr, "/p", proto.ModePersistent, 1)
	mustCreate(t, tr, "/p/c", proto.ModePersistent, 2)

	tu.Eq(t, tr.Delete("/p", -1, 3), proto.ErrNotEmpty)
	tu.Eq(t, tr.Delete("/", -1, 4), proto.ErrBadArguments)
	tu.Eq(t, tr.Delete("/p/c", 5, 5), proto.ErrBadVersion)
	tu.Eq(t, tr.Delete("/nope", -1, 6), proto.ErrNoNode)

	before, _ := tr.Stat("/p")
	tu.Eq(t, tr.Delete("/p/c", 0, 7), proto.OK)
	after, _ := tr.Stat("/p")
	tu.Eq(t, after.Cversion, before.Cversion+1)
	tu.Eq(t, after.Pzxid, int64(7))
	tu.Eq(t, after.NumChildren, before.NumChildren-1)

	_, _, code := tr.Get("/p/c")
	tu.Eq(t, code, proto.ErrNoNode)
}

func TestChildrenSorted(t *testing.T) {
	tr := NewTree()
	for i, name := range []string{"c", "a", "b"} {
		mustCreate(t, tr, "/"+name, proto.ModePersistent, int64(i+1))
	}
	names, st, code := tr.Children("/")
	tu.Eq(t, code, proto.OK)
	tu.Eq(t, names, []string{"a", "b", "c"})
	tu.Eq(t, st.NumChildren, int32(3))

	_, _, code = tr.Children("/missing")
	tu.Eq(t, code, proto.ErrNoNode)
}

func TestDigest(t *testing.T) {
	build := func() *Tree {
		tr := NewTree()
		mustCreate(t, tr, "/a", proto.ModePersistent, 1)
		mustCreate(t, tr, "/a/b", proto.ModeSequential, 2)
		tr.SetData("/a", []byte("hello"), -1, 3, 300)
		return tr
	}
	one, two := build(), build()
	tu.Eq(t, one.Digest(), two.Digest())

	two.SetData("/a", []byte("hello"), -1, 4, 400)
	if one.Digest() == two.Digest() {
		t.Fatal("digest did not change after an extra SetData")
	}
}

// The tree must keep its own copy of the data. Otherwise a caller reusing
// its buffer would silently change a node on one replica only.
func TestCreateCopiesData(t *testing.T) {
	tr := NewTree()
	buf := []byte("orig")
	mustCreate(t, tr, "/a", proto.ModePersistent, 1)
	tr.SetData("/a", buf, -1, 2, 0)
	copy(buf, strings.Repeat("x", len(buf)))

	data, _, _ := tr.Get("/a")
	tu.Eq(t, string(data), "orig")
}
