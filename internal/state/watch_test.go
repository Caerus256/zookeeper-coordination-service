package state

import (
	"sync"
	"testing"

	"github.com/Caerus256/zookeeper-coordination-service/internal/proto"
	tu "github.com/Caerus256/zookeeper-coordination-service/internal/testutil"
)

// recorder is a Watcher that just remembers what it was told.
type recorder struct {
	mu     sync.Mutex
	events []proto.WatchEvent
}

func (r *recorder) Notify(ev proto.WatchEvent) {
	r.mu.Lock()
	r.events = append(r.events, ev)
	r.mu.Unlock()
}

func (r *recorder) got() []proto.WatchEvent {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]proto.WatchEvent(nil), r.events...)
}

func TestDataWatchFiresOnce(t *testing.T) {
	m, w := NewWatchManager(), &recorder{}
	m.Add("/a", KindData, w)
	m.Trigger("/a", proto.EventNodeDataChanged, 5)
	m.Trigger("/a", proto.EventNodeDataChanged, 6)
	tu.Eq(t, w.got(), []proto.WatchEvent{{Type: proto.EventNodeDataChanged, Path: "/a", Zxid: 5}})
}

func TestCreatedFiresDataWatch(t *testing.T) {
	m, w := NewWatchManager(), &recorder{}
	m.Add("/a", KindData, w)
	m.Trigger("/a", proto.EventNodeCreated, 1)
	tu.Eq(t, w.got(), []proto.WatchEvent{{Type: proto.EventNodeCreated, Path: "/a", Zxid: 1}})
}

func TestDeleteFiresDataAndChild(t *testing.T) {
	m, w1, w2 := NewWatchManager(), &recorder{}, &recorder{}
	m.Add("/a", KindData, w1)
	m.Add("/a", KindChild, w2)
	m.Trigger("/a", proto.EventNodeDeleted, 3)
	want := []proto.WatchEvent{{Type: proto.EventNodeDeleted, Path: "/a", Zxid: 3}}
	tu.Eq(t, w1.got(), want)
	tu.Eq(t, w2.got(), want)
}

func TestChildrenChangedOnlyChild(t *testing.T) {
	m, w1, w2 := NewWatchManager(), &recorder{}, &recorder{}
	m.Add("/a", KindData, w1)
	m.Add("/a", KindChild, w2)
	m.Trigger("/a", proto.EventNodeChildrenChanged, 4)
	tu.Eq(t, len(w1.got()), 0)
	tu.Eq(t, len(w2.got()), 1)
	tu.Eq(t, m.Count(), 1) // the data watch is still waiting
}

func TestDuplicateRegistrationCoalesces(t *testing.T) {
	m, w := NewWatchManager(), &recorder{}
	m.Add("/a", KindData, w)
	m.Add("/a", KindData, w)
	m.Trigger("/a", proto.EventNodeDataChanged, 2)
	tu.Eq(t, len(w.got()), 1)
}

func TestRemoveWatcher(t *testing.T) {
	m, w := NewWatchManager(), &recorder{}
	m.Add("/a", KindData, w)
	m.Add("/b", KindChild, w)
	tu.Eq(t, m.Count(), 2)
	m.RemoveWatcher(w)
	m.Trigger("/a", proto.EventNodeDataChanged, 2)
	m.Trigger("/b", proto.EventNodeChildrenChanged, 3)
	tu.Eq(t, len(w.got()), 0)
	tu.Eq(t, m.Count(), 0)
}

func TestWatchesArePerPath(t *testing.T) {
	m, w := NewWatchManager(), &recorder{}
	m.Add("/a", KindData, w)
	m.Trigger("/b", proto.EventNodeDataChanged, 2)
	tu.Eq(t, len(w.got()), 0)
	tu.Eq(t, m.Count(), 1)
}

// A connection with both a data and a child watch on a deleted node gets one
// NodeDeleted, like in ZooKeeper. The client library hands it to both.
func TestDeleteNotifiesWatcherOnce(t *testing.T) {
	m, w := NewWatchManager(), &recorder{}
	m.Add("/a", KindData, w)
	m.Add("/a", KindChild, w)
	m.Trigger("/a", proto.EventNodeDeleted, 3)
	tu.Eq(t, len(w.got()), 1)
	tu.Eq(t, m.Count(), 0)
}
