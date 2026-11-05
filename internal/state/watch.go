package state

import (
	"sync"

	"github.com/Caerus256/zookeeper-coordination-service/internal/proto"
)

// WatchKind says which reads set a watch.
type WatchKind uint8

const (
	KindData  WatchKind = iota // set by Get and Exists
	KindChild                  // set by Children
)

// Watcher gets told when a watch fires. On the server it's a client
// connection. Notify is called with the FSM lock held, so it must not block.
type Watcher interface {
	Notify(ev proto.WatchEvent)
}

// WatchManager keeps the one-shot watches set on this server. Watches are
// never replicated; each server only knows about its own clients.
type WatchManager struct {
	mu      sync.Mutex
	watches map[WatchKind]map[string]map[Watcher]struct{} // kind -> path -> watchers
}

func NewWatchManager() *WatchManager {
	return &WatchManager{watches: map[WatchKind]map[string]map[Watcher]struct{}{
		KindData:  {},
		KindChild: {},
	}}
}

// Add registers w for the next change of the given kind on path. Adding the
// same watch twice still fires once.
func (m *WatchManager) Add(path string, k WatchKind, w Watcher) {
	m.mu.Lock()
	defer m.mu.Unlock()
	byPath := m.watches[k]
	if byPath[path] == nil {
		byPath[path] = map[Watcher]struct{}{}
	}
	byPath[path][w] = struct{}{}
}

// kindsFor maps an event to the watch kinds it fires, same as ZooKeeper.
func kindsFor(ev proto.EventType) []WatchKind {
	switch ev {
	case proto.EventNodeCreated, proto.EventNodeDataChanged:
		return []WatchKind{KindData}
	case proto.EventNodeDeleted:
		return []WatchKind{KindData, KindChild}
	case proto.EventNodeChildrenChanged:
		return []WatchKind{KindChild}
	}
	return nil
}

// Trigger fires and removes every watch the event matches. Each watcher is
// notified at most once, even if it had both kinds of watch on path.
func (m *WatchManager) Trigger(path string, ev proto.EventType, zxid int64) {
	m.mu.Lock()
	fired := map[Watcher]struct{}{}
	for _, k := range kindsFor(ev) {
		for w := range m.watches[k][path] {
			fired[w] = struct{}{}
		}
		delete(m.watches[k], path)
	}
	m.mu.Unlock()

	// Notify outside our own lock in case a watcher calls back into us
	// (a connection that closes itself calls RemoveWatcher).
	event := proto.WatchEvent{Type: ev, Path: path, Zxid: zxid}
	for w := range fired {
		w.Notify(event)
	}
}

// RemoveWatcher drops every watch w has, for when its connection closes.
func (m *WatchManager) RemoveWatcher(w Watcher) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, byPath := range m.watches {
		for path, ws := range byPath {
			delete(ws, w)
			if len(ws) == 0 {
				delete(byPath, path)
			}
		}
	}
}

// Count returns how many watches are registered in total.
func (m *WatchManager) Count() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	n := 0
	for _, byPath := range m.watches {
		for _, ws := range byPath {
			n += len(ws)
		}
	}
	return n
}
