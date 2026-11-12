package server

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Caerus256/zookeeper-coordination-service/internal/proto"
	"github.com/Caerus256/zookeeper-coordination-service/internal/raft"
	"github.com/Caerus256/zookeeper-coordination-service/internal/state"
)

// Server is one member of the ensemble: a consensus node, the replicated
// state machine, and the front end that talks to clients.
type Server struct {
	cfg    Config
	logger *slog.Logger
	wm     *state.WatchManager
	fsm    *state.FSM

	cons     Consensus
	raftNode *raft.Node   // nil when cfg.Consensus is set
	storage  raft.Storage // only when we opened it ourselves
	peerSrv  *peerServer
	peerCli  *peerClient
	peerLn   net.Listener
	clientLn net.Listener

	bootNonce int64
	pidN      atomic.Uint64
	waitMu    sync.Mutex
	waiters   map[proto.ProposalID]chan state.Result

	connMu sync.Mutex
	conns  map[*conn]struct{}

	tracker *tracker
	serve   servingState

	ctx       context.Context
	cancel    context.CancelFunc
	wg        sync.WaitGroup
	started   atomic.Bool
	closeOnce sync.Once
}

// New builds a server but doesn't listen or talk to anyone yet.
func New(cfg Config) (*Server, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	ctx, cancel := context.WithCancel(context.Background())
	wm := state.NewWatchManager()
	s := &Server{
		cfg:     cfg,
		logger:  logger.With("server", cfg.ID),
		wm:      wm,
		fsm:     state.NewFSM(wm),
		waiters: map[proto.ProposalID]chan state.Result{},
		conns:   map[*conn]struct{}{},
		ctx:     ctx,
		cancel:  cancel,
	}
	s.tracker = newTracker(s)
	s.peerSrv = newPeerServer()

	if cfg.Consensus != nil {
		s.cons = cfg.Consensus
	} else {
		s.peerCli = newPeerClient(cfg.ID, cfg.PeerAddrs, cfg.PeerFilter)
		storage := cfg.Storage
		if storage == nil {
			var err error
			storage, err = openStorage(cfg.DataDir, cfg.Fsync)
			if err != nil {
				cancel()
				return nil, err
			}
			s.storage = storage
		}
		node, err := raft.New(raft.Config{
			ID: cfg.ID, Peers: slices.Sorted(maps.Keys(cfg.PeerAddrs)),
			Transport: newRaftTransport(s.peerCli), Storage: storage,
			HeartbeatInterval: cfg.Heartbeat, ElectionTimeoutMin: cfg.ElectionMin, ElectionTimeoutMax: cfg.ElectionMax,
			Logger: s.logger,
		})
		if err != nil {
			cancel()
			if s.storage != nil {
				s.storage.Close()
			}
			return nil, err
		}
		s.raftNode = node
		s.cons = node
		if err := s.peerSrv.register("Raft", &RaftService{Node: node}); err != nil {
			cancel()
			return nil, err
		}
	}
	if err := s.peerSrv.register("Peer", &PeerService{s: s}); err != nil {
		cancel()
		return nil, err
	}
	return s, nil
}

// Start listens for peers and clients and runs the background loops.
func (s *Server) Start() error {
	if !s.started.CompareAndSwap(false, true) {
		return errors.New("server: already started")
	}
	s.bootNonce = time.Now().UnixNano()

	var err error
	s.clientLn = s.cfg.ClientListener
	if s.clientLn == nil {
		if s.clientLn, err = net.Listen("tcp", s.cfg.ClientAddr); err != nil {
			return fmt.Errorf("server: client listener: %w", err)
		}
	}
	s.peerLn = s.cfg.PeerListener
	if s.raftNode != nil && s.peerLn == nil {
		if s.peerLn, err = net.Listen("tcp", s.cfg.PeerAddrs[s.cfg.ID]); err != nil {
			s.clientLn.Close()
			return fmt.Errorf("server: peer listener: %w", err)
		}
	}
	if s.peerLn != nil {
		s.peerSrv.serve(s.peerLn)
	}
	if s.raftNode != nil {
		s.raftNode.Start()
	}

	s.wg.Add(4)
	go s.applyLoop()
	go s.acceptLoop()
	go s.tracker.loop()
	go s.servingLoop()
	s.logger.Info("started", "client", s.clientLn.Addr().String())
	return nil
}

// Close stops everything and waits for every goroutine to finish.
func (s *Server) Close() error {
	s.closeOnce.Do(func() {
		s.cancel()
		if s.clientLn != nil {
			s.clientLn.Close()
		}
		for _, c := range s.snapshotConns() {
			c.close()
		}
		s.wg.Wait()
		if s.started.Load() {
			s.cons.Stop()
		}
		s.peerSrv.close()
		if s.peerCli != nil {
			s.peerCli.close()
		}
		if s.storage != nil {
			s.storage.Close()
		}
		s.logger.Info("closed")
	})
	return nil
}

// ClientAddr is the address clients connect to, known once Start has run.
func (s *Server) ClientAddr() string {
	if s.clientLn != nil {
		return s.clientLn.Addr().String()
	}
	return s.cfg.ClientAddr
}

// Info is the status an admin connection gets from OpServerInfo.
func (s *Server) Info() proto.ServerInfo {
	st := s.cons.Status()
	leader := st.LeaderID
	if st.Role == raft.Leader {
		leader = s.cfg.ID
	}
	return proto.ServerInfo{
		ID:          s.cfg.ID,
		Role:        st.Role.String(),
		Term:        st.Term,
		LeaderID:    leader,
		CommitIndex: st.CommitIndex,
		LastApplied: s.fsm.LastApplied(),
		Serving:     s.isServing(),
		Sessions:    len(s.fsm.Sessions()),
		Watches:     s.wm.Count(),
		Digest:      s.fsm.Digest(),
	}
}

func (s *Server) acceptLoop() {
	defer s.wg.Done()
	for {
		nc, err := s.clientLn.Accept()
		if err != nil {
			if s.ctx.Err() != nil {
				return
			}
			s.logger.Warn("accept failed", "err", err)
			select {
			case <-time.After(10 * time.Millisecond):
				continue
			case <-s.ctx.Done():
				return
			}
		}
		c := newConn(s, nc)
		if !s.addConn(c) {
			nc.Close()
			return
		}
		s.wg.Add(1)
		go c.run()
	}
}

func (s *Server) addConn(c *conn) bool {
	s.connMu.Lock()
	defer s.connMu.Unlock()
	if s.ctx.Err() != nil {
		return false
	}
	s.conns[c] = struct{}{}
	return true
}

func (s *Server) removeConn(c *conn) {
	s.connMu.Lock()
	delete(s.conns, c)
	s.connMu.Unlock()
}

func (s *Server) snapshotConns() []*conn {
	s.connMu.Lock()
	defer s.connMu.Unlock()
	out := make([]*conn, 0, len(s.conns))
	for c := range s.conns {
		out = append(out, c)
	}
	return out
}

// sessionTimeout looks up a session's timeout in the replicated state.
func (s *Server) sessionTimeout(id int64) (time.Duration, bool) {
	for _, si := range s.fsm.Sessions() {
		if si.ID == id {
			return time.Duration(si.TimeoutMs) * time.Millisecond, true
		}
	}
	return 0, false
}

// openStorage opens the Raft log in dir, so a restarted server comes back
// with its log.
func openStorage(dir string, fsync bool) (raft.Storage, error) {
	if dir == "" {
		return nil, errors.New("server: Config.DataDir is empty; Raft needs somewhere to keep its log")
	}
	return raft.OpenFileStorage(dir, fsync)
}
