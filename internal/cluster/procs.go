package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/Caerus256/zookeeper-coordination-service/client"
	"github.com/Caerus256/zookeeper-coordination-service/internal/proto"
)

// Options for starting real zkserver processes.
type Options struct {
	N         int
	BaseDir   string // each server gets BaseDir/<id>, plus cluster.json here
	ServerBin string // path to the zkserver binary
	ExtraArgs []string
	// PeerBase and ClientBase give fixed ports (PeerBase+id, ClientBase+id).
	// Left at 0, free ports are picked, which is what tests want.
	PeerBase, ClientBase int
}

// ProcInfo is one server process, as saved in cluster.json.
type ProcInfo struct {
	ID         int    `json:"id"`
	PID        int    `json:"pid"` // 0 when not running
	PeerAddr   string `json:"peer_addr"`
	ClientAddr string `json:"client_addr"`
}

// Procs controls a cluster of zkserver processes. Its state lives in
// BaseDir/cluster.json, so `zkcli cluster kill 2` in one terminal can act on
// a cluster that `zkcli cluster start` launched from another.
type Procs struct {
	BaseDir   string     `json:"base_dir"`
	ServerBin string     `json:"server_bin"`
	ExtraArgs []string   `json:"extra_args,omitempty"`
	Servers   []ProcInfo `json:"servers"`

	mu   sync.Mutex
	cmds map[int]*exec.Cmd // processes this Procs started, so they get reaped
}

const stateFile = "cluster.json"

// Start launches n servers and waits until each one accepts connections.
func Start(o Options) (*Procs, error) {
	if o.N < 1 {
		return nil, fmt.Errorf("cluster: need at least one server, got %d", o.N)
	}
	if o.ServerBin == "" || o.BaseDir == "" {
		return nil, errors.New("cluster: Options needs ServerBin and BaseDir")
	}
	if err := os.MkdirAll(o.BaseDir, 0o755); err != nil {
		return nil, err
	}
	p := &Procs{BaseDir: o.BaseDir, ServerBin: o.ServerBin, ExtraArgs: o.ExtraArgs, cmds: map[int]*exec.Cmd{}}
	for id := 1; id <= o.N; id++ {
		peer, err := pickAddr(o.PeerBase, id)
		if err != nil {
			return nil, err
		}
		cli, err := pickAddr(o.ClientBase, id)
		if err != nil {
			return nil, err
		}
		p.Servers = append(p.Servers, ProcInfo{ID: id, PeerAddr: peer, ClientAddr: cli})
	}
	for id := 1; id <= o.N; id++ {
		if err := p.launch(id); err != nil {
			p.Stop()
			return nil, err
		}
	}
	if err := p.save(); err != nil {
		p.Stop()
		return nil, err
	}
	return p, nil
}

// Open loads a cluster started earlier, maybe by another process.
func Open(baseDir string) (*Procs, error) {
	raw, err := os.ReadFile(filepath.Join(baseDir, stateFile))
	if err != nil {
		return nil, fmt.Errorf("cluster: no cluster in %s (start one first): %w", baseDir, err)
	}
	p := &Procs{cmds: map[int]*exec.Cmd{}}
	if err := json.Unmarshal(raw, p); err != nil {
		return nil, fmt.Errorf("cluster: reading %s: %w", stateFile, err)
	}
	return p, nil
}

func pickAddr(base, id int) (string, error) {
	if base > 0 {
		return fmt.Sprintf("127.0.0.1:%d", base+id), nil
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", err
	}
	defer ln.Close()
	return ln.Addr().String(), nil
}

func (p *Procs) server(id int) (*ProcInfo, error) {
	if id < 1 || id > len(p.Servers) {
		return nil, fmt.Errorf("cluster: no server %d (have 1 to %d)", id, len(p.Servers))
	}
	return &p.Servers[id-1], nil
}

// launch starts server id and waits for its client port to open.
func (p *Procs) launch(id int) error {
	s, err := p.server(id)
	if err != nil {
		return err
	}
	dir := filepath.Join(p.BaseDir, fmt.Sprint(id))
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	logf, err := os.OpenFile(filepath.Join(dir, "server.log"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	var peers []string
	for _, o := range p.Servers {
		peers = append(peers, fmt.Sprintf("%d=%s", o.ID, o.PeerAddr))
	}
	args := append([]string{
		"-id", fmt.Sprint(id), "-peers", strings.Join(peers, ","),
		"-client", s.ClientAddr, "-data", filepath.Join(dir, "data"),
	}, p.ExtraArgs...)
	cmd := exec.Command(p.ServerBin, args...)
	cmd.Stdout, cmd.Stderr = logf, logf
	detach(cmd) // keep running if the zkcli that started it exits
	if err := cmd.Start(); err != nil {
		logf.Close()
		return fmt.Errorf("cluster: starting server %d: %w", id, err)
	}
	logf.Close() // the child has its own copy
	s.PID = cmd.Process.Pid
	p.mu.Lock()
	if p.cmds == nil {
		p.cmds = map[int]*exec.Cmd{}
	}
	p.cmds[id] = cmd
	p.mu.Unlock()
	go cmd.Wait() // reap it when it exits, so it doesn't linger as a zombie

	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		if nc, err := net.DialTimeout("tcp", s.ClientAddr, 200*time.Millisecond); err == nil {
			nc.Close()
			return nil
		}
		if !alive(s.PID) {
			return fmt.Errorf("cluster: server %d exited at startup, see %s", id, filepath.Join(dir, "server.log"))
		}
	}
	return fmt.Errorf("cluster: server %d didn't open %s in time", id, s.ClientAddr)
}

func (p *Procs) save() error {
	raw, err := json.MarshalIndent(p, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(p.BaseDir, stateFile), raw, 0o644)
}

// Kill stops server id with SIGKILL, like a crash.
func (p *Procs) Kill(id int) error {
	s, err := p.server(id)
	if err != nil {
		return err
	}
	if s.PID != 0 && alive(s.PID) {
		if err := signalKill(s.PID); err != nil {
			return err
		}
		waitGone(s.PID, 5*time.Second)
	}
	s.PID = 0
	return p.save()
}

// Restart starts server id again (killing it first if it's running). It
// keeps its data dir, so it comes back from its log.
func (p *Procs) Restart(id int) error {
	if err := p.Kill(id); err != nil {
		return err
	}
	if err := p.launch(id); err != nil {
		return err
	}
	return p.save()
}

// Stop shuts every server down: SIGTERM first, SIGKILL after 5s.
func (p *Procs) Stop() error {
	for i := range p.Servers {
		if pid := p.Servers[i].PID; pid != 0 && alive(pid) {
			signalTerm(pid)
		}
	}
	for i := range p.Servers {
		s := &p.Servers[i]
		if s.PID != 0 {
			if !waitGone(s.PID, 5*time.Second) {
				signalKill(s.PID)
				waitGone(s.PID, 2*time.Second)
			}
			s.PID = 0
		}
	}
	return p.save()
}

// Running reports whether server id's process is alive.
func (p *Procs) Running(id int) bool {
	s, err := p.server(id)
	return err == nil && s.PID != 0 && alive(s.PID)
}

// ClientAddrs lists every server's client address, in id order.
func (p *Procs) ClientAddrs() []string {
	out := make([]string, len(p.Servers))
	for i, s := range p.Servers {
		out[i] = s.ClientAddr
	}
	return out
}

// Info asks server id for its status.
func (p *Procs) Info(ctx context.Context, id int) (proto.ServerInfo, error) {
	s, err := p.server(id)
	if err != nil {
		return proto.ServerInfo{}, err
	}
	return client.ServerInfo(ctx, s.ClientAddr)
}

// WaitLeader waits for a running server that is leader and serving.
func (p *Procs) WaitLeader(ctx context.Context) (int, error) {
	for {
		for i := range p.Servers {
			id := p.Servers[i].ID
			if !p.Running(id) {
				continue
			}
			ictx, cancel := context.WithTimeout(ctx, time.Second)
			info, err := p.Info(ictx, id)
			cancel()
			if err == nil && info.Role == "leader" && info.Serving {
				return id, nil
			}
		}
		select {
		case <-ctx.Done():
			return 0, fmt.Errorf("cluster: no leader: %w", ctx.Err())
		case <-time.After(50 * time.Millisecond):
		}
	}
}

// WaitConverged waits until every running server has applied everything
// committed and they all have the same digest.
func (p *Procs) WaitConverged(ctx context.Context) error {
	var last string
	for {
		var infos []proto.ServerInfo
		for i := range p.Servers {
			id := p.Servers[i].ID
			if !p.Running(id) {
				continue
			}
			ictx, cancel := context.WithTimeout(ctx, time.Second)
			info, err := p.Info(ictx, id)
			cancel()
			if err == nil {
				infos = append(infos, info)
			}
		}
		if converged(infos) && len(infos) == p.runningCount() {
			return nil
		}
		last = fmt.Sprintf("%+v", infos)
		select {
		case <-ctx.Done():
			return fmt.Errorf("cluster: servers didn't converge: %v (last seen %s)", ctx.Err(), last)
		case <-time.After(50 * time.Millisecond):
		}
	}
}

func converged(infos []proto.ServerInfo) bool {
	if len(infos) == 0 {
		return false
	}
	for _, in := range infos {
		if in.LastApplied != infos[0].LastApplied || in.Digest != infos[0].Digest || in.CommitIndex != in.LastApplied {
			return false
		}
	}
	return true
}

func (p *Procs) runningCount() int {
	n := 0
	for i := range p.Servers {
		if p.Running(p.Servers[i].ID) {
			n++
		}
	}
	return n
}

// waitGone waits for pid to exit and reports whether it did.
func waitGone(pid int, d time.Duration) bool {
	for deadline := time.Now().Add(d); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		if !alive(pid) {
			return true
		}
	}
	return !alive(pid)
}
