// zkserver runs one server of the ensemble.
//
//	zkserver -id 1 -peers 1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003 \
//	         -client 127.0.0.1:8001 -data ~/.zkdata/1/data
package main

import (
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"

	"github.com/Caerus256/zookeeper-coordination-service/internal/server"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "zkserver:", err)
		os.Exit(1)
	}
}

func run() error {
	cfg := server.DefaultConfig()
	var peers string
	flag.IntVar(&cfg.ID, "id", cfg.ID, "this server's id (1 to N)")
	flag.StringVar(&peers, "peers", "", "every server's peer address, like 1=127.0.0.1:7001,2=127.0.0.1:7002")
	flag.StringVar(&cfg.ClientAddr, "client", cfg.ClientAddr, "address clients connect to")
	flag.StringVar(&cfg.DataDir, "data", cfg.DataDir, "directory for the Raft log")
	flag.BoolVar(&cfg.Fsync, "fsync", cfg.Fsync, "fsync the log before replying (turn off only for comparisons)")
	flag.DurationVar(&cfg.SessionTimeoutMin, "session-min", cfg.SessionTimeoutMin, "shortest session timeout we allow")
	flag.DurationVar(&cfg.SessionTimeoutMax, "session-max", cfg.SessionTimeoutMax, "longest session timeout we allow")
	flag.DurationVar(&cfg.Heartbeat, "heartbeat", cfg.Heartbeat, "Raft heartbeat interval")
	flag.DurationVar(&cfg.ElectionMin, "election-min", cfg.ElectionMin, "shortest Raft election timeout")
	flag.DurationVar(&cfg.ElectionMax, "election-max", cfg.ElectionMax, "longest Raft election timeout")
	debug := flag.Bool("debug", false, "log at debug level")
	flag.Parse()

	if peers != "" {
		addrs, err := parsePeers(peers)
		if err != nil {
			return err
		}
		cfg.PeerAddrs = addrs
	}
	level := slog.LevelInfo
	if *debug {
		level = slog.LevelDebug
	}
	cfg.Logger = slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: level})).With("server", cfg.ID)

	s, err := server.New(cfg)
	if err != nil {
		return err
	}
	if err := s.Start(); err != nil {
		return err
	}
	cfg.Logger.Info("started", "client", s.ClientAddr(), "peers", cfg.PeerAddrs, "data", cfg.DataDir)

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	sig := <-stop
	cfg.Logger.Info("shutting down", "signal", sig.String())
	return s.Close()
}

// parsePeers reads "1=host:port,2=host:port".
func parsePeers(s string) (map[int]string, error) {
	out := map[int]string{}
	for _, part := range strings.Split(s, ",") {
		idStr, addr, ok := strings.Cut(strings.TrimSpace(part), "=")
		id, err := strconv.Atoi(idStr)
		if !ok || err != nil || addr == "" {
			return nil, fmt.Errorf("bad -peers entry %q (want id=host:port)", part)
		}
		out[id] = addr
	}
	return out, nil
}
