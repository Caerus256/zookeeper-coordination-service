//go:build e2e

package tests

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Caerus256/zookeeper-coordination-service/client"
	"github.com/Caerus256/zookeeper-coordination-service/internal/cluster"
	tu "github.com/Caerus256/zookeeper-coordination-service/internal/testutil"
)

const module = "github.com/Caerus256/zookeeper-coordination-service"

// The binaries under test, built once for the whole package.
var serverBin, cliBin string

func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "zk-e2e-bin-")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	serverBin, cliBin = filepath.Join(dir, "zkserver"), filepath.Join(dir, "zkcli")
	for bin, pkg := range map[string]string{serverBin: module + "/cmd/zkserver", cliBin: module + "/cmd/zkcli"} {
		if out, err := exec.Command("go", "build", "-o", bin, pkg).CombinedOutput(); err != nil {
			fmt.Fprintf(os.Stderr, "building %s: %v\n%s", pkg, err, out)
			os.RemoveAll(dir)
			os.Exit(1)
		}
	}
	code := m.Run()
	os.RemoveAll(dir)
	os.Exit(code)
}

func ctxFor(t testing.TB, d time.Duration) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), d)
	t.Cleanup(cancel)
	return ctx
}

// startCluster runs n real zkserver processes and stops them when the test ends.
func startCluster(t *testing.T, n int) *cluster.Procs {
	t.Helper()
	procs, err := cluster.Start(cluster.Options{N: n, BaseDir: t.TempDir(), ServerBin: serverBin})
	tu.NoErr(t, err)
	t.Cleanup(func() { procs.Stop() })
	_, err = procs.WaitLeader(ctxFor(t, 15*time.Second))
	tu.NoErr(t, err)
	return procs
}

func TestE2EStartKillRestart(t *testing.T) {
	procs := startCluster(t, 3)
	leader, err := procs.WaitLeader(ctxFor(t, 10*time.Second))
	tu.NoErr(t, err)

	c, err := client.Connect(ctxFor(t, 10*time.Second), procs.ClientAddrs())
	tu.NoErr(t, err)
	defer c.Close()
	_, err = c.Create(ctxFor(t, 10*time.Second), "/a", []byte("1"), client.Persistent)
	tu.NoErr(t, err)

	// SIGKILL, like a crash: no clean shutdown, no flushing.
	tu.NoErr(t, procs.Kill(leader))
	start := time.Now()
	_, err = c.Create(ctxFor(t, 10*time.Second), "/b", []byte("2"), client.Persistent)
	tu.NoErr(t, err)
	if took := time.Since(start); took > 3*time.Second {
		t.Fatalf("the write after killing the leader took %v", took)
	}

	// It comes back from its own log on disk and catches up.
	tu.NoErr(t, procs.Restart(leader))
	tu.NoErr(t, procs.WaitConverged(ctxFor(t, 10*time.Second)))
	first, err := procs.Info(ctxFor(t, 5*time.Second), 1)
	tu.NoErr(t, err)
	for id := 2; id <= 3; id++ {
		info, err := procs.Info(ctxFor(t, 5*time.Second), id)
		tu.NoErr(t, err)
		tu.Eq(t, info.LastApplied, first.LastApplied)
		tu.Eq(t, info.Digest, first.Digest)
	}
}

// zkcli talks to a real cluster: write with one command, read with another.
func TestE2ECLI(t *testing.T) {
	procs := startCluster(t, 3)
	servers := strings.Join(procs.ClientAddrs(), ",")
	run := func(args ...string) string {
		t.Helper()
		out, err := exec.Command(cliBin, append([]string{"-servers", servers}, args...)...).CombinedOutput()
		if err != nil {
			t.Fatalf("zkcli %v: %v\n%s", args, err, out)
		}
		return strings.TrimSpace(string(out))
	}
	run("create", "/greeting", "hello")
	run("set", "/greeting", "hi there")
	tu.Eq(t, run("get", "/greeting"), "hi there")
	run("create", "/greeting/child", "x")
	tu.Eq(t, run("ls", "/greeting"), "child")

	// Conditional updates, with -v after the arguments as the help shows it.
	tu.Eq(t, run("set", "/greeting", "from A", "-v", "1"), "version 2")
	out, err := exec.Command(cliBin, "-servers", servers, "set", "/greeting", "from B", "-v", "1").CombinedOutput()
	if err == nil || !strings.Contains(string(out), "version conflict") {
		t.Fatalf("a set with a stale version should fail with a version conflict, got %v: %s", err, out)
	}
	tu.Eq(t, run("get", "/greeting"), "from A")
	if info := run("info"); strings.Count(info, "\n") != 2 || !strings.Contains(info, "leader") {
		t.Fatalf("info should list 3 servers including a leader, got:\n%s", info)
	}
}
