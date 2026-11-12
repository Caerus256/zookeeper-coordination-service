package recipes

import (
	"context"
	"testing"
	"time"

	"github.com/Caerus256/zookeeper-coordination-service/client"
	"github.com/Caerus256/zookeeper-coordination-service/internal/cluster"
	tu "github.com/Caerus256/zookeeper-coordination-service/internal/testutil"
)

func ctxT(t testing.TB) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// clientOn connects to the cluster starting with server (i % n) + 1, so a
// test's clients are spread over all the servers.
func clientOn(t testing.TB, cl *cluster.InProcess, i int, opts ...client.Option) *client.Client {
	t.Helper()
	addrs := cl.Addrs()
	k := i % len(addrs)
	ordered := append(append([]string{}, addrs[k:]...), addrs[:k]...)
	c, err := client.Connect(ctxT(t), ordered, append(opts, client.WithFixedOrder())...)
	tu.NoErr(t, err)
	t.Cleanup(func() { c.Close() })
	return c
}
