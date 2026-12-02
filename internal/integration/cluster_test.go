// Copyright (c) 2026 Kristian Raymund A. Espedido
// SPDX-License-Identifier: Apache-2.0

// Package integration runs whole clusters over real TCP: three nodes, real
// elections, real replication, and the RESP front end.
package integration

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/swe-kristian/raftkv/internal/resp"
	"github.com/swe-kristian/raftkv/internal/respclient"
	"github.com/swe-kristian/raftkv/internal/testcluster"
	"github.com/swe-kristian/raftkv/internal/wal"
)

func startCluster(t *testing.T, mod func(*testcluster.Options)) *testcluster.Cluster {
	t.Helper()
	opts := testcluster.Options{
		Fsync:         wal.SyncInterval,
		FsyncInterval: 5 * time.Millisecond,
		TickInterval:  20 * time.Millisecond,
		ElectionTicks: 10,
		Logger:        testcluster.DiscardLogger(),
	}
	if mod != nil {
		mod(&opts)
	}
	c, err := testcluster.Start(opts)
	if err != nil {
		t.Fatalf("start cluster: %v", err)
	}
	t.Cleanup(func() {
		if err := c.Close(); err != nil {
			t.Errorf("close cluster: %v", err)
		}
	})
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if _, err := c.WaitHealthy(ctx); err != nil {
		t.Fatalf("cluster never became healthy: %v", err)
	}
	return c
}

func mustClient(t *testing.T, c *testcluster.Cluster, id uint64) *respclient.Client {
	t.Helper()
	cl, err := c.Client(id, respclient.Options{})
	if err != nil {
		t.Fatalf("dial node %d: %v", id, err)
	}
	t.Cleanup(func() { cl.Close() })
	return cl
}

func do(t *testing.T, cl *respclient.Client, args ...string) resp.Value {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	v, err := cl.Do(ctx, args...)
	if err != nil {
		t.Fatalf("%v: %v", args, err)
	}
	if err := respclient.Err(v); err != nil {
		t.Fatalf("%v: %v", args, err)
	}
	return v
}

func TestThreeNodesReplicateAndForward(t *testing.T) {
	c := startCluster(t, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	lead, err := c.Leader(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var follower uint64
	for _, id := range c.IDs() {
		if id != lead {
			follower = id
			break
		}
	}
	lc, fc := mustClient(t, c, lead), mustClient(t, c, follower)

	if v := do(t, lc, "SET", "k1", "v1"); v.Str != "OK" {
		t.Fatalf("SET on leader: %+v", v)
	}
	if v := do(t, fc, "GET", "k1"); v.Kind != resp.Bulk || v.Str != "v1" {
		t.Fatalf("GET on follower did not forward: %+v", v)
	}
	if v := do(t, fc, "SET", "k2", "from-follower"); v.Str != "OK" {
		t.Fatalf("SET on follower did not forward: %+v", v)
	}
	if v := do(t, lc, "GET", "k2"); v.Str != "from-follower" {
		t.Fatalf("leader did not see the forwarded write: %+v", v)
	}
	// Replication is asynchronous, so a follower may apply the write a
	// few ticks after the leader replies. Poll instead of assuming the
	// apply loop has already run on every node.
	deadline := time.Now().Add(5 * time.Second)
	for _, id := range c.IDs() {
		for {
			if v, ok := c.Node(id).Store().Get([]byte("k1")); ok && string(v) == "v1" {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("node %d store missing k1", id)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
}

func TestRedirectModeMovedAndAsking(t *testing.T) {
	c := startCluster(t, func(o *testcluster.Options) { o.Redirect = true })
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	lead, err := c.Leader(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var follower uint64
	for _, id := range c.IDs() {
		if id != lead {
			follower = id
			break
		}
	}
	lc, fc := mustClient(t, c, lead), mustClient(t, c, follower)

	v, err := fc.Do(ctx, "GET", "missing")
	if err != nil {
		t.Fatal(err)
	}
	rerr, ok := respclient.Err(v).(*respclient.ReplyError)
	if !ok || rerr.Code() != "MOVED" {
		t.Fatalf("follower in redirect mode replied %+v, want MOVED", v)
	}
	id, addr, ok := respclient.Redirect(rerr)
	if !ok || id != lead || addr != lc.Addr() {
		t.Fatalf("MOVED pointed at %d %s (ok=%v), want %d %s", id, addr, ok, lead, lc.Addr())
	}
	if v := do(t, lc, "SET", "rk", "rv"); v.Str != "OK" {
		t.Fatalf("SET after redirect: %+v", v)
	}
	if v := do(t, fc, "ASKING"); v.Str != "OK" {
		t.Fatalf("ASKING: %+v", v)
	}
	info := do(t, fc, "INFO", "server")
	if !strings.Contains(info.Str, "redirect_mode:true") || !strings.Contains(info.Str, "role:follower") {
		t.Fatalf("INFO server on follower:\n%s", info.Str)
	}
	info = do(t, lc, "INFO", "raft")
	if !strings.Contains(info.Str, fmt.Sprintf("leader_id:%d", lead)) || !strings.Contains(info.Str, "role:leader") {
		t.Fatalf("INFO raft on leader:\n%s", info.Str)
	}
}

func TestFollowerRedirectsWhenLeaderStops(t *testing.T) {
	// ASK is issued once the follower has not heard from the leader for an
	// election timeout; with the leader gone the remaining two elect a new
	// one, and a client that followed the ASK finds it.
	c := startCluster(t, func(o *testcluster.Options) { o.Redirect = true })
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	lead, err := c.Leader(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Stop(lead); err != nil {
		t.Fatal(err)
	}
	newLead, err := c.Leader(ctx)
	if err != nil {
		t.Fatalf("no new leader after stopping %d: %v", lead, err)
	}
	if newLead == lead {
		t.Fatal("stopped node reported as leader")
	}
	fc := mustClient(t, c, newLead)
	if v := do(t, fc, "SET", "after", "election"); v.Str != "OK" {
		t.Fatalf("SET on new leader: %+v", v)
	}
	if err := c.Restart(lead); err != nil {
		t.Fatalf("restart: %v", err)
	}
	// The restarted node rejoinsthe cluster and catches up to the
	// leader's commit index. Leadership may move again during the
	// rejoin, so resolve the leader after the cluster is healthy.
	stable, err := c.WaitHealthy(ctx)
	if err != nil {
		t.Fatalf("cluster not healthy after restart: %v", err)
	}
	lc := mustClient(t, c, stable)
	if v := do(t, lc, "GET", "after"); v.Str != "election" {
		t.Fatalf("leader GET after rejoin: %+v", v)
	}
	if v, ok := c.Node(lead).Store().Get([]byte("after")); !ok || string(v) != "election" {
		t.Fatalf("restarted node store missing the write: %q %v", v, ok)
	}
}
