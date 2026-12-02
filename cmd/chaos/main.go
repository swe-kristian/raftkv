// Copyright (c) 2026 Kristian Raymund A. Espedido
// SPDX-License-Identifier: Apache-2.0

// Command chaos runs fault-injection scenarios against a real three-node
// raftkv cluster over TCP, records a client history, and checks it for
// linearizability. A non-zero exit means a safety violation.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/swe-kristian/raftkv/internal/chaos"
	"github.com/swe-kristian/raftkv/internal/resp"
	"github.com/swe-kristian/raftkv/internal/respclient"
	"github.com/swe-kristian/raftkv/internal/testcluster"
	"github.com/swe-kristian/raftkv/internal/wal"
)

type linkKey struct{ from, to uint64 }

type harness struct {
	proxies map[linkKey]*chaos.Proxy
	mu      sync.Mutex
}

func (h *harness) blockWhere(pred func(from, to uint64) bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for k, p := range h.proxies {
		if pred(k.from, k.to) {
			p.Block()
		}
	}
}

func (h *harness) heal() {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, p := range h.proxies {
		p.Unblock()
	}
}

func (h *harness) close() {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, p := range h.proxies {
		p.Close()
	}
}

type result struct {
	name      string
	ops       int
	linear    bool
	converged bool
	err       error
	elapsed   time.Duration
}

func main() {
	var (
		scenario = flag.String("scenario", "all", "all, leader-kill, partition-minority, partition-majority, restart, or message-loss")
		ops      = flag.Int("ops", 120, "successful operations to record")
		clients  = flag.Int("clients", 3, "concurrent clients")
		nodes    = flag.Int("nodes", 3, "cluster size (3 or 5)")
		duration = flag.Duration("duration", 30*time.Second, "overall deadline")
	)
	flag.Parse()
	if *nodes != 3 && *nodes != 5 {
		fmt.Fprintln(os.Stderr, "--nodes must be 3 or 5")
		os.Exit(2)
	}
	names := []string{"leader-kill", "partition-minority", "partition-majority", "restart", "message-loss"}
	if *scenario != "all" {
		names = []string{*scenario}
	}
	var failed bool
	for _, name := range names {
		r := run(name, *ops, *clients, *nodes, *duration)
		status := "PASS"
		if r.err != nil || !r.linear || !r.converged {
			status = "FAIL"
			failed = true
		}
		fmt.Printf("%-20s %s ops=%d linearizable=%t converged=%t elapsed=%s\n", name, status, r.ops, r.linear, r.converged, r.elapsed.Round(time.Millisecond))
		if r.err != nil {
			fmt.Printf("  error: %v\n", r.err)
		}
	}
	if failed {
		os.Exit(1)
	}
}

func run(name string, totalOps, clients, nodes int, deadline time.Duration) result {
	start := time.Now()
	ids := make([]uint64, nodes)
	for i := range ids {
		ids[i] = uint64(i + 1)
	}
	h := &harness{proxies: map[linkKey]*chaos.Proxy{}}
	c, err := testcluster.Start(testcluster.Options{
		IDs:           ids,
		Fsync:         wal.SyncNever,
		FsyncInterval: 5 * time.Millisecond,
		TickInterval:  20 * time.Millisecond,
		ElectionTicks: 10,
		Logger:        testcluster.DiscardLogger(),
		Proxy: func(from, to uint64, raftAddr string) string {
			p, err := chaos.NewProxy(raftAddr)
			if err != nil {
				return raftAddr
			}
			h.mu.Lock()
			h.proxies[linkKey{from, to}] = p
			h.mu.Unlock()
			return p.Addr()
		},
	})
	if err != nil {
		return result{name: name, err: err, elapsed: time.Since(start)}
	}
	defer h.close()
	defer c.Close()
	fmt.Fprintf(os.Stderr, "chaos: cluster started, waiting for health\n")

	ctx, cancel := context.WithTimeout(context.Background(), deadline)
	defer cancel()
	if _, err := c.WaitHealthy(ctx); err != nil {
		return result{name: name, err: fmt.Errorf("cluster never healthy: %w", err), elapsed: time.Since(start)}
	}
	fmt.Fprintf(os.Stderr, "chaos: healthy, starting workload\n")
	lead, err := c.Leader(ctx)
	if err != nil {
		return result{name: name, err: err, elapsed: time.Since(start)}
	}

	var (
		hist    chaos.History
		hmu     sync.Mutex
		done    atomic.Int64
		stop    = make(chan struct{})
		wg      sync.WaitGroup
		faulted atomic.Bool
		healed  atomic.Bool
	)
	for i := 0; i < clients; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			cl, err := c.Client(ids[i%len(ids)], respclient.Options{})
			if err != nil {
				return
			}
			defer cl.Close()
			seq := 0
			for {
				select {
				case <-stop:
					return
				default:
				}
				n := done.Load()
				if n >= int64(totalOps) {
					return
				}
				if n >= int64(totalOps)*3/10 && faulted.CompareAndSwap(false, true) {
					inject(c, h, name, lead)
				}
				if n >= int64(totalOps)*6/10 && healed.CompareAndSwap(false, true) {
					heal(c, h, name, lead)
				}
				key := "k"
				call := time.Now().UnixNano()
				var (
					v   resp.Value
					err error
				)
				if seq%2 == 0 {
					v, err = cl.Do(ctx, "SET", key, fmt.Sprintf("%d-%d", i, seq))
				} else {
					v, err = cl.Do(ctx, "GET", key)
				}
				ret := time.Now().UnixNano()
				if err == nil && respclient.Err(v) == nil {
					hmu.Lock()
					if seq%2 == 0 {
						hist.Add(chaos.OpSet, key, fmt.Sprintf("%d-%d", i, seq), call, ret)
					} else {
						hist.Add(chaos.OpGet, key, v.Str, call, ret)
					}
					hmu.Unlock()
					done.Add(1)
				} else {
					// A partitioned or leaderless node can reject a command.
					// Reconnect to another node and retry.
					cl.Close()
					cl, err = c.Client(ids[(i+1)%len(ids)], respclient.Options{})
					if err != nil {
						return
					}
					time.Sleep(5 * time.Millisecond)
				}
				seq++
			}
		}(i)
	}
	// Wait for the op budget, then stop the workers.
	deadlineTimer := time.After(deadline)
	for done.Load() < int64(totalOps) {
		select {
		case <-deadlineTimer:
			close(stop)
			wg.Wait()
			return result{name: name, ops: int(done.Load()), elapsed: time.Since(start), err: fmt.Errorf("timed out after %d ops", done.Load())}
		default:
			time.Sleep(10 * time.Millisecond)
		}
	}
	close(stop)
	wg.Wait()
	fmt.Fprintf(os.Stderr, "chaos: workload finished, healing\n")

	heal(c, h, name, lead)
	h.heal()
	healCtx, healCancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer healCancel()
	if _, err := c.WaitHealthy(healCtx); err != nil {
		return result{name: name, ops: int(done.Load()), linear: false, converged: false, elapsed: time.Since(start), err: fmt.Errorf("cluster did not heal: %w", err)}
	}

	hmu.Lock()
	linErr := hist.Check()
	hmu.Unlock()
	fmt.Fprintf(os.Stderr, "chaos: history checked\n")
	converged, convErr := checkConvergence(c, ids)
	return result{
		name:      name,
		ops:       int(done.Load()),
		linear:    linErr == nil,
		converged: converged,
		err:       firstErr(linErr, convErr),
		elapsed:   time.Since(start),
	}
}

func inject(c *testcluster.Cluster, h *harness, name string, lead uint64) {
	switch name {
	case "leader-kill":
		_ = c.Stop(lead)
	case "partition-minority":
		h.blockWhere(func(from, to uint64) bool { return from == 3 || to == 3 })
	case "partition-majority":
		h.blockWhere(func(from, to uint64) bool {
			return (from == 1 && (to == 2 || to == 3)) || ((from == 2 || from == 3) && to == 1)
		})
	case "restart":
		_ = c.Stop(3)
	case "message-loss":
		// Drop a third of the links for a short window. A permanent
		// half-and-half split can leave no quorum, which is a different
		// scenario (partition-majority) and would starve the workload.
		h.blockWhere(func(from, to uint64) bool { return (from+to)%3 == 0 })
		time.AfterFunc(750*time.Millisecond, h.heal)
	}
}

func heal(c *testcluster.Cluster, h *harness, name string, lead uint64) {
	switch name {
	case "leader-kill":
		_ = c.Restart(lead)
	case "restart":
		_ = c.Restart(3)
	default:
		h.heal()
	}
}

func checkConvergence(c *testcluster.Cluster, ids []uint64) (bool, error) {
	deadline := time.Now().Add(10 * time.Second)
	for {
		values := map[uint64]string{}
		ok := true
		for _, id := range ids {
			n := c.Node(id)
			if n == nil {
				ok = false
				break
			}
			v, found := n.Store().Get([]byte("k"))
			if !found {
				values[id] = ""
			} else {
				values[id] = string(v)
			}
		}
		if ok {
			first := ""
			same := true
			for i, id := range ids {
				if i == 0 {
					first = values[id]
				} else if values[id] != first {
					same = false
				}
			}
			if same {
				return true, nil
			}
		}
		if time.Now().After(deadline) {
			var b strings.Builder
			keys := make([]uint64, 0, len(values))
			for id := range values {
				keys = append(keys, id)
			}
			sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })
			for _, id := range keys {
				fmt.Fprintf(&b, "node %d=%q ", id, values[id])
			}
			return false, fmt.Errorf("stores did not converge: %s", b.String())
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func firstErr(errs ...error) error {
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}
