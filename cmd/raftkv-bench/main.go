// Copyright (c) 2026 Kristian Raymund A. Espedido
// SPDX-License-Identifier: Apache-2.0

// Command raftkv-bench drives a raftkv cluster over RESP2 and reports
// throughput and latency percentiles. It is intentionally dependency-free so
// the same binary can run in CI and on a laptop.
package main

import (
	"context"
	"flag"
	"fmt"
	"math"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/swe-kristian/raftkv/internal/resp"
	"github.com/swe-kristian/raftkv/internal/respclient"
)

type addrList []string

func (a *addrList) String() string { return strings.Join(*a, ",") }
func (a *addrList) Set(v string) error {
	for _, part := range strings.Split(v, ",") {
		if part = strings.TrimSpace(part); part != "" {
			*a = append(*a, part)
		}
	}
	return nil
}

func main() {
	var (
		addrs      addrList
		clients    = flag.Int("clients", 64, "concurrent client connections")
		duration   = flag.Duration("duration", 60*time.Second, "benchmark duration")
		valueSize  = flag.Int("value-size", 1024, "bytes per SET value")
		reads      = flag.Int("reads", 50, "percentage of GET operations")
		keyCount   = flag.Int("keys", 100000, "distinct keys in the keyspace")
		warmup     = flag.Duration("warmup", 5*time.Second, "warm-up before measurement")
		maxSamples = flag.Int("max-samples", 2000000, "latency samples kept per run")
		leaderOnly = flag.Bool("leader-only", false, "query INFO on each address and benchmark only the leader")
	)
	flag.Var(&addrs, "addr", "server address; repeat for each node")
	flag.Parse()
	if len(addrs) == 0 {
		fmt.Fprintln(flag.CommandLine.Output(), "at least one --addr is required")
		flag.Usage()
		return
	}
	if *reads < 0 || *reads > 100 {
		fmt.Fprintln(flag.CommandLine.Output(), "--reads must be between 0 and 100")
		osExit(2)
		return
	}
	if *leaderOnly {
		leader, err := findLeader(addrs)
		if err != nil {
			fmt.Fprintf(flag.CommandLine.Output(), "leader discovery: %v\n", err)
			osExit(1)
			return
		}
		addrs = []string{leader}
	}

	value := strings.Repeat("v", *valueSize)
	var (
		total    atomic.Int64
		errors   atomic.Int64
		mu       sync.Mutex
		samples  []time.Duration
		stop     = make(chan struct{})
		started  = time.Now()
		deadline = started.Add(*warmup + *duration)
	)
	var wg sync.WaitGroup
	for i := 0; i < *clients; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			cl, err := respclient.Dial(context.Background(), addrs[i%len(addrs)], respclient.Options{})
			if err != nil {
				fmt.Fprintf(flag.CommandLine.Output(), "dial %s: %v\n", addrs[i%len(addrs)], err)
				errors.Add(1)
				return
			}
			defer cl.Close()
			key := fmt.Sprintf("key:%d", i%*keyCount)
			for {
				select {
				case <-stop:
					return
				default:
				}
				if time.Now().After(deadline) {
					return
				}
				op := "GET"
				if (i+int(total.Load()))%100 >= *reads {
					op = "SET"
				}
				var (
					v   resp.Value
					err error
				)
				t0 := time.Now()
				if op == "SET" {
					v, err = cl.Do(context.Background(), "SET", key, value)
				} else {
					v, err = cl.Do(context.Background(), "GET", key)
				}
				d := time.Since(t0)
				if err != nil || respclient.Err(v) != nil {
					errors.Add(1)
					continue
				}
				total.Add(1)
				if time.Since(started) >= *warmup {
					mu.Lock()
					if len(samples) < *maxSamples {
						samples = append(samples, d)
					}
					mu.Unlock()
				}
			}
		}(i)
	}
	wg.Wait()
	close(stop)
	elapsed := time.Since(started) - *warmup
	if elapsed <= 0 {
		elapsed = time.Since(started)
	}
	if total.Load() == 0 {
		fmt.Println("no successful operations")
		osExit(1)
		return
	}
	mu.Lock()
	sort.Slice(samples, func(i, j int) bool { return samples[i] < samples[j] })
	p := func(q float64) time.Duration {
		if len(samples) == 0 {
			return 0
		}
		idx := int(math.Ceil(q*float64(len(samples)))) - 1
		if idx < 0 {
			idx = 0
		}
		if idx >= len(samples) {
			idx = len(samples) - 1
		}
		return samples[idx]
	}
	n := len(samples)
	mu.Unlock()
	fmt.Printf("servers          %s\n", strings.Join(addrs, ","))
	fmt.Printf("clients          %d\n", *clients)
	fmt.Printf("duration         %s (after %s warm-up)\n", *duration, *warmup)
	fmt.Printf("value_size       %d bytes\n", *valueSize)
	fmt.Printf("operations       %d\n", total.Load())
	fmt.Printf("errors           %d\n", errors.Load())
	fmt.Printf("throughput       %.0f ops/sec\n", float64(total.Load())/elapsed.Seconds())
	fmt.Printf("latency_samples  %d\n", n)
	fmt.Printf("p50              %s\n", p(0.50))
	fmt.Printf("p95              %s\n", p(0.95))
	fmt.Printf("p99              %s\n", p(0.99))
	fmt.Printf("max              %s\n", samples[n-1])
}

func findLeader(addrs []string) (string, error) {
	for _, addr := range addrs {
		cl, err := respclient.Dial(context.Background(), addr, respclient.Options{})
		if err != nil {
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		v, err := cl.Do(ctx, "INFO", "raft")
		cancel()
		cl.Close()
		if err == nil && strings.Contains(v.Str, "role:leader") {
			return addr, nil
		}
	}
	return "", fmt.Errorf("no leader found among %v", addrs)
}

func osExit(code int) {
	// Kept as a function so the benchmark can be embedded in tests later.
	os.Exit(code)
}
