// Copyright (c) 2026 Kristian Raymund A. Espedido
// SPDX-License-Identifier: Apache-2.0

package server

import (
	"fmt"
	"os"
	"runtime"
	"sort"
	"strings"
	"time"

	"github.com/swe-kristian/raftkv/internal/resp"
)

// Version is the server version reported by INFO.
const Version = "1.0.0"

var startTime = time.Now()

// infoSections are the recognized INFO section names, lower-cased.
var infoSections = []string{"server", "raft", "clients", "stats", "store", "transport", "memory"}

func (s *Server) cmdInfo(args []string) resp.Value {
	want := map[string]bool{}
	for _, a := range args[1:] {
		want[strings.ToLower(a)] = true
	}
	all := len(want) == 0 || want["everything"] || want["all"] || want["default"]
	var b strings.Builder
	s.writeSection(&b, want, all, "Server", s.infoServer)
	s.writeSection(&b, want, all, "Raft", s.infoRaft)
	s.writeSection(&b, want, all, "Clients", s.infoClients)
	s.writeSection(&b, want, all, "Stats", s.infoStats)
	s.writeSection(&b, want, all, "Store", s.infoStore)
	s.writeSection(&b, want, all, "Transport", s.infoTransport)
	s.writeSection(&b, want, all, "Memory", s.infoMemory)
	return resp.NewBulkString(b.String())
}

func (s *Server) writeSection(b *strings.Builder, want map[string]bool, all bool, name string, fn func(*strings.Builder)) {
	if !all && !want[strings.ToLower(name)] {
		return
	}
	fmt.Fprintf(b, "# %s\r\n", name)
	fn(b)
}

func (s *Server) infoServer(b *strings.Builder) {
	fmt.Fprintf(b, "raftkv_version:%s\r\n", Version)
	fmt.Fprintf(b, "node_id:%d\r\n", s.opts.NodeID)
	fmt.Fprintf(b, "role:%s\r\n", s.role())
	fmt.Fprintf(b, "client_addr:%s\r\n", s.opts.AdvertiseAddr)
	fmt.Fprintf(b, "process_id:%d\r\n", os.Getpid())
	fmt.Fprintf(b, "uptime_in_seconds:%d\r\n", int(time.Since(startTime).Seconds()))
	fmt.Fprintf(b, "go_version:%s\r\n", runtime.Version())
	fmt.Fprintf(b, "redirect_mode:%t\r\n", s.opts.Redirect)
}

func (s *Server) infoRaft(b *strings.Builder) {
	fmt.Fprintf(b, "role:%s\r\n", s.role())
	fmt.Fprintf(b, "term:%d\r\n", s.raft.Term())
	fmt.Fprintf(b, "leader_id:%d\r\n", s.raft.Leader())
	if lead := s.raft.Leader(); lead != 0 {
		if addr, ok := s.cluster.Addr(lead); ok {
			fmt.Fprintf(b, "leader_addr:%s\r\n", addr)
		}
	}
	fmt.Fprintf(b, "is_leader:%t\r\n", s.role() == "leader")
	fmt.Fprintf(b, "leader_age_ms:%d\r\n", s.raft.LeaderAge().Milliseconds())
	fmt.Fprintf(b, "last_log_index:%d\r\n", s.raft.LastIndex())
	fmt.Fprintf(b, "commit_index:%d\r\n", s.raft.CommitIndex())
	fmt.Fprintf(b, "applied_index:%d\r\n", s.raft.AppliedIndex())
	fmt.Fprintf(b, "election_timeout_ms:%d\r\n", s.raft.ElectionTimeout().Milliseconds())
	ids := make([]int, 0)
	peers := s.cluster.Snapshot()
	for id := range peers {
		ids = append(ids, int(id))
	}
	sort.Ints(ids)
	var sb strings.Builder
	for _, id := range ids {
		if sb.Len() > 0 {
			sb.WriteByte(',')
		}
		fmt.Fprintf(&sb, "%d=%s", id, peers[uint64(id)])
	}
	fmt.Fprintf(b, "peers:%s\r\n", sb.String())
	if s.opts.ExtraInfo != nil {
		s.opts.ExtraInfo("raft", b)
	}
}

func (s *Server) infoClients(b *strings.Builder) {
	fmt.Fprintf(b, "connected_clients:%d\r\n", s.liveConns.Load())
	fmt.Fprintf(b, "total_connections_received:%d\r\n", s.totalConns.Load())
	fmt.Fprintf(b, "maxclients:%d\r\n", s.opts.MaxClients)
}

func (s *Server) infoStats(b *strings.Builder) {
	fmt.Fprintf(b, "commands_processed:%d\r\n", s.processed.Load())
	fmt.Fprintf(b, "forwarded_commands:%d\r\n", s.forwarded.Load())
	fmt.Fprintf(b, "redirects_issued:%d\r\n", s.redirects.Load())
	fmt.Fprintf(b, "pipelined_commands:%d\r\n", s.pipelined.Load())
	fmt.Fprintf(b, "expired_keys:%d\r\n", s.expiredKeys.Load())
}

func (s *Server) infoStore(b *strings.Builder) {
	fmt.Fprintf(b, "dbsize:%d\r\n", s.store.DBSize())
	fmt.Fprintf(b, "data_entries_applied:%d\r\n", s.results.applied.Load())
	fmt.Fprintf(b, "pending_results:%d\r\n", s.results.Pending())
}

func (s *Server) infoTransport(b *strings.Builder) {
	if s.opts.ExtraInfo != nil {
		s.opts.ExtraInfo("transport", b)
	}
}

func (s *Server) infoMemory(b *strings.Builder) {
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	fmt.Fprintf(b, "used_memory:%d\r\n", ms.Sys)
	fmt.Fprintf(b, "used_memory_rss:%d\r\n", ms.Sys)
	fmt.Fprintf(b, "used_memory_heap:%d\r\n", ms.HeapAlloc)
	fmt.Fprintf(b, "mem_allocator:%s\r\n", "go")
}

// cmdCommand implements COMMAND COUNT, COMMAND INFO, and COMMAND DOCS.
func (s *Server) cmdCommand(args []string) resp.Value {
	if len(args) == 1 {
		return resp.NewError("ERR Unknown subcommand or wrong number of arguments for 'COMMAND'. Try COMMAND DOCS, COMMAND INFO, COMMAND COUNT.")
	}
	switch strings.ToUpper(args[1]) {
	case "COUNT":
		if len(args) != 2 {
			return resp.NewError(arityError("command").Error())
		}
		return resp.NewInt(int64(len(Commands)))
	case "DOCS":
		return commandDocs(args[2:])
	case "INFO":
		return commandInfo(args[2:])
	}
	return resp.NewErrorf("ERR Unknown subcommand or wrong number of arguments for '%s'. Try COMMAND DOCS, COMMAND INFO, COMMAND COUNT.", strings.ToLower(args[1]))
}

func commandNames() []string {
	names := make([]string, 0, len(Commands))
	for n := range Commands {
		names = append(names, n)
	}
	sort.Strings(names)
	return names
}

func commandDocs(names []string) resp.Value {
	if len(names) == 0 {
		names = commandNames()
	}
	elems := make([]resp.Value, 0, len(names)*2)
	for _, n := range names {
		c, ok := Commands[strings.ToUpper(n)]
		if !ok {
			continue
		}
		flags := []string{}
		if c.ReadOnly {
			flags = append(flags, "readonly")
		}
		docs := []resp.Value{
			resp.NewBulkString("summary"), resp.NewBulkString(c.Summary),
			resp.NewBulkString("since"), resp.NewBulkString("1.0.0"),
			resp.NewBulkString("arity"), resp.NewInt(int64(c.Arity)),
			resp.NewBulkString("flags"), stringArray(flags),
		}
		elems = append(elems, resp.NewBulkString(strings.ToLower(c.Name)), resp.NewArray(docs))
	}
	return resp.NewArray(elems)
}

func commandInfo(names []string) resp.Value {
	if len(names) == 0 {
		names = commandNames()
	}
	elems := make([]resp.Value, 0, len(names))
	for _, n := range names {
		c, ok := Commands[strings.ToUpper(n)]
		if !ok {
			continue
		}
		flags := []string{}
		if c.ReadOnly {
			flags = append(flags, "readonly")
		}
		row := []resp.Value{
			resp.NewBulkString(strings.ToLower(c.Name)),
			resp.NewInt(int64(c.Arity)),
			stringArray(flags),
			resp.NewInt(1), resp.NewInt(1), resp.NewInt(1),
			resp.NewArray([]resp.Value{}), resp.NewArray([]resp.Value{}), resp.NewArray([]resp.Value{}),
			resp.NewArray([]resp.Value{}),
		}
		elems = append(elems, resp.NewArray(row))
	}
	return resp.NewArray(elems)
}

func stringArray(ss []string) resp.Value {
	elems := make([]resp.Value, len(ss))
	for i, s := range ss {
		elems[i] = resp.NewBulkString(s)
	}
	return resp.NewArray(elems)
}

// role returns the node's role for INFO, taking the raft state into account.
func (s *Server) role() string {
	if s.raft.Leader() == s.opts.NodeID && s.raft.Leader() != 0 {
		return "leader"
	}
	return "follower"
}
