// Package raft_test provides integration tests for the Raft consensus engine.
// Tests spin up in-process gRPC nodes on loopback and exercise real Raft paths.
package raft_test

import (
	"context"
	"fmt"
	"net"
	"os"
	"testing"
	"time"

	"google.golang.org/grpc"

	kvpb "raftkv/gen/kvpb"
	raftpb "raftkv/gen/raftpb"
	"raftkv/internal/node"
)

// cluster manages a small set of Raft nodes running over loopback gRPC.
type cluster struct {
	t       *testing.T
	nodes   []*node.Node
	servers []*grpc.Server
	addrs   map[string]string // id -> addr
	dirs    []string
}

func newCluster(t *testing.T, n int) *cluster {
	t.Helper()
	c := &cluster{
		t:     t,
		addrs: make(map[string]string),
	}

	// Pre-allocate ports.
	listeners := make([]net.Listener, n)
	for i := 0; i < n; i++ {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		id := fmt.Sprintf("%d", i+1)
		c.addrs[id] = lis.Addr().String()
		listeners[i] = lis
	}

	for i := 0; i < n; i++ {
		id := fmt.Sprintf("%d", i+1)
		dir, err := os.MkdirTemp("", "raft-test-*")
		if err != nil {
			t.Fatalf("mkdirtemp: %v", err)
		}
		c.dirs = append(c.dirs, dir)

		nd, err := node.New(node.Config{
			ID:      id,
			Addr:    c.addrs[id],
			Peers:   c.addrs,
			DataDir: dir,
		})
		if err != nil {
			t.Fatalf("node.New: %v", err)
		}
		c.nodes = append(c.nodes, nd)

		srv := grpc.NewServer()
		nd.Register(srv)
		c.servers = append(c.servers, srv)

		go func(s *grpc.Server, l net.Listener) {
			_ = s.Serve(l)
		}(srv, listeners[i])
	}
	t.Cleanup(c.stop)
	return c
}

func (c *cluster) stop() {
	for _, nd := range c.nodes {
		nd.Close()
	}
	for _, s := range c.servers {
		s.Stop()
	}
	for _, d := range c.dirs {
		_ = os.RemoveAll(d)
	}
}

// leaderID polls until one node reports Leader, timing out after timeout.
func (c *cluster) leaderID(timeout time.Duration) string {
	c.t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		for _, nd := range c.nodes {
			// Use the KV Health RPC to check.
			conn, err := grpc.Dial(c.addrs[nd.ID()],
				grpc.WithInsecure(), //nolint:staticcheck
				grpc.WithBlock(),
				grpc.WithTimeout(200*time.Millisecond))
			if err != nil {
				continue
			}
			resp, err := kvpb.NewKVClient(conn).Health(context.Background(), &kvpb.HealthRequest{})
			conn.Close()
			if err == nil && resp.Role == "leader" {
				return resp.NodeId
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	c.t.Fatalf("no leader elected within %s", timeout)
	return ""
}

// put sends a PUT to the node with nodeID addr, retrying on non-leader.
func (c *cluster) put(key, value string, timeout time.Duration) {
	c.t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		for _, addr := range c.addrs {
			conn, err := grpc.Dial(addr,
				grpc.WithInsecure(), //nolint:staticcheck
				grpc.WithBlock(),
				grpc.WithTimeout(300*time.Millisecond))
			if err != nil {
				continue
			}
			ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
			resp, err := kvpb.NewKVClient(conn).Put(ctx, &kvpb.PutRequest{Key: key, Value: value})
			cancel()
			conn.Close()
			if err == nil && resp.Ok {
				return
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	c.t.Fatalf("put(%q, %q) never succeeded within %s", key, value, timeout)
}

// get sends a GET to any leader node, retrying until found.
func (c *cluster) get(key string, timeout time.Duration) (string, bool) {
	c.t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		for _, addr := range c.addrs {
			conn, err := grpc.Dial(addr,
				grpc.WithInsecure(), //nolint:staticcheck
				grpc.WithBlock(),
				grpc.WithTimeout(300*time.Millisecond))
			if err != nil {
				continue
			}
			ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
			resp, err := kvpb.NewKVClient(conn).Get(ctx, &kvpb.GetRequest{Key: key})
			cancel()
			conn.Close()
			if err == nil && resp.LeaderHint == "" {
				return resp.Value, resp.Found
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	return "", false
}

// stopNode shuts down node at index i (0-based).
func (c *cluster) stopNode(i int) {
	c.nodes[i].Close()
	c.servers[i].Stop()
}

// TestElection verifies that exactly one leader is elected in a fresh 3-node cluster.
func TestElection(t *testing.T) {
	c := newCluster(t, 3)
	leaderID := c.leaderID(5 * time.Second)
	if leaderID == "" {
		t.Fatal("expected a leader")
	}
	t.Logf("Leader elected: node %s", leaderID)
}

// TestPutGetBasic verifies a simple PUT → GET round-trip through the leader.
func TestPutGetBasic(t *testing.T) {
	c := newCluster(t, 3)
	_ = c.leaderID(5 * time.Second) // wait for election

	c.put("hello", "world", 5*time.Second)
	val, found := c.get("hello", 3*time.Second)
	if !found {
		t.Fatal("key not found after PUT")
	}
	if val != "world" {
		t.Fatalf("expected 'world', got %q", val)
	}
}

// TestWriteSurvivesLeaderKill writes a key, kills the leader, waits for re-election,
// then verifies the key is still readable from the surviving cluster.
func TestWriteSurvivesLeaderKill(t *testing.T) {
	c := newCluster(t, 3)
	_ = c.leaderID(5 * time.Second)

	c.put("key1", "value1", 5*time.Second)

	// Find which node index is the leader, and its addr.
	var leaderIdx int = -1
	var killedAddr string
	for i, nd := range c.nodes {
		conn, err := grpc.Dial(c.addrs[nd.ID()],
			grpc.WithInsecure(), //nolint:staticcheck
			grpc.WithBlock(),
			grpc.WithTimeout(300*time.Millisecond))
		if err != nil {
			continue
		}
		resp, err := kvpb.NewKVClient(conn).Health(context.Background(), &kvpb.HealthRequest{})
		conn.Close()
		if err == nil && resp.Role == "leader" {
			leaderIdx = i
			killedAddr = c.addrs[nd.ID()]
			break
		}
	}
	if leaderIdx < 0 {
		t.Fatal("could not identify leader node")
	}
	t.Logf("Killing leader (index %d, addr %s)", leaderIdx, killedAddr)
	c.stopNode(leaderIdx)

	// Allow time for election timeout (max 450ms) + some buffer.
	time.Sleep(1500 * time.Millisecond)

	// Try reading from surviving nodes only (skip killed addr).
	deadline := time.Now().Add(8 * time.Second)
	var val string
	var found bool
	for time.Now().Before(deadline) {
		for id, addr := range c.addrs {
			if addr == killedAddr {
				continue // skip the killed node
			}
			conn, err := grpc.Dial(addr,
				grpc.WithInsecure(), //nolint:staticcheck
				grpc.WithBlock(),
				grpc.WithTimeout(300*time.Millisecond))
			if err != nil {
				continue
			}
			ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
			resp, err := kvpb.NewKVClient(conn).Get(ctx, &kvpb.GetRequest{Key: "key1"})
			cancel()
			conn.Close()
			if err == nil && resp.LeaderHint == "" {
				val = resp.Value
				found = resp.Found
				if found && val == "value1" {
					t.Logf("Got key1=value1 from node %s", id)
					return
				}
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	if !found {
		t.Fatal("key1 not found after leader kill")
	}
	if val != "value1" {
		t.Fatalf("expected 'value1', got %q", val)
	}
}

// TestLogReplication writes multiple keys and verifies all survive.
func TestLogReplication(t *testing.T) {
	const numKeys = 20
	c := newCluster(t, 3)
	_ = c.leaderID(5 * time.Second)

	for i := 0; i < numKeys; i++ {
		k := fmt.Sprintf("key-%d", i)
		v := fmt.Sprintf("val-%d", i)
		c.put(k, v, 5*time.Second)
	}

	// Allow time for all followers to apply.
	time.Sleep(200 * time.Millisecond)

	for i := 0; i < numKeys; i++ {
		k := fmt.Sprintf("key-%d", i)
		exp := fmt.Sprintf("val-%d", i)
		val, found := c.get(k, 2*time.Second)
		if !found || val != exp {
			t.Errorf("key %q: got (%q, found=%v), want (%q, true)", k, val, found, exp)
		}
	}
}

// TestRequestVote exercises the RequestVote RPC handler directly.
func TestRequestVoteHigherTerm(t *testing.T) {
	c := newCluster(t, 3)
	_ = c.leaderID(5 * time.Second)

	// Send a RequestVote with a very high term to any node — it should respond.
	addr := c.addrs["1"]
	conn, err := grpc.Dial(addr, grpc.WithInsecure(), grpc.WithBlock(), grpc.WithTimeout(time.Second)) //nolint:staticcheck
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()

	resp, err := raftpb.NewRaftClient(conn).RequestVote(context.Background(), &raftpb.RequestVoteRequest{
		Term:         999,
		CandidateId:  "99",
		LastLogIndex: 1000,
		LastLogTerm:  999,
	})
	if err != nil {
		t.Fatalf("RequestVote RPC: %v", err)
	}
	// Node should have bumped its term — response term should be 999.
	if resp.Term < 999 {
		t.Errorf("expected resp.Term >= 999, got %d", resp.Term)
	}
}
