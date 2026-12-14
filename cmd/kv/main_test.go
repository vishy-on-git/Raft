package main

import (
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"testing"

	"github.com/vishy-on-git/Raft-KV/server/node"
	pb "github.com/vishy-on-git/Raft-KV/server/raft_proto"
	"google.golang.org/grpc"
)

// Exercise the CLI's discovery and command path with real RPCs and ephemeral ports.
func TestClientFailover(t *testing.T) {
	dir := t.TempDir()
	config := filepath.Join(dir, "cluster.yaml")
	yaml := "nodes:\n"
	var nodes []node.Node
	var listeners []net.Listener
	for _, id := range []string{"a", "b", "c"} {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { l.Close() })
		listeners = append(listeners, l)
		nodes = append(nodes, node.Node{Id: id, Address: l.Addr().String()})
		yaml += fmt.Sprintf("  - id: %s\n    address: %s\n", id, l.Addr())
	}
	if err := os.WriteFile(config, []byte(yaml), 0600); err != nil {
		t.Fatal(err)
	}
	servers := map[*node.Server]func(){}
	for i, self := range nodes {
		peers := append([]node.Node{}, nodes[:i]...)
		peers = append(peers, nodes[i+1:]...)
		s, err := node.NewServer(self, peers, filepath.Join(dir, self.Id+".json"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(s.Close)
		g := grpc.NewServer()
		pb.RegisterRaftServer(g, s)
		pb.RegisterKeyValueServer(g, s)
		go g.Serve(listeners[i])
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() {
			defer close(done)
			if err := s.Run(ctx); err != nil {
				t.Error(err)
			}
		}()
		stop := func() { cancel(); g.Stop(); <-done }
		servers[s] = stop
		t.Cleanup(stop)
	}
	check := func(op, value, expected string, success bool, want string) {
		t.Helper()
		r, err := execute(config, &pb.Command{Operation: op, Namespace: "users", Key: "42", Value: value, Expected: expected})
		if err != nil || r.Success != success || r.Value != want {
			t.Fatalf("%s returned %v, %v; expected success=%t value=%q", op, r, err, success, want)
		}
	}
	check("PUT", "first", "", true, "")
	stopped := false
	for s, stop := range servers {
		if role, _, _, _ := s.Status(); role == node.LEADER {
			stop()
			stopped = true
			break
		}
	}
	if !stopped {
		t.Fatal("no leader to stop")
	}
	check("GET", "", "", true, "first")
	check("CAS", "second", "first", true, "")
	check("ADD", "duplicate", "", false, "")
	check("GET", "", "", true, "second")
	check("DEL", "", "", true, "")
	check("GET", "", "", false, "")
}
