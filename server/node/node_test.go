package node

import (
	"context"
	pb "github.com/vishy-on-git/Raft-KV/server/raft_proto"
	"google.golang.org/grpc"
	"net"
	"path/filepath"
	"testing"
	"time"
)

func openNode(t *testing.T, self Node, others []Node, path string) *Server {
	t.Helper()
	s, err := NewServer(self, others, path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	return s
}

func eventually(t *testing.T, ok func() bool) {
	t.Helper()
	limit := time.Now().Add(6 * time.Second)
	for time.Now().Before(limit) {
		if ok() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("timed out waiting for cluster")
}

func TestCluster(t *testing.T) {
	var nodes []Node
	var listeners []net.Listener
	for _, id := range []string{"a", "b", "c"} {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		listeners = append(listeners, l)
		nodes = append(nodes, Node{id, l.Addr().String()})
	}
	active := map[string]*Server{}
	stops := map[string]func(){}
	for i, n := range nodes {
		others := append([]Node{}, nodes[:i]...)
		others = append(others, nodes[i+1:]...)
		s := openNode(t, n, others, filepath.Join(t.TempDir(), "state"))
		active[n.Id] = s
		g := grpc.NewServer()
		pb.RegisterRaftServer(g, s)
		go g.Serve(listeners[i])
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() {
			defer close(done)
			if err := s.Run(ctx); err != nil {
				t.Error(err)
			}
		}()
		stops[n.Id] = func() { cancel(); g.Stop(); <-done }
		t.Cleanup(stops[n.Id])
	}
	elect := func() *Server {
		var leader *Server
		eventually(t, func() bool {
			count := 0
			for _, s := range active {
				if role, _, _, _ := s.Status(); role == LEADER {
					leader = s
					count++
				}
			}
			return count == 1
		})
		return leader
	}
	write := func(leader *Server, value string) {
		if _, err := leader.Propose("PUT", "ns", "key", value, ""); err != nil {
			t.Fatal(err)
		}
		eventually(t, func() bool {
			for _, s := range active {
				if v, _ := s.Get("ns", "key"); v != value {
					return false
				}
			}
			return true
		})
	}
	first := elect()
	write(first, "before")
	stops[first.id]()
	delete(active, first.id)
	write(elect(), "after")
}

func TestRecovery(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state")
	self := Node{"a", "localhost:1234"}
	peers := []Node{{"b", "localhost:1235"}, {"c", "localhost:1236"}}
	s := openNode(t, self, peers, path)
	ctx := t.Context()
	vote, err := s.RequestVote(ctx, &pb.RequestVoteRequest{Term: 2, CandidateId: "b", LastLogIndex: -1})
	if err != nil || !vote.VoteGranted {
		t.Fatal(vote, err)
	}
	r, err := s.AppendEntries(ctx, &pb.AppendEntriesRequest{Term: 2, LeaderId: "b", PrevLogIndex: -1, Entries: []*pb.LogEntry{
		{Term: 1, Operation: "PUT", Key: "k", Value: "committed"},
		{Term: 2, Operation: "PUT", Key: "k", Value: "pending"},
	}, LeaderCommit: 0})
	if err != nil || !r.Success {
		t.Fatal(r, err)
	}
	s.Close()
	s = openNode(t, self, peers, path)
	if v, _ := s.Get("", "k"); v != "committed" {
		t.Fatal(v)
	}
	vote, err = s.RequestVote(ctx, &pb.RequestVoteRequest{Term: 2, CandidateId: "c", LastLogIndex: 1, LastLogTerm: 2})
	if err != nil || vote.VoteGranted {
		t.Fatal(vote, err)
	}
	r, err = s.AppendEntries(ctx, &pb.AppendEntriesRequest{Term: 3, LeaderId: "c", PrevLogIndex: 0, PrevLogTerm: 1, Entries: []*pb.LogEntry{{Term: 3, Operation: "CAS", Key: "k", CasValue: "committed", Value: "replaced"}}, LeaderCommit: 1})
	if err != nil || !r.Success {
		t.Fatal(r, err)
	}
	if v, _ := s.Get("", "k"); v != "replaced" {
		t.Fatal(v)
	}
}

func TestSingleNode(t *testing.T) {
	s := openNode(t, Node{"a", "localhost:1234"}, nil, filepath.Join(t.TempDir(), "state"))
	s.campaign(t.Context())
	if _, err := s.Propose("ADD", "ns", "k", "one", ""); err != nil {
		t.Fatal(err)
	}
	if v, _ := s.Get("ns", "k"); v != "one" {
		t.Fatal(v)
	}
}

func TestKV(t *testing.T) {
	s := openNode(t, Node{"a", "localhost:1234"}, nil, filepath.Join(t.TempDir(), "state"))
	s.campaign(t.Context())
	for _, tc := range []struct {
		op, ns, val, expected string
		ok                    bool
		want                  string
	}{
		{"GET", "a", "", "", false, ""},
		{"ADD", "a", "one", "", true, ""},
		{"ADD", "a", "two", "", false, ""},
		{"GET", "b", "", "", false, ""},
		{"CAS", "a", "two", "wrong", false, ""},
		{"CAS", "a", "two", "one", true, ""},
		{"GET", "a", "", "", true, "two"},
		{"DEL", "a", "", "", true, ""},
		{"GET", "a", "", "", false, ""},
	} {
		r, err := s.Execute(t.Context(), &pb.Command{Operation: tc.op, Namespace: tc.ns, Key: "k", Value: tc.val, Expected: tc.expected})
		if err != nil || r.Success != tc.ok || r.Value != tc.want {
			t.Fatalf("%+v: %v %v", tc, r, err)
		}
	}
}

func TestNoQuorum(t *testing.T) {
	s := openNode(t, Node{"a", "localhost:1234"}, []Node{{"b", "localhost:1235"}}, filepath.Join(t.TempDir(), "state"))
	s.term = 1
	s.becomeLeader()
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	if _, err := s.Execute(ctx, &pb.Command{Operation: "PUT", Key: "k", Value: "v"}); err == nil {
		t.Fatal("accepted without quorum")
	}
	if _, ok := s.Get("", "k"); ok {
		t.Fatal("applied without quorum")
	}
}
