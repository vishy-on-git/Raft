package node

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	pb "github.com/vishy-on-git/Raft-KV/server/raft_proto"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestRejectedCommandsLeaveLogUnchanged(t *testing.T) {
	s := openNode(t, Node{"a", "localhost:1234"}, nil, filepath.Join(t.TempDir(), "state"))
	valid := &pb.Command{Operation: "PUT", Key: "k", Value: "v"}
	if _, err := s.Execute(t.Context(), valid); status.Code(err) != codes.FailedPrecondition || s.last() != -1 {
		t.Fatalf("follower returned %v, last index %d", err, s.last())
	}
	s.campaign(t.Context())
	before := s.last()
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	for _, tc := range []struct {
		name string
		ctx  context.Context
		cmd  *pb.Command
		code codes.Code
	}{
		{"empty key", t.Context(), &pb.Command{Operation: "GET"}, codes.InvalidArgument},
		{"unknown operation", t.Context(), &pb.Command{Operation: "RESET", Key: "k"}, codes.InvalidArgument},
		{"oversized", t.Context(), &pb.Command{Operation: "PUT", Key: "k", Value: strings.Repeat("x", 60*1024)}, codes.InvalidArgument},
		{"canceled", canceled, valid, codes.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := s.Execute(tc.ctx, tc.cmd); status.Code(err) != tc.code {
				t.Fatalf("got %v, want %v", err, tc.code)
			}
			if s.last() != before || len(s.pending) != 0 {
				t.Fatal("rejected request changed log or left a waiter")
			}
		})
	}
}

func TestConcurrentCASAndRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state")
	self := Node{"a", "localhost:1234"}
	s := openNode(t, self, nil, path)
	s.campaign(t.Context())
	if r, err := s.Execute(t.Context(), &pb.Command{Operation: "PUT", Key: "owner", Value: "free"}); err != nil || !r.Success {
		t.Fatal(r, err)
	}
	const writers = 12
	type outcome struct {
		value string
		err   error
		won   bool
	}
	results := make(chan outcome, writers)
	start := make(chan struct{})
	for i := range writers {
		go func() {
			<-start
			value := fmt.Sprintf("client-%d", i)
			r, err := s.Execute(t.Context(), &pb.Command{Operation: "CAS", Key: "owner", Expected: "free", Value: value})
			results <- outcome{value, err, r.GetSuccess()}
		}()
	}
	close(start)
	var winners []string
	for range writers {
		result := <-results
		if result.err != nil {
			t.Error(result.err)
		}
		if result.won {
			winners = append(winners, result.value)
		}
	}
	if len(winners) != 1 {
		t.Fatalf("expected one successful CAS, got %v", winners)
	}
	s.Close()
	restored := openNode(t, self, nil, path)
	if got, ok := restored.Get("", "owner"); !ok || got != winners[0] {
		t.Fatalf("restored %q, expected %q", got, winners[0])
	}
}

func TestHigherTermAbortsPendingWrite(t *testing.T) {
	s := openNode(t, Node{"a", "localhost:1234"}, []Node{{"b", "localhost:1235"}}, filepath.Join(t.TempDir(), "state"))
	s.term = 1
	s.becomeLeader()
	done := make(chan error, 1)
	go func() {
		_, err := s.Execute(t.Context(), &pb.Command{Operation: "PUT", Key: "k", Value: "uncommitted"})
		done <- err
	}()
	eventually(t, func() bool { s.mu.Lock(); defer s.mu.Unlock(); return len(s.pending) == 1 })
	r, err := s.AppendEntries(t.Context(), &pb.AppendEntriesRequest{Term: 2, LeaderId: "b", PrevLogIndex: -1, LeaderCommit: 0, Entries: []*pb.LogEntry{{Term: 2, Operation: "NOOP"}}})
	if err != nil || !r.Success {
		t.Fatal(r, err)
	}
	if err := <-done; status.Code(err) != codes.Aborted {
		t.Fatalf("expected Aborted, got %v", err)
	}
	if _, ok := s.Get("", "k"); ok {
		t.Fatal("overwritten command became visible")
	}
}
