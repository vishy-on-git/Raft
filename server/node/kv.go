package node

import (
	"context"
	"strings"
	"time"

	pb "github.com/vishy-on-git/Raft-KV/server/raft_proto"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func (s *Server) IsLeader(context.Context, *pb.LeaderRequest) (*pb.LeaderResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return &pb.LeaderResponse{Leader: s.role == LEADER && s.failure == nil}, nil
}

// submit runs under mu. Register the waiter before save can apply a single-node commit.
func (s *Server) submit(c *pb.Command, ch chan *pb.Result) (int64, error) {
	if s.failure != nil {
		return -1, status.Error(codes.Unavailable, "storage failure")
	}
	if s.role != LEADER {
		return -1, status.Error(codes.FailedPrecondition, "not leader")
	}
	op := strings.ToUpper(c.Operation)
	switch op {
	case "GET", "PUT", "ADD", "DEL", "CAS":
	default:
		return -1, status.Error(codes.InvalidArgument, "unknown operation")
	}
	if c.Key == "" || proto.Size(c) > 60*1024 {
		return -1, status.Error(codes.InvalidArgument, "key required and command must fit within 60 KiB")
	}
	e := &pb.LogEntry{Term: s.term, Operation: op, Namespace: c.Namespace, Key: c.Key, Value: c.Value, CasValue: c.Expected}
	if ch != nil {
		s.pending[e] = ch
	}
	s.entries = append(s.entries, e)
	s.advanceCommit()
	if s.save() != nil {
		delete(s.pending, e)
		return -1, status.Error(codes.Unavailable, "storage failure")
	}
	return s.last(), nil
}

// Even GET goes through the log so an isolated leader cannot serve stale reads.
func (s *Server) Execute(ctx context.Context, c *pb.Command) (*pb.Result, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	ch := make(chan *pb.Result, 1)
	s.mu.Lock()
	if ctx.Err() != nil {
		s.mu.Unlock()
		return nil, status.FromContextError(ctx.Err()).Err()
	}
	idx, err := s.submit(c, ch)
	if err != nil {
		s.mu.Unlock()
		return nil, err
	}
	e := s.entries[idx]
	s.mu.Unlock()
	defer func() { s.mu.Lock(); delete(s.pending, e); s.mu.Unlock() }()
	select {
	case result, ok := <-ch:
		if !ok {
			return nil, status.Error(codes.Aborted, "leadership changed, outcome unknown")
		}
		return result, nil
	case <-s.done:
		return nil, status.Error(codes.Unavailable, "storage failure")
	case <-ctx.Done():
		return nil, status.FromContextError(ctx.Err()).Err()
	}
}
