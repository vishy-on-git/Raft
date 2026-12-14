package node

import (
	"context"
	"errors"
	"fmt"
	"log"

	"sync"
	"time"

	pb "github.com/vishy-on-git/Raft-KV/server/raft_proto"
	sm "github.com/vishy-on-git/Raft-KV/server/state_machine"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type peer struct {
	conn        *grpc.ClientConn
	client      pb.RaftClient
	next, match int64
	busy        bool
}

// All mutable state is protected by mu. Published log entries are immutable.
type Server struct {
	pb.UnimplementedRaftServer
	pb.UnimplementedKeyValueServer
	pending               map[*pb.LogEntry]chan *pb.Result
	mu                    sync.Mutex
	id, path              string
	peers                 map[string]*peer
	role, votes           int
	deadline              time.Time
	term, commit, applied int64
	votedFor              string
	entries               []*pb.LogEntry
	kv                    sm.StateMachine
	failure               error
	done                  chan struct{}
}

func NewServer(self Node, others []Node, path string) (*Server, error) {
	s := &Server{pending: make(map[*pb.LogEntry]chan *pb.Result), id: self.Id, path: path, peers: make(map[string]*peer), commit: -1, applied: -1, kv: make(sm.StateMachine), done: make(chan struct{})}
	if self.Id == "" || self.Address == "" || path == "" {
		return nil, errors.New("missing node ID, address or storage path")
	}
	if err := s.restore(); err != nil {
		return nil, err
	}
	seen := map[string]bool{self.Address: true}
	for _, n := range others {
		if n.Id == "" || n.Id == self.Id || s.peers[n.Id] != nil || n.Address == "" || seen[n.Address] {
			s.Close()
			return nil, fmt.Errorf("invalid or duplicate peer %v", n)
		}
		seen[n.Address] = true
		conn, err := grpc.NewClient(n.Address, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			s.Close()
			return nil, err
		}
		s.peers[n.Id] = &peer{conn: conn, client: pb.NewRaftClient(conn)}
	}
	s.resetDeadline()
	return s, nil
}

func (s *Server) Close() {
	for _, p := range s.peers {
		p.conn.Close()
	}
}

func (s *Server) Run(ctx context.Context) error {
	tick := time.NewTicker(heartbeatInterval)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-s.done:
			return s.failure
		case <-tick.C:
			s.mu.Lock()
			if s.failure == nil {
				if s.role == LEADER {
					s.replicate(ctx)
				} else if !time.Now().Before(s.deadline) {
					s.campaign(ctx)
				}
			}
			s.mu.Unlock()
		}
	}
}

func (s *Server) Status() (role int, term, commit, applied int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.role, s.term, s.commit, s.applied
}

// Get reads local applied state, which may lag the leader.
func (s *Server) Get(ns, key string) (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.kv.Get(ns, key)
}

// Propose returns the local index. Replication and commitment are asynchronous.
func (s *Server) Propose(op, ns, key, value, expected string) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.submit(&pb.Command{Operation: op, Namespace: ns, Key: key, Value: value, Expected: expected}, nil)
}

func (s *Server) stepDown(term int64) {
	if term > s.term {
		s.term = term
		s.votedFor = ""
	}
	if s.role == LEADER {
		for e, ch := range s.pending {
			close(ch)
			delete(s.pending, e)
		}
		s.resetDeadline()
	}
	s.role = FOLLOWER
}

func (s *Server) becomeLeader() {
	s.role = LEADER
	log.Printf("%s elected leader for term %d", s.id, s.term)
	for _, p := range s.peers {
		p.next = s.last() + 1
		p.match = -1
	}
	// Commit a current-term entry so inherited entries can become committed.
	s.entries = append(s.entries, &pb.LogEntry{Term: s.term, Operation: "NOOP"})
	s.advanceCommit()
	s.save()
}
