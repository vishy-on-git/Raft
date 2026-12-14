package node

import (
	"context"
	pb "github.com/vishy-on-git/Raft-KV/server/raft_proto"
)

func (s *Server) campaign(ctx context.Context) {
	s.term++
	s.role, s.votes, s.votedFor = CANDIDATE, 1, s.id
	s.resetDeadline()
	if s.save() != nil {
		return
	}
	if s.majority() == 1 {
		s.becomeLeader()
		return
	}
	req := &pb.RequestVoteRequest{Term: s.term, CandidateId: s.id, LastLogIndex: s.last(), LastLogTerm: s.termAt(s.last())}
	for _, p := range s.peers {
		go func() {
			rpc, cancel := context.WithTimeout(ctx, requestTimeout)
			defer cancel()
			r, err := p.client.RequestVote(rpc, req)
			if err != nil {
				return
			}
			s.mu.Lock()
			defer s.mu.Unlock()
			if s.failure != nil || ctx.Err() != nil {
				return
			}
			if r.Term > s.term {
				s.stepDown(r.Term)
				s.save()
				return
			}
			if s.role != CANDIDATE || s.term != req.Term || r.Term != s.term || !r.VoteGranted {
				return
			}
			s.votes++
			if s.votes >= s.majority() {
				s.becomeLeader()
				if s.failure == nil {
					s.replicate(ctx)
				}
			}
		}()
	}
}

func (s *Server) RequestVote(_ context.Context, r *pb.RequestVoteRequest) (*pb.RequestVoteResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failure != nil {
		return nil, s.failure
	}
	dirty := r.Term > s.term
	if dirty {
		s.stepDown(r.Term)
	}
	lastTerm := s.termAt(s.last())
	current := r.LastLogTerm > lastTerm || r.LastLogTerm == lastTerm && r.LastLogIndex >= s.last()
	grant := r.Term == s.term && s.peers[r.CandidateId] != nil && current && (s.votedFor == "" || s.votedFor == r.CandidateId)
	if grant {
		s.votedFor = r.CandidateId
		s.resetDeadline()
		dirty = true
	}
	if dirty {
		if err := s.save(); err != nil {
			return nil, err
		}
	}
	return &pb.RequestVoteResponse{Term: s.term, VoteGranted: grant}, nil
}
