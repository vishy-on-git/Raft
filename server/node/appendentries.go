package node

import (
	"context"
	pb "github.com/vishy-on-git/Raft-KV/server/raft_proto"
	"google.golang.org/protobuf/proto"
	"slices"
)

func (s *Server) AppendEntries(_ context.Context, r *pb.AppendEntriesRequest) (*pb.AppendEntriesResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failure != nil {
		return nil, s.failure
	}
	out := &pb.AppendEntriesResponse{Term: s.term}
	if r.Term < s.term || s.peers[r.LeaderId] == nil {
		return out, nil
	}
	dirty := r.Term > s.term
	s.stepDown(r.Term)
	s.resetDeadline()
	out.Term = s.term
	prev := r.PrevLogIndex
	if prev >= -1 && prev <= s.last() && s.termAt(prev) == r.PrevLogTerm && validEntries(r.Entries, r.PrevLogTerm, r.Term) {
		out.Success = true
		for i, e := range r.Entries {
			idx := prev + 1 + int64(i)
			if idx <= s.last() && s.termAt(idx) == e.Term {
				continue
			}
			if idx <= s.commit {
				out.Success = false
				break
			}
			s.entries = s.entries[:idx]
			for _, entry := range r.Entries[i:] {
				s.entries = append(s.entries, proto.CloneOf(entry))
			}
			dirty = true
			break
		}
		// Only the prefix matched by this request is known to agree with the leader.
		if n := min(r.LeaderCommit, prev+int64(len(r.Entries))); out.Success && n > s.commit {
			s.commit = n
			dirty = true
		}
	}
	if dirty {
		if err := s.save(); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func (s *Server) replicate(ctx context.Context) {
	for _, p := range s.peers {
		if p.busy {
			continue
		}
		p.busy = true
		end := min(s.last()+1, p.next+64)
		req := &pb.AppendEntriesRequest{Term: s.term, LeaderId: s.id, PrevLogIndex: p.next - 1, PrevLogTerm: s.termAt(p.next - 1), Entries: slices.Clone(s.entries[p.next:end]), LeaderCommit: s.commit}
		go s.sendAppend(ctx, p, req)
	}
}

func (s *Server) sendAppend(ctx context.Context, p *peer, req *pb.AppendEntriesRequest) {
	rpc, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	r, err := p.client.AppendEntries(rpc, req)
	s.mu.Lock()
	defer s.mu.Unlock()
	p.busy = false
	if s.failure != nil || err != nil || ctx.Err() != nil {
		return
	}
	if r.Term > s.term {
		s.stepDown(r.Term)
		s.save()
		return
	}
	if s.role != LEADER || s.term != req.Term || r.Term != s.term {
		return
	}
	if !r.Success {
		p.next = max(0, p.next-1)
		return
	}
	p.match = req.PrevLogIndex + int64(len(req.Entries))
	p.next = p.match + 1
	if s.advanceCommit() {
		s.save()
	}
}

func (s *Server) advanceCommit() bool {
	for i := s.last(); i > s.commit && s.termAt(i) == s.term; i-- {
		count := 1
		for _, p := range s.peers {
			if p.match >= i {
				count++
			}
		}
		if count >= s.majority() {
			s.commit = i
			return true
		}
	}
	return false
}
