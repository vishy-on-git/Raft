package node

import (
	"math/rand/v2"
	"time"
)

func (s *Server) resetDeadline() {
	s.deadline = time.Now().Add(minElectionTimeout + rand.N(minElectionTimeout))
}

func (s *Server) majority() int { return (len(s.peers)+1)/2 + 1 }
func (s *Server) last() int64   { return int64(len(s.entries)) - 1 }
func (s *Server) termAt(i int64) int64 {
	if i < 0 {
		return 0
	}
	return s.entries[i].Term
}
