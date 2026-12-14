package node

import (
	"encoding/json"
	"errors"
	pb "github.com/vishy-on-git/Raft-KV/server/raft_proto"
	"os"
	"path/filepath"
)

type diskState struct {
	ID      string
	Term    int64
	Vote    string
	Entries []*pb.LogEntry
	Commit  int64
}

func (s *Server) restore() error {
	data, err := os.ReadFile(s.path)
	if errors.Is(err, os.ErrNotExist) {
		return s.save()
	}
	if err != nil {
		return err
	}
	var d diskState
	if err = json.Unmarshal(data, &d); err != nil {
		return err
	}
	if d.ID != s.id || d.Term < 0 || d.Commit < -1 || d.Commit >= int64(len(d.Entries)) || !validEntries(d.Entries, 0, d.Term) {
		return errors.New("invalid Raft state")
	}
	s.term, s.votedFor, s.entries, s.commit = d.Term, d.Vote, d.Entries, d.Commit
	s.apply()
	return nil
}

func validEntries(entries []*pb.LogEntry, prev, term int64) bool {
	for _, e := range entries {
		if e == nil || e.Term < 1 || e.Term < prev || e.Term > term {
			return false
		}
		prev = e.Term
	}
	return true
}

func (s *Server) apply() {
	for s.applied < s.commit {
		e := s.entries[s.applied+1]
		var value string
		var ok bool
		switch e.Operation {
		case "GET":
			value, ok = s.kv.Get(e.Namespace, e.Key)
		case "NOOP":
		default:
			ok = s.kv.Apply(e.Operation, e.Namespace, e.Key, e.Value, e.CasValue)
		}
		if ch := s.pending[e]; ch != nil {
			ch <- &pb.Result{Success: ok, Value: value}
			delete(s.pending, e)
		}
		s.applied++
	}
}

// Stop participating if durability fails. Never acknowledge an unsaved vote or entry.
func (s *Server) save() error {
	if s.failure != nil {
		return s.failure
	}
	if err := s.writeState(); err != nil {
		s.failure = err
		close(s.done)
		return err
	}
	s.apply()
	return nil
}

func (s *Server) writeState() error {
	dir := filepath.Dir(s.path)
	f, err := os.CreateTemp(dir, ".raft-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	err = json.NewEncoder(f).Encode(diskState{s.id, s.term, s.votedFor, s.entries, s.commit})
	if err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	if err = os.Rename(f.Name(), s.path); err != nil {
		return err
	}
	parent, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer parent.Close()
	return parent.Sync()
}
