package statemachine

import "strings"

// StateMachine is owned and synchronized by the Raft node.
type StateMachine map[string]map[string]string

func (sm StateMachine) Get(ns, key string) (string, bool) {
	v, ok := sm[ns][key]
	return v, ok
}

// Apply returns false for failed preconditions. Such commands still consume a log index.
func (sm StateMachine) Apply(op, ns, key, value, expected string) bool {
	old, exists := sm.Get(ns, key)
	switch strings.ToUpper(op) {
	case "ADD":
		if exists {
			return false
		}
	case "CAS":
		if !exists || old != expected {
			return false
		}
	case "DEL":
		delete(sm[ns], key)
		return exists
	case "PUT":
	default:
		return false
	}
	if sm[ns] == nil {
		sm[ns] = map[string]string{}
	}
	sm[ns][key] = value
	return true
}
