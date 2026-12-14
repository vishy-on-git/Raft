package node

import "time"

const (
	FOLLOWER = iota
	CANDIDATE
	LEADER
)
const (
	heartbeatInterval  = 50 * time.Millisecond
	requestTimeout     = 500 * time.Millisecond
	minElectionTimeout = 500 * time.Millisecond
)

type Node struct {
	Id      string `yaml:"id"`
	Address string `yaml:"address"`
}
