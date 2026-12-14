package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"

	"github.com/vishy-on-git/Raft-KV/server/node"
	pb "github.com/vishy-on-git/Raft-KV/server/raft_proto"
	"go.yaml.in/yaml/v3"
	"google.golang.org/grpc"
)

func main() {
	id := flag.String("id", "", "start only this node (default: all configured nodes)")
	config := flag.String("config", "server/config.yaml", "cluster config")
	dir := flag.String("data", "data", "Raft storage directory")
	flag.Parse()
	if err := run(*id, *config, *dir); err != nil {
		log.Fatal(err)
	}
}

func run(id, config, dir string) error {
	data, err := os.ReadFile(config)
	if err != nil {
		return err
	}
	var cluster struct {
		Nodes []node.Node `yaml:"nodes"`
	}
	if err = yaml.Unmarshal(data, &cluster); err != nil {
		return err
	}
	if len(cluster.Nodes) == 0 {
		return fmt.Errorf("no nodes in %s", config)
	}
	seen := make(map[string]bool)
	var selected []node.Node
	for _, n := range cluster.Nodes {
		if !filepath.IsLocal(n.Id) || filepath.Base(n.Id) != n.Id || n.Id == "." || seen[n.Id] || n.Address == "" {
			return fmt.Errorf("invalid or duplicate node %q in %s", n.Id, config)
		}
		seen[n.Id] = true
		if id == "" || id == n.Id {
			selected = append(selected, n)
		}
	}
	if len(selected) == 0 {
		return fmt.Errorf("unknown node %q in %s", id, config)
	}
	if err = os.MkdirAll(dir, 0700); err != nil {
		return err
	}

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	results := make(chan error, len(selected))
	for _, self := range selected {
		go func() {
			err := serveNode(ctx, self, cluster.Nodes, dir)
			if err != nil {
				err = fmt.Errorf("%s: %w", self.Id, err)
			}
			results <- err
		}()
	}
	// A startup failure stops the whole local cluster. Wait for every listener to close.
	var first error
	for range selected {
		if err := <-results; err != nil && first == nil {
			first = err
		}
		cancel()
	}
	return first
}

func serveNode(parent context.Context, self node.Node, nodes []node.Node, dir string) error {
	var others []node.Node
	for _, n := range nodes {
		if n.Id != self.Id {
			others = append(others, n)
		}
	}
	listener, err := net.Listen("tcp", self.Address)
	if err != nil {
		return err
	}
	defer listener.Close()
	s, err := node.NewServer(self, others, filepath.Join(dir, self.Id+".json"))
	if err != nil {
		return err
	}
	defer s.Close()
	server := grpc.NewServer()
	pb.RegisterRaftServer(server, s)
	pb.RegisterKeyValueServer(server, s)
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	served := make(chan error, 1)
	go func() { served <- server.Serve(listener); cancel() }()
	log.Printf("%s listening on %s", self.Id, self.Address)
	err = s.Run(ctx)
	server.GracefulStop()
	if err != nil {
		return err
	}
	return <-served
}
