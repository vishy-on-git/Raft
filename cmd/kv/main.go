package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/vishy-on-git/Raft-KV/server/node"
	pb "github.com/vishy-on-git/Raft-KV/server/raft_proto"
	"go.yaml.in/yaml/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

func main() {
	config := flag.String("config", "server/config.yaml", "cluster config")
	ns := flag.String("ns", "default", "namespace")
	flag.Parse()
	args := flag.Args()
	op := strings.ToUpper(flag.Arg(0))
	size := map[string]int{"GET": 2, "DEL": 2, "PUT": 3, "ADD": 3, "CAS": 4}[op]
	if size == 0 || len(args) != size {
		fmt.Fprintln(os.Stderr, "usage: kv [-ns name] get KEY | del KEY | put KEY VALUE | add KEY VALUE | cas KEY EXPECTED VALUE")
		os.Exit(2)
	}
	cmd := &pb.Command{Operation: op, Key: args[1], Namespace: *ns}
	if size >= 3 {
		cmd.Value = args[size-1]
	}
	if size == 4 {
		cmd.Expected = args[2]
	}
	result, err := execute(*config, cmd)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if !result.Success {
		reason := map[string]string{"GET": "key not found", "DEL": "key not found", "ADD": "key already exists", "CAS": "key missing or value mismatch"}
		fmt.Fprintln(os.Stderr, reason[op])
		os.Exit(1)
	}
	if op == "GET" {
		fmt.Println(result.Value)
	} else {
		fmt.Println("OK")
	}
}

func execute(path string, cmd *pb.Command) (*pb.Result, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var config struct {
		Nodes []node.Node `yaml:"nodes"`
	}
	if err = yaml.Unmarshal(data, &config); err != nil {
		return nil, err
	}
	var clients []pb.KeyValueClient
	for _, n := range config.Nodes {
		conn, err := grpc.NewClient(n.Address, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return nil, err
		}
		defer conn.Close()
		clients = append(clients, pb.NewKeyValueClient(conn))
	}
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	for ctx.Err() == nil {
		for _, client := range clients {
			probe, stop := context.WithTimeout(ctx, 300*time.Millisecond)
			r, err := client.IsLeader(probe, &pb.LeaderRequest{})
			stop()
			if err != nil || !r.Leader {
				continue
			}
			result, err := client.Execute(ctx, cmd)
			// Retry only explicit rejections before the command entered the log.
			if status.Code(err) == codes.FailedPrecondition {
				continue
			}
			return result, err
		}
		time.Sleep(100 * time.Millisecond)
	}
	return nil, fmt.Errorf("no leader reachable in %s", path)
}
