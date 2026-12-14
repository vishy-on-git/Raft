# Raft KV

A distributed key-value store written in Go. Three local nodes elect a leader,
replicate commands over gRPC, and recover committed data from disk. The default
cluster can keep serving requests when one node goes offline.

## Quick start

Use Go 1.26.5 or later. Run the commands from the repository root. The generated
protobuf bindings are checked in, so you can start the cluster without installing
`protoc`.

Start all three nodes in one terminal.

```sh
go run .
```

Wait for a log message like `node-2 elected leader for term 1`. Any node can
win the election. In a second terminal, store a value and update it only if
it still matches the value you read.

```sh
go run ./cmd/kv put greeting hello
# OK
go run ./cmd/kv get greeting
# hello
go run ./cmd/kv cas greeting hello "hello world"
# OK
go run ./cmd/kv get greeting
# hello world
```

Press Ctrl+C in the server terminal to stop all three nodes. Run `go run .`
again and repeat the last read to check that the value survived the restart.

## CLI reference

| Command | Behavior |
| --- | --- |
| `put KEY VALUE` | Create or overwrite a key. |
| `get KEY` | Print the stored value. A missing key returns an error. |
| `add KEY VALUE` | Create a key only if it does not exist. |
| `cas KEY EXPECTED VALUE` | Atomically replace the value if it matches `EXPECTED`. |
| `del KEY` | Delete an existing key. A missing key returns an error. |

The CLI uses the `default` namespace unless you pass `-ns`. Flags go before
the operation. The same key can hold different values in different namespaces.

```sh
go run ./cmd/kv -ns users put 42 Aryan
go run ./cmd/kv -ns orders put 42 shipped
go run ./cmd/kv -ns users get 42
# Aryan
go run ./cmd/kv -ns orders del 42
# OK
```

Keys must be nonempty. The entire protobuf command must fit within 60 KiB.
Successful writes print `OK`. Failed conditions and RPC errors produce a
nonzero exit status. If a connection drops or a request times out, a write
may still commit. Check the key before retrying a conditional update.

## Try leader failover

1. Stop the single-process cluster first so its ports are free.
2. Start each node in a **separate terminal** so you can stop one independently.

   ```sh
   go run . -id node-1
   go run . -id node-2
   go run . -id node-3
   ```

3. In a fourth terminal, run `go run ./cmd/kv put status ready`.
4. Find the terminal with the latest election message and press Ctrl+C there.
5. Once the remaining two nodes elect a leader, run `go run ./cmd/kv get status`.
   The CLI discovers the new leader and prints `ready`.
6. Restart the stopped node with its original command and data directory.
   It will catch up with the leader.

A majority of the configured nodes must be available to commit a command.
With only one of the three nodes running, both reads and writes will fail
or time out.

## Configuration

[server/config.yaml](server/config.yaml) defines the cluster membership.
The default nodes listen on `127.0.0.1` at ports `50051`, `50052`, and `50053`.
Each port serves both the Raft and key-value APIs.

| Flag | Applies to | Default | Purpose |
| --- | --- | --- | --- |
| `-id` | Server | All nodes | Start one configured node by ID. |
| `-config` | Server and CLI | `server/config.yaml` | Select the cluster configuration. |
| `-data` | Server | `data` | Set the directory for per-node JSON files. |
| `-ns` | CLI | `default` | Select a key namespace. |

Use the same membership configuration for every node and the CLI. Membership
is static. Run only one instance of each node ID. For an independent cluster,
use different ports and a fresh data directory.

If startup reports `address already in use`, check for an existing server on
that port. If the CLI reports `no leader reachable`, confirm that a majority
of nodes are running and that the CLI is using the correct configuration.

## How a request works

1. The [CLI](cmd/kv/main.go) calls `KeyValue.IsLeader` on configured nodes,
   then sends `KeyValue.Execute` to the leader.
2. The [leader](server/node/kv.go) appends the command to its log and replicates
   it to followers using [AppendEntries](server/node/appendentries.go).
3. Once a majority has replicated the entry, the leader commits it, applies
   it to the [state machine](server/state_machine/state_machine.go), and
   returns the result. Followers apply committed entries in log order.

GET also goes through the log. This keeps reads ordered with writes and
prevents an isolated leader from serving stale values. Each read therefore
requires a quorum and consumes disk space.

For Go callers, `Server.Get` reads local state and can be stale.
`Server.Propose` returns a local log index before commitment is guaranteed.
Use the [KeyValue gRPC API](server/raft_proto/raft.proto) to wait for a
committed result.

### Storage and limitations

Each node stores its current term, vote, log, and commit index in
`data/<node-id>.json`. On restart it rebuilds the in-memory store by replaying
the committed entries. The [storage implementation](server/node/storage.go)
rewrites the full file on durable changes. There is no log compaction or
snapshotting, so this design is best suited to small development clusters.

The gRPC endpoints use plaintext and have no authentication. Keep the
cluster on a trusted local network.

## Development

Run the suite with race detection and statement coverage.

```sh
go test -race -cover ./...
go vet ./...
```

The integration tests start temporary clusters on ephemeral loopback ports.
They require permission to bind local sockets. You can run the client
failover test independently.

```sh
go test -v -count=1 -run '^TestClientFailover$' ./cmd/kv
```

After editing [raft.proto](server/raft_proto/raft.proto), regenerate the Go
bindings with `protoc`, `protoc-gen-go`, and `protoc-gen-go-grpc` on your PATH.

```sh
cd server/raft_proto
protoc --go_out=paths=source_relative:. --go-grpc_out=paths=source_relative:. raft.proto
```
