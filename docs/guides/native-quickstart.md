# Native Three-Process Quickstart

Run from a clean checkout with Go `1.27+` installed (`CGO_ENABLED=1` recommended on Linux for `-race` verification):

```bash
go build -trimpath -o bin/verityd ./cmd/verityd
go build -trimpath -o bin/verityctl ./cmd/verityctl
go build -trimpath -o bin/veritycluster ./cmd/veritycluster
```

## 1. Initialize and Start an Isolated Cluster

```bash
./bin/veritycluster init --workspace ./tmp-cluster --peer-base-port 17001 --client-base-port 18001 --json
./bin/veritycluster up --workspace ./tmp-cluster --wait --json
```

In a second terminal:

```bash
CFG=./tmp-cluster/cluster.json
./bin/veritycluster status --workspace ./tmp-cluster --json
./bin/verityctl session init --dir ./tmp-sess-init --config "$CFG" --json
./bin/verityctl txn --config "$CFG" --session ./tmp-sess-init --command ./configs/transactions/init_accounts.example.json --json
./bin/verityctl session ack-result --dir ./tmp-sess-init --config "$CFG" --json
```

## 2. Submit a Durable Transfer and Verify a Single Snapshot

```bash
./bin/verityctl session init --dir ./tmp-sess-c --config "$CFG" --json
./bin/verityctl transfer --config "$CFG" --session ./tmp-sess-c --src acct:A --dst acct:B --amount 125 --json
./bin/verityctl get-many --config "$CFG" --key acct:A --key acct:B --json
./bin/verityctl session ack-result --dir ./tmp-sess-c --config "$CFG" --json
```

## 3. Graceful Shutdown and Data-Preserving Restart

```bash
./bin/veritycluster down --workspace ./tmp-cluster --json
./bin/veritycluster up --workspace ./tmp-cluster --wait --json
./bin/verityctl get-many --config "$CFG" --key acct:A --key acct:B --json
```

All durable Raft state (`./tmp-cluster/data/node-*`) and client session state (`./tmp-sess-*`) are preserved across `down` and `up`.
