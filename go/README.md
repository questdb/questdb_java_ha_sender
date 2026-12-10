# Go HA sender (QWP)

A Go port of the Java/Rust/C++ `CsvParallelSender`, on the
[`go-questdb-client`](https://github.com/questdb/go-questdb-client) **v4 QWP
(WebSocket)** transport. It replays a CSV of trades in a loop across N worker
goroutines **and** runs a concurrent probe that queries the latest ingested
timestamp and the serving node's role — ingest and query at the same time, with
HA (per-worker store-and-forward + multi-host failover).

## Build

Uses the published `github.com/questdb/go-questdb-client/v4` **v4.3.1**, which includes the
full QWP transport (store-and-forward, typed errors, failover and the query client). Needs
Go 1.23+.

```bash
go build .
```

Transports are `qwp` (default) and `ilp`. Unlike the other ports there is no `qwpudp` here.

## Run

```bash
# QWP (default): 2 HA senders + live probe, server-assigned timestamps
go run . -addrs localhost:9000 -total-events 100000 -num-senders 2 \
    -csv ../trades20250728.csv.gz

# Enterprise TLS + auth, multi-host failover, durable ACKs, self-signed cert
go run . -protocol qwp \
    -addrs node-a:9000,node-b:9000 \
    -token "$QDB_TOKEN" -tls-verify unsafe_off \
    -enterprise -total-events 1000000 -num-senders 4

# ILP over HTTP (ingest only, no probe) for comparison
go run . -protocol ilp -addrs localhost:9000 -total-events 100000 -num-senders 2
```

Key flags mirror the sibling ports: `-addrs`, `-token`/`-username`/`-password`,
`-total-events`, `-num-senders`, `-csv`, `-timestamp-from-file`, `-batch-size`,
`-batches-per-transaction`, `-sender-id`, `-store-forward-dir`, `-retry-timeout`,
`-probe-interval-ms`, `-enterprise`, `-zone`, `-tls-verify`, `-delay-ms`. `go run . -h`
lists them with their defaults. Some defaults differ from Java: `-num-senders 4`,
`-delay-ms 0`, `-store-forward-dir /tmp/qdb-sf-go`, and no `-zone`. `-timestamp-from-file`
and `-enterprise` are presence flags.

The run prints **submitted** (client-side, published to the cursor engine) vs.
**acknowledged** (server-durable, confirmed via `FlushAndGetSequence` +
`AwaitAckedFsn`). That distinction is specific to QWP: ILP over HTTP has no per-frame
acknowledgement to wait for.
