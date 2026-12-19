# ArmoniK Broker

In-memory task queue for ArmoniK, written in Rust: fairness between sessions (deficit round robin),
strict priorities (1 to 16) inside a session, leases renewed per message, and task/data affinity
(tasks are preferably given to the node that already holds their data).

- Protocol v1 (REST, JSON, HTTP/1.1 and HTTP/2): `docs/protocol.md`
- Conformance vectors shared with the C# client: `conformance/affinity.json`
- C# client, loaded as a queue adapter: `Adaptors/Broker/`

No persistence: a restart loses the queue content. Tasks stay in the database; resume them by pausing
then resuming the affected sessions. The release build aborts on a panic, so that a failed partition
restarts the whole process instead of answering `503` for good.

`armonik-broker health` probes the server for a container health check: it requests `/v1/health` on
`BROKER_HEALTH_LISTEN` if set, otherwise on `BROKER_LISTEN`. Behind TLS, set `BROKER_HEALTH_LISTEN`
(a cleartext listener serving only `/v1/health` and `/metrics`): the subcommand speaks cleartext only,
and refuses to probe a TLS listener. Kubernetes `httpGet` probes and Prometheus scrapes use the same
listener when mutual TLS is on.

## Build and test

```bash
cargo test                        # unit, property and protocol tests
UPDATE_VECTORS=1 cargo test conformance   # regenerate conformance vectors after an intended change
cargo run -- --help               # all settings, also available as BROKER_* environment variables
just buildBroker               # docker image (from the repository root)
just queue=broker build-deploy # full deployment
```

## Benchmarks

```bash
cargo bench                        # scheduler alone (benches/scheduler.rs) and HTTP chain (benches/http.rs)
benches/check-floors.sh            # CI floors (benches/floors.json) against the last run
benches/compare-hashers.sh 3       # hashers of the hot-path tables (src/hashing.rs), 3 rotating rounds
```

The HTTP bench reports, besides throughput, the CPU time of the server and client threads per cycle;
`h1-raw` drives the consumers with a minimal HTTP/1.1 client so that the server, not the client, sets
the pace. Numbers only hold on a quiet Linux machine: in a VM (WSL, CI runner) the host can slow a core several
times over without the guest seeing it. The server hashes with FxHash (unseeded, see src/hashing.rs for why that
is acceptable); the `hash-sip`, `hash-fold` or `hash-ahash` feature selects another hasher at build
time, for comparison only.

The C# adapter tests (`Adaptors/Broker/tests`) start the debug binary; they look for it in
`BROKER_BINARY`, `$HOME/.cache/armonik-broker-target/debug` or `Broker/target/debug`.
