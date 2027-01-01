# Testing

## Testing Strategy

```mermaid
flowchart TB
    subgraph L1["Layer 1: the algorithm in isolation (raft-core)"]
        T1["pure functions over plain structs<br/>no network, no disk, no timers"]
    end
    subgraph L2["Layer 2: infrastructure (storage, transport, client)"]
        T2["WAL recovery and torn tails, snapshot format,<br/>framing over a real socket, SDK against scripted servers"]
    end
    subgraph L3["Layer 3: node unit tests (cluster/, config, auth, metrics, tls)"]
        T3["role transitions, batching, ReadIndex,<br/>membership, snapshots, token table, Prometheus output"]
    end
    subgraph L4["Layer 4: multi-node integration (node/tests)"]
        T4["real Cluster tasks with real WAL directories,<br/>crash / restart / partition harness,<br/>real HTTP, real TLS, the real binary"]
    end
    L1 --> L2 --> L3 --> L4
```

Beyond the tests themselves, every phase was checked with:

- **Mutation checks**: each new mechanism is deliberately broken and a test must fail (well over 150 mutations across the phases, all caught).
- **Slow-disk runs**: an `LD_PRELOAD` shim delays every `fsync` by 80–250 ms to expose timing assumptions.
- **Real multi-process runs** over TCP: `kill -9` the leader, restart nodes, join and remove members, compare data afterwards.
- **Repeat runs** of new suites to catch flakiness, and a stress run of every node test binary at once (far more load than `cargo test`'s one binary at a time).

### Integration suites (`crates/node/tests`)

| Suite | What it proves |
|---|---|
| `cluster_integration_test` | One leader per term; zero data loss after a hard leader crash |
| `election_stability_test` | Pre-vote and check-quorum: isolated nodes cannot disrupt, cut-off leaders step down |
| `request_lifecycle_test` | Deadlines, `503`/`504`, `outcome_unknown`, pending writes failed on leadership loss |
| `read_index_test` | Reads are linearizable; a deposed leader or a cut-off follower cannot serve stale data |
| `simulation_test` | Seeded runs on virtual time with random faults; every history passes the linearizability checker (`common/linearizability.rs`) |
| `backpressure_test` | Bounded queues, `Retry-After`, group commit, torn-WAL recovery |
| `membership_test` | Add / remove / self-removal, learner catch-up, non-member votes refused |
| `snapshot_test` | Compaction, restart from a snapshot, chunked transfer to lagging and new nodes, a dead or slow node not holding back the log |
| `backup_test` | A backup under load holds every acknowledged write; the real program restores it into a new cluster that works; an old node beside restored ones cannot win; roles, one at a time, abandoned downloads, refusals |
| `api_test` / `sdk_test` | Status codes, transactions, a counter raised by compare-and-set through a leader change, binary values, key rules, SDK retries and leader tracking against a real cluster |
| `session_test` | A retried write is applied once: after a later write, on a new leader, after a snapshot and a full restart, over HTTP and through the SDK; a refused transaction stays refused; idle sessions close alike on every node through snapshots and restarts |
| `auth_test` / `tls_test` | Role matrix, refused requests change nothing, HTTPS by IP and by name, untrusted CAs refused |
| `observability_test` | Strict Prometheus parser, metrics agree with `/health`, keys never create series |
| `handover_test` | A stopping leader hands over faster than an election timeout, in one election; writes racing it are applied or redirected, never unknown; a cut-off leader still stops in time |
| `shutdown_test` | The real binary on SIGTERM and SIGINT (Unix only): ends at once with code 0 whatever connections are open, data kept; three real nodes change leader within a second when the leader is stopped |
| `startup_config_test` | The real binary: bad settings refuse to start, secrets never logged |

Plus `crates/client/tests/behaviour_test.rs` (the SDK against scripted fake servers) and `crates/node/tests/dashboard_logic.js` (the dashboard's logic in a Node VM, run by CI).

### Seeded simulation and the linearizability checker

[`simulation_test.rs`](../crates/node/tests/simulation_test.rs) runs a five-node cluster on **virtual time** (tokio's
paused clock jumps straight to the next timer whenever every task is waiting), so ten seconds of cluster life take
seconds of real time. Four clients read, write, compare-and-set and delete three keys, one of them inside a client session that resends
writes with an unknown outcome. Now and then one lists all three at once, which is checked as a read of each. A fault injector heals, isolates, partitions, crashes and restarts nodes every
200-900 ms (at most two of five down).

Every operation is recorded with its invocation and its answer. Afterwards
[`common/linearizability.rs`](../crates/node/tests/common/linearizability.rs) checks the history key by key (Wing & Gong
search with Lowe's memoisation): it must be explainable by one copy of the map executing every operation at a single
instant inside its own window. A write that never got a definite answer may land anywhere after it was sent, or never.

A second workload moves money between four accounts under the same faults, each transfer one transaction that also writes a
receipt. At the end the balances must be exactly what the receipts add up to, every confirmed transfer must have its
receipt, and no refused one may. All the while a client lists the accounts, and every page must add up to the same total.

A third writes keys that expire after one to three seconds and looks at them on every node. No confirmed key may be gone
before its time, none may come back, and in the end no node may hold any.

The fault schedule, the workload and every election timeout come from one seed (raft-core reads time and randomness
through [`clock.rs`](../crates/raft-core/src/clock.rs), which the test points at the virtual clock and a seeded
generator). A failing run prints its seed:

```bash
QUORUM_SIM_SEEDS=17 cargo test -p node --test simulation_test        # replay one seed
QUORUM_SIM_SEEDS=1..200 cargo test -p node --test simulation_test    # try many
```

The task scheduler and hash-map ordering are not seeded, so a replay repeats the faults and the workload but is not
guaranteed to interleave every message identically. The checker is itself tested on hand-made histories and on a real
stale read (a cut-off leader in local read mode).

```bash
cargo test --workspace --no-fail-fast                     # everything
cargo test -p raft-core                                   # algorithm only
cargo test -p node --test cluster_integration_test        # the crash-survival tests
node crates/node/tests/dashboard_logic.js                 # dashboard checks
```

CI ([`.github/workflows/ci.yml`](../.github/workflows/ci.yml)) builds with `--locked`, runs every test binary, the dashboard checks, `cargo fmt --check` and `cargo clippy -D warnings`, fills one node's disk while the cluster is written to ([`scripts/full_disk.py`](../scripts/full_disk.py)), rehearses a restore ([`scripts/backup_drill.py`](../scripts/backup_drill.py)), runs the cluster tests again with every node's data on the disk (`QUORUM_TEST_DATA=disk`), and builds the Docker image. [`dependencies.yml`](../.github/workflows/dependencies.yml) checks the dependencies for known vulnerabilities, every week and whenever they change.

## Chaos Testing CLI

[`crates/chaos`](../crates/chaos) injects failures into a running cluster without the nodes knowing chaos testing exists.
It works on Linux, macOS and Windows, against local processes or Docker containers, at any cluster size.

```bash
cargo run -p chaos -- --cluster compose status               # every node side by side, and what it adds up to
cargo run -p chaos -- --cluster compose partition --node 2   # cut node 2 off (docker network disconnect)
cargo run -p chaos -- --cluster compose heal --all           # undo every partition
cargo run -p chaos -- --cluster compose pause --node 1       # freeze the leader: a hung process, not a dead one
cargo run -p chaos -- --cluster compose kill --node 3        # then: restart --node 3
cargo run -p chaos -- --cluster local:5 kill --node 4        # local process, found by its Raft port
cargo run -p chaos -- --cluster local kill --node 2 --dry-run   # show the commands, run nothing
```

Every Docker command above has been run against the real Compose cluster: kill and restart (the node rejoins from its
volume and catches up), pause and resume, partition of the leader (the majority elects another and keeps writing; after
`heal` the old leader rejoins as a follower at the same commit index). `status` ends with what the table adds up to,
for example:

```text
degraded: node(s) [3] did not answer; the cluster can lose 1 more before writes stop
ok: node 1 leads term 4
```

A node that answers but does not follow the leader (cut off from it, or holding a peer certificate from another CA)
is no help to a majority either, and is reported the same way:

```text
degraded: node(s) [5] answer but do not follow leader 2 (277 entries behind): cut off from it, or unable to talk to it (a peer certificate from another CA?); the cluster can lose 1 more before writes stop
```

**Which cluster** (`--cluster` or `QUORUM_CHAOS_CLUSTER`): `local:N` is the
[local layout](local-clusters.md#run-a-3-node-cluster-locally) with N nodes (API `800i`, Raft `700i`; default `local:3`),
`compose:N` is the Docker Compose cluster (containers `quorum-nodeI` on `quorum-net`; default 5), and anything else is
a JSON file:

```json
{ "backend": "docker", "docker_network": "lab",
  "nodes": [ { "id": 1, "api": "10.0.0.1:8000", "raft_port": 7000, "container": "db1", "alias": "db1" } ] }
```

| Command | Docker backend (any OS) | Local, Linux / macOS | Local, Windows |
|---|---|---|---|
| `kill` | `docker kill` | `kill -KILL` (pid from `lsof`) | `taskkill /F` (pid from `netstat`) |
| `pause` / `resume` | `docker pause` / `unpause` | `kill -STOP` / `-CONT` | not supported |
| `restart` | `docker start` | start the node again yourself | start the node again yourself |
| `partition` / `heal` | `docker network disconnect` / `connect --alias` | Linux: `iptables` rules (root); macOS: not supported | `netsh` rule (Administrator) |

`status` reads `/health` from every node, over HTTPS with `--https` / `--ca certs/ca.pem` and with an API token from
`--token` or `QUORUM_TOKEN`. It flags two leaders in one term as a safety violation, explains a cut-off leader that
has not stepped down yet, and says when no majority answers.

What the partitions really cut:

- **Docker** takes the container off the network in both directions, a real partition (its published API port goes
  dark until `heal`). Healing gives back the service-name alias the other nodes dial.
- **Linux iptables** blocks connections to the node's Raft port and packets it sends from that port; connections the
  node opens to the other nodes' ports still work, so on one host it is a one-sided partition.
- **Windows netsh** blocks inbound connections to the Raft port, and Windows Firewall does **not** filter loopback, so
  it only affects nodes that reach each other over a real network address. Use Docker on one machine.

Every command is built by a pure function and tested for every platform and backend, whatever machine runs the tests.

## Bugs This Project Found (and Fixed)

**1. Stranded commits after a leader crash.** The first leader-crash integration test failed: an entry replicated to a majority just before the leader died was durable but stuck, because the current-term-only commit rule (correctly) stopped the new leader from committing it. The fix, from §8 of the paper: every new leader appends a `NoOp` in its own term.

**2. Leader livelock on a slow disk.** Running three real nodes on a laptop whose repository drive was a spinning disk (25 ms for one 4 KB flush, up to 900 ms with three nodes flushing at once) produced endless elections: a leader busy in `fsync` sends no heartbeats, so with a hard-coded 150–300 ms election timeout it was replaced again and again. Reproduced with a 250 ms `fsync` shim: 0 of 40 writes applied and 145 elections. With the timeout made configurable and defaulting to 1 s: 40 of 40 applied, one election.

**3. Machines that vanish instead of refusing.** On one computer a killed node's connections are closed at once. The first run on [five real machines](benchmarks.md#results-five-machines-in-three-data-centres) showed what happens when they are not: after the leader's machine lost its power the cluster had a new leader in 2 s, but users of the client library waited 7 to 10 s, and a node cut off for a minute needed 38 to 40 s more to hear from the others. Now 2.0 to 2.2 s and about 1 s.

**4. Clients that vanish.** In [48 hours under faults](benchmarks.md#results-48-hours-under-faults) nothing was lost, but the two nodes that were never restarted slowly collected open files: when the network failed while a client closed its connection, the node never heard of it and kept the connection for ever. Nodes now check on a quiet client after a minute and let go of one that is gone 90 seconds later. The same run's rehearsal showed that the first request on every new HTTPS connection waited about 40 ms for no reason; now 1 to 2 ms.

**5. Smaller ones caught by verification**: the dashboard reported a lone stale leader as healthy; heartbeats were being timed as WAL appends, hiding slow `fsync`s in the latency quantiles; leader contact had to be stamped *after* durable writes or a slow disk defeated pre-vote; and on Windows, handing a non-certificate to the platform TLS library crashed the process, so the SDK now validates PEM in pure Rust first.
