# Features, limits and history

## Feature Matrix

| Area | Status | Notes |
|---|---|---|
| Leader election (randomized timeouts) | ✅ | Configurable, 1–2 s by default; §5.2 |
| Up-to-date-log vote restriction | ✅ | §5.4.1 |
| Pre-vote | ✅ | A partitioned node cannot inflate terms and disrupt the cluster when it returns |
| Check-quorum | ✅ | A leader cut off from a majority steps down on its own |
| Log replication / `AppendEntries` | ✅ | Doubles as heartbeat; responses echo the index they confirm; bounded messages, at most 4 unconfirmed per follower |
| Conflict-only truncation | ✅ | Delayed or duplicated `AppendEntries` can never delete matching entries |
| Current-term-only commit rule | ✅ | §5.4.2 |
| Leader no-op on election | ✅ | §8, found via an integration test (see [below](testing.md#bugs-this-project-found-and-fixed)) |
| Persisted `current_term` / `voted_for` | ✅ | `fsync`ed before any vote or acknowledgement |
| Write-ahead log, group commit | ✅ | One `fsync` per batch (`QUORUM_MAX_BATCH`), CRC-32 on every record, torn-tail recovery |
| Linearizable reads (ReadIndex) | ✅ | Default; `QUORUM_LOCAL_READS=true` opts into fast, possibly stale reads |
| Linearizable reads from followers | ✅ | `QUORUM_FOLLOWER_READS=true`; SDK option `read_from_any_node` |
| Request deadlines + `outcome_unknown` | ✅ | Pending writes fail fast when leadership is lost |
| Backpressure | ✅ | Bounded queues, `503` + `Retry-After` |
| Membership changes | ✅ | Single-server add/remove through the log, learner catch-up, self-removal |
| Snapshots + log compaction | ✅ | Every 10 000 applied entries by default |
| `InstallSnapshot` RPC | ✅ | Streamed in chunks (sliding window) from and to files, checksummed, resumed after a restart |
| Keys and values on the disk | ✅ | `QUORUM_DATA=disk`, for more data than fits in memory; per node, may be changed at a restart |
| Backup and restore | ✅ | `GET /admin/backup`, `node check-backup`, `node restore`; [guide](backup.md) |
| Upgrades without downtime | ✅ | Old and new builds side by side; new formats only once every node knows them; [guide](upgrading.md) |
| Binary-safe values | ✅ | Raw `application/octet-stream` or JSON with `value_b64` |
| API authentication | ✅ | Bearer tokens, read < write < admin, fails closed |
| TLS for the HTTP API | ✅ | rustls, TLS 1.2 / 1.3 |
| Prometheus metrics + dashboard | ✅ | `/metrics`, `/dashboard`, alert rules in [docs/observability.md](observability.md) |
| Rust client SDK | ✅ | Leader tracking, retries, tokens, TLS |
| Docker Compose 5-node cluster | ✅ | Named volumes, data survives a container restart; peer mTLS overlay |
| Certificate generator (`certgen`) | ✅ | Cluster CA + node certificates for HTTPS and peer mTLS in one command |
| Mutual TLS on the peer (Raft) port | ✅ | Both ends verified against the cluster CA, each certificate tied to one node id; off unless configured |
| Certificate reload | ✅ | Changed certificate, key and CA files used without a restart; unusable ones refused, the old ones stay |
| Exactly-once writes (client sessions) | ✅ | `POST /sessions` + numbered writes; replicated, snapshotted, survive leader changes; the SDK resends unknown writes safely; idle sessions closed by log time (opt-in) |
| Compare-and-set, multi-key transactions | ✅ | `POST /transactions`: checks (value, exists, absent) and up to 128 writes in one log entry; a retry in a session gets the first answer |
| List keys by prefix | ✅ | `GET /kv?prefix=`: in byte order, a page at a time, linearizable like any read, from followers too |
| Keys that expire | ✅ | `Quorum-Ttl-Ms` on a `PUT`, `ttl_ms` in a transaction; removed at the same log entry on every node |
| Seeded simulation + linearizability checker | ✅ | 5 nodes on virtual time, random partitions / crashes / restarts; every client history checked |
| Cross-platform chaos CLI | ✅ | Linux / macOS / Windows, local or Docker, any size; kill, pause, restart, partition; HTTPS `status` |
| Benchmarks (`bench`) | ✅ | Load generator: throughput, p50-p99.9, failover time; [results](benchmarks.md) |

## Known Limitations

- **Peer TLS is opt-in, and trust is the whole CA.** Without the `QUORUM_PEER_TLS_*` settings anyone who can reach `QUORUM_LISTEN_ADDR` can speak Raft to the node. With them, a certificate from the cluster CA is accepted as the node it names; whoever holds the CA key can make one for any node.
- **De-duplication needs a session.** Writes sent without `Quorum-Client-Id` / `Quorum-Seq` (plain HTTP, or the SDK before `open_session`) are not recognised when retried. Without `QUORUM_SESSION_TIMEOUT_SECS` an idle session stays until 50,000 newer ones push it out; with it, a client idle for longer than the limit finds its session closed and must open a new one.
- **No way back after an upgrade is complete**, except from a backup. `QUORUM_MAX_CLUSTER_VERSION` puts that moment off; see [docs/upgrading.md](upgrading.md). Builds before Phase 60 do not take part in this: go to that one first.
- **Transactions compare values, not versions**, and several keys are read at one instant only if they fit in one page of a listing.
- **Expiry follows the leader's clock.** A leader whose clock is ahead removes keys that much too early.
- **Data in memory must fit there twice** (`QUORUM_DATA=memory`): a node installing a snapshot holds the old and the new state for a moment. With `QUORUM_DATA=disk` the disk must have room for that instead, and for one more copy on a leader that sends a snapshot or takes a backup.
- **The data file never shrinks.** Room that deleted keys leave is used again, but not given back to the system.
- **Adding a node takes as long as copying the data.** The request stays open until then; ending it ends the attempt, and the next one starts from the beginning if the snapshot has been replaced by a newer one meanwhile.
- **A member on a slow link needs matching timing.** Heartbeats queue behind the log entries sent to it: if one message of `QUORUM_MAX_APPEND_BYTES` takes longer than the election timeout to arrive, the member starts elections. Lower the message size or raise `QUORUM_ELECTION_TIMEOUT_MS`.
- **Election timing must stay above the slowest `fsync`** on the machine; see [Troubleshooting](operations.md#when-something-is-wrong).
- **Local partitions are partial.** On one host, iptables cannot tell which process opened a connection and Windows Firewall ignores loopback; the Docker backend is the real partition. macOS local partitions and Windows pause are not supported.

## Roadmap

- [x] Persist `current_term` and `voted_for`
- [x] Self-describing `AppendEntriesResponse`, conflict-only truncation, WAL mirroring
- [x] Request deadlines, `outcome_unknown`, fail pending writes on step-down
- [x] Pre-vote and check-quorum
- [x] Linearizable reads (ReadIndex)
- [x] Backpressure, group commit, torn-WAL recovery
- [x] Membership changes with learners
- [x] Snapshots, log compaction, InstallSnapshot
- [x] Binary-safe API, key validation, hardened SDK
- [x] Prometheus metrics, dashboard, alert rules
- [x] API tokens with roles, TLS for the HTTP API
- [x] Split the cluster event loop into focused submodules
- [x] Mutual TLS on the peer port
- [x] A `certgen` tool for a cluster CA and node certificates
- [x] Client sessions: exactly-once writes and safe SDK retries
- [x] Seeded simulation and a linearizability checker
- [x] Cross-platform chaos CLI (Linux, macOS, Docker, any cluster size)
- [x] Published benchmarks: throughput, p99 latency, failover time ([docs/benchmarks.md](benchmarks.md))
- [x] Reliable timing-sensitive tests
- [x] Docker end to end: chaos and benchmarks against the Compose cluster, with and without peer mutual TLS
- [x] Readable certificate errors in the logs
- [x] A lock on the storage directory and a separate heartbeat setting
- [x] Per-record checksums in the WAL
- [x] Peer certificates tied to node ids
- [x] Snapshots built and sent off the event loop, as a stream
- [x] `AppendEntries` messages limited in size
- [x] Certificate reload without a restart
- [x] Time-based expiry of client sessions
- [x] A limit on the log kept for a dead member
- [x] Certificate expiry in the metrics, with alert rules
- [x] A clean stop on SIGTERM, and a rolling upgrade tried on Docker
- [x] A stopping leader hands leadership over
- [x] Snapshots sent and received through files, a transfer resumed after a restart
- [x] Linearizable reads answered by followers
- [x] Reads share heartbeat rounds
- [x] The log trimmed without stopping the node
- [x] Tried on five machines in three data centres: power loss, a lost data centre, network cuts, rolling restarts
- [x] Releases with ready-built programs for Linux, macOS and Windows, an operations guide
- [x] 48 hours on those machines with a fault every few minutes, every key checked each hour
- [x] Backup of a running cluster and restore into a new one
- [x] Upgrades node by node, with old and new builds agreeing on what they may write
- [x] Compare-and-set and transactions over several keys
- [x] Keys listed by prefix, and keys that expire
- [x] Keys and values on the disk, for more data than fits in memory
- [x] Every file tested against damage, a full disk tried in CI, dependencies checked for known vulnerabilities
- [x] A slow member no longer holds back the leader's log, nor slows down writes
