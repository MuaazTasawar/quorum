# Configuration

Every setting of a node.

Nodes are configured purely through environment variables, so a `docker-compose` `environment:` block is a complete node definition. Any invalid value stops the node at startup; nothing silently falls back to a default.

| Variable | Default | Description |
|---|---|---|
| `QUORUM_NODE_ID` | **required** | Unique, stable `u32` id. Must not change across restarts |
| `QUORUM_LISTEN_ADDR` | `0.0.0.0:7000` | Raft RPC listener (peer to peer) |
| `QUORUM_METRICS_ADDR` | `0.0.0.0:8000` | HTTP API, metrics, WebSocket and dashboard |
| `QUORUM_PEERS` | *(empty = single node)* | `id=host:port,...` of the **other** members, Raft ports |
| `QUORUM_STORAGE_DIR` | `./data` | WAL, hard state and snapshots. Locked while the node runs: a second node on the same directory refuses to start |
| `QUORUM_JOIN` | `false` | `true` for a node being added to a running cluster |
| `QUORUM_ELECTION_TIMEOUT_MS` | `1000` | 50–60000. Followers wait this to 2× this; heartbeat is a quarter of it unless `QUORUM_HEARTBEAT_MS` is set |
| `QUORUM_HEARTBEAT_MS` | *(timeout / 4)* | How often a leader contacts its followers: 10 up to half the election timeout, so a follower hears from its leader at least twice before it gives up on it |
| `QUORUM_REQUEST_TIMEOUT_MS` | `3000` | Deadline for a client request (admin requests get 10×) |
| `QUORUM_LOCAL_READS` | `false` | `true` = fast but possibly stale reads, skipping ReadIndex |
| `QUORUM_FOLLOWER_READS` | `false` | `true` = this node answers linearizable reads while it is a follower. Not together with `QUORUM_LOCAL_READS`; only once every node runs a version that has it |
| `QUORUM_CHANNEL_CAPACITY` | `1024` | Size of every internal queue |
| `QUORUM_MAX_BATCH` | `128` | Most requests per WAL `fsync` |
| `QUORUM_MAX_APPEND_BYTES` | `1048576` | About how many bytes of entries one `AppendEntries` carries (max 32 MiB) |
| `QUORUM_MAX_VALUE_BYTES` | `1048576` | Largest value accepted (max 16 MiB) |
| `QUORUM_CATCH_UP_TIMEOUT_MS` | `20000` | How long a joining learner may make no progress before the attempt is given up |
| `QUORUM_SNAPSHOT_THRESHOLD` | `10000` | Snapshot after this many applied entries (`0` disables) |
| `QUORUM_SNAPSHOT_RETAIN` | `1000` | Log entries kept behind a snapshot |
| `QUORUM_DATA` | `memory` | `disk` keeps the keys and values in a file, for more data than fits in memory. May differ from node to node and change at a restart |
| `QUORUM_DISK_CACHE_BYTES` | `268435456` | With `QUORUM_DATA=disk`: the most memory used to hold parts of that file (at least 8 MiB) |
| `QUORUM_CHECK_DATA` | `false` | With `QUORUM_DATA=disk`: `true` = compare the whole file with its checksums at startup |
| `QUORUM_MAX_CLUSTER_VERSION` | *(newest)* | Keeps the whole cluster at this version, so that after an upgrade every node can still go back; see [docs/upgrading.md](upgrading.md) |
| `QUORUM_MAX_LAG_BYTES` | `67108864` | Most log a leader keeps for a member that has stopped answering, or that answers but is too slow (then at least the size of the snapshot), before trimming it anyway (`0` = no limit) |
| `QUORUM_SNAPSHOT_CHUNK_BYTES` | `65536` | Size of each InstallSnapshot chunk |
| `QUORUM_SESSION_TIMEOUT_SECS` | `0` (off) | Close client sessions unused for this long (60 s to 30 days); every node must run this version first |
| `QUORUM_TOKENS_FILE` | *(off)* | API token file; see [Security](security.md) |
| `QUORUM_AUTH_PROTECT_OBSERVABILITY` | `false` | Require a `read` token for `/health`, `/metrics`, `/ws` |
| `QUORUM_TLS_CERT_FILE` / `QUORUM_TLS_KEY_FILE` | *(off)* | PEM certificate chain and key; both or neither |
| `QUORUM_PEER_TLS_CA_FILE` / `QUORUM_PEER_TLS_CERT_FILE` / `QUORUM_PEER_TLS_KEY_FILE` | *(off)* | Mutual TLS on the Raft port: cluster CA, node certificate, key; all three or none |
| `QUORUM_TLS_RELOAD_SECS` | `10` | How often the TLS files are checked for changes (`0` = only at startup, max a day) |
| `RUST_LOG` | `info` | `tracing` filter; logs are JSON |

```text
QUORUM_PEERS="2=node2:7000,3=node3:7000,4=node4:7000,5=node5:7000"
              └┬┘ └───┬───┘
            peer id  host:raft-port
```

Until a node has taken its first snapshot, its `QUORUM_PEERS` must not change between restarts: it is the base that the log's membership entries build on. After that, membership comes from the snapshot.
