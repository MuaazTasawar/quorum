# Quorum: project context (for resuming work)

## What it is
A distributed key-value store on a from-scratch Raft implementation in Rust (no consensus library).
Repo: github.com/MuaazTasawar/quorum. Windows + PowerShell workflow. Rust workspace, edition 2021.

## Crates
- raft-core: pure algorithm (no I/O): roles, election, pre-vote, replication, commit rule, Membership.
- storage: WAL (group commit, torn-tail recovery), hard state (term/vote), Persistence facade, KvStore, Command (Put/Delete/NoOp/AddNode/RemoveNode), snapshot.rs (library only).
- transport: length-prefixed frames over TCP (crates/encoding; bincode until Phase 60).
- node: server. cluster/ is the single-owner event loop (mod.rs: struct + loop; rpc, election, replication, requests, snapshot, jobs,
  membership, status, types; unit tests in cluster/tests/ by topic); network.rs; metrics_api.rs (HTTP + WS); config.rs; errors.rs.
- client: Rust SDK (leader tracking). chaos: Windows/3-node failure-injection CLI.

## Phases done (numbered from 12; commit)
12 housekeeping + CI (fdb1af8) | 13 replication correctness (32d11f3) | 14 durable term/vote, Persistence, test harness (c6b7329)
15 request lifecycle: 503/504 + outcome_unknown (ed57b76) | 16 pre-vote + check-quorum (2615889) + fix 5232505
17 linearizable reads / ReadIndex (138eae5) | 18 backpressure + group commit + torn-WAL recovery (7a0af30)
State at 7a0af30: 189 tests, 0 warnings (259 after Phase 19). HTTP: PUT/GET/DELETE /kv/{key}, GET /health, GET /ws.
Settings: QUORUM_NODE_ID, LISTEN_ADDR, METRICS_ADDR, PEERS, STORAGE_DIR, REQUEST_TIMEOUT_MS, LOCAL_READS, CHANNEL_CAPACITY, MAX_BATCH, JOIN, CATCH_UP_TIMEOUT_MS, SNAPSHOT_THRESHOLD, SNAPSHOT_RETAIN, ELECTION_TIMEOUT_MS (default 1000; see Phase 24.1), TOKENS_FILE, AUTH_PROTECT_OBSERVABILITY (Phase 25a), TLS_CERT_FILE, TLS_KEY_FILE (Phase 25b).

## Phase 19 (done): membership changes
Single-server changes through the log. Effective on APPEND, undone if truncated. One change in flight at a time. A new
leader must commit its no-op first (else 503 NotReady). A new node joins as a non-voting learner (receives the log, counts
for nothing), is promoted once match_index >= commit_index, then AddNode{id,addr} is appended. RemoveNode takes effect on
append; a leader removing itself keeps leading until it commits, then steps down. Removed/not-yet-admitted nodes never campaign
and their RequestVote/PreVote is refused without side effects. Membership is rebuilt from the log (ConfigHistory in
raft-core) on top of the bootstrap config (QUORUM_PEERS + self; for QUORUM_JOIN nodes, peers only).
Config: QUORUM_JOIN, QUORUM_CATCH_UP_TIMEOUT_MS (default 20000). Cluster::new takes a PeerConnector (dials members learned from the log).
Endpoints: POST /admin/members {id,addr}; DELETE /admin/members/{id}; /health and /ws show members + learners.
Admin responses: 200 applied / 200 is_leader:false+leader_hint / 409 refused (nothing logged) / 400 bad addr / 503 NotReady or
LeadershipLost (outcome unknown) / 504 timeout (outcome unknown). Admin timeout = 10x request timeout.
Verification: raft-core 68, storage 32, node unit 112 + membership integration 11 (259 total), 0 warnings; 15 mutation checks
all caught; 5 repeat runs of the membership suite; real 4-process TCP run (join, SIGKILL leader, remove); 80-200 ms fsync shim run.

## Phase 20 (done): compaction primitives
Library + startup loading only. The node does NOT yet take snapshots or compact its log (Phase 21), so nothing changes at runtime.
- raft-core Log has a snapshot base (base_index/base_term): get/term_at/matches/append/truncate work after compaction;
  compact_through(i), install_snapshot_point(i, term) (keeps the suffix if the log holds that entry, else replaces the log),
  can_send_after(i). ConfigHistory gains membership_at(i) and compact_through(i); Membership is serde-serialisable.
- handle_append_entries skips entries at/below the follower's snapshot point (they are committed) instead of rejecting.
- storage: snapshot file is versioned and checksummed: "QSNP" magic, format version (1), payload length, CRC-32, then bincode
  {metadata{last_included_index, last_included_term, membership}, state}. Unknown version, bad magic, truncation and checksum
  mismatch are errors, never "no snapshot". Wal::compact_through(i). Persistence::save_snapshot_and_compact saves the snapshot
  durably FIRST, then trims the WAL; Persistence::open finishes an interrupted compaction, rejects gaps (LogGap) and stale
  snapshots (StaleSnapshot), and raises the term to the snapshot's. Recovered carries `snapshot: Option<RecoveredSnapshot>`.
- node: Cluster::new starts from a snapshot (state, log base, commit/applied = base, membership = the snapshot's, replacing the
  environment's). A leader does not build AppendEntries for a follower whose next_index is below its log start (needs
  InstallSnapshot, Phase 22) - it sends that peer nothing.
- This removes the Phase 19 limitation that QUORUM_PEERS must never change: once a node has a snapshot, membership comes from it.
Verification: raft-core 88, storage 58, node unit 120, integration incl. snapshot_test 2 (315 total), 0 warnings; 15 mutation checks
all caught; full suite twice and snapshot_test five times stable.

## Phase 21 (done): snapshot lifecycle
Nodes now take snapshots and trim their logs, OFF BY DEFAULT (QUORUM_SNAPSHOT_THRESHOLD=0) until InstallSnapshot (Phase 22) exists.
- QUORUM_SNAPSHOT_THRESHOLD=N: after N applied entries since the last snapshot, snapshot the state machine at last_applied
  (membership_at(index), term_at(index)). QUORUM_SNAPSHOT_RETAIN=M (default 1000): keep M log entries behind the snapshot.
- Taking a snapshot and trimming the log are separate steps (Persistence::save_snapshot_only / compact_log_through; trimming past
  the snapshot is refused). A LEADER never trims past its slowest peer's match_index, learners included; followers only keep the
  retain margin. After a restart the snapshot makes the margin redundant (log continues at snapshot+1).
- A failed snapshot write is logged and retried after another threshold's worth of entries; it is never fatal (unlike log writes).
- Adding a node when the leader's log is compacted (base_index > 0) is refused up front: 409 LogCompacted (needs Phase 22).
- /health and /ws gain snapshot_index, log_base, snapshots_taken.
Verification: raft-core 88, storage 60, node unit 133 + integration incl. snapshot_test 5 (333 total), 0 warnings; 9 mutation checks all
caught; full suite twice and snapshot_test five times stable; real 3-process run (100 writes, files shrink to a snapshot + 1 WAL entry,
kill -9 all, restart, 0 keys lost); 8 slow-fsync (80-200 ms) runs: 0 acknowledged writes lost, availability the same with
snapshots on or off (leadership flaps either way at that disk speed: pre-existing).

## Phase 22 (done): InstallSnapshot, snapshots on by default
A leader whose peer needs entries it has compacted away sends it the snapshot instead (Raft paper section 7).
- Wire: RpcMessage::InstallSnapshot / InstallSnapshotResponse appended at the END of the enum (variant positions are pinned by a
  codec test). Every node in a cluster must be rebuilt together. The payload is the snapshot FILE bytes (already versioned and
  checksummed), in chunks of QUORUM_SNAPSHOT_CHUNK_BYTES (default 65536).
- raft-core snapshot_transfer.rs (pure): SnapshotSender (position, next_chunk, acknowledge: only a CHANGE of position triggers a send,
  so duplicate answers do not multiply traffic), SnapshotAssembler (in-order reassembly, 256 GiB cap), accept_leader_term,
  apply_snapshot_installed.
- Leader: stop-and-wait, next chunk on each answer, current chunk retransmitted on every heartbeat tick; the snapshot bytes are read once
  and held for the whole transfer (shared by followers); answers count as contact (check-quorum, ReadIndex seq); only voters and
  learners are sent snapshots; transfers are dropped on losing leadership. The lagging peer pins the leader's log (floor) so
  the base never moves past it during a transfer.
- Follower: each chunk is leader contact (term adopted and made durable, known_leader, election timer reset). Offset 0 starts afresh;
  a chunk of an unknown transfer is answered next_offset 0; misaligned chunks are answered with the expected offset; a snapshot
  it already covers (commit_index >= index) is acknowledged on the FIRST chunk. When complete: checksum + the announced index/term must
  match, then disk first (Persistence::install_snapshot_bytes: snapshot file, then WAL trimmed; log suffix kept only if the log held the
  snapshot's last entry with the same term, else the whole log dropped), then memory (state, log base, commit/applied, membership =
  snapshot's + kept config entries).
- QUORUM_SNAPSHOT_THRESHOLD now defaults to 10000 (0 disables). AdminRejection::LogCompacted is gone: adding a node to a compacted
  cluster works (learner -> snapshot -> entries -> promoted).
- /health and /ws gain snapshots_installed.
Verification: raft-core 103, storage 68, transport 6, node unit 151 + integration incl. snapshot_test 6 (377 total), 0 warnings; 18
mutation checks all caught (two needed stronger tests); full suite twice, snapshot_test six times stable; real 4-process TCP run
(join after the leader trimmed to 100, 200-byte chunks, kill -9 leader, 0 keys lost), also under an 80-200 ms fsync shim.

## Phase 23 (done): API + SDK hardening
HTTP API (node/src/metrics_api.rs):
- Keys: shared rules in storage::validate_key (non-empty, <= 512 bytes, no control characters, not "." or ".."; those two cannot
  be addressed over HTTP because URL parsers normalise them). Enforced on every request AND by the SDK. A bad key is 400.
  Previously NOTHING validated keys (InvalidKey existed but was never produced).
- Values are binary-safe. PUT /kv/{key}: Content-Type application/octet-stream = raw bytes; application/json = {"value":"text"} OR
  {"value_b64":"..."} (exactly one; strict RFC 4648 base64, own codec in node/src/base64.rs, no new dependency). Other types: 415.
  GET /kv/{key}: JSON now {is_leader, found, value, value_b64, leader_hint}: value_b64 is always the exact bytes, value is text only
  when valid UTF-8 (null for binary). Accept: application/octet-stream returns the raw bytes (404 {"error":"key not found"} if
  absent, 421 + {is_leader:false, leader_hint} on a follower). Old JSON clients are unchanged.
- QUORUM_MAX_VALUE_BYTES (default 1 MiB, max 16 MiB): larger values are 413, nothing logged. Body limit = base64 size + 4 KiB.
- Status map: 400 bad request/key, 409 membership conflict (nothing applied), 413 too large, 415 bad content type, 421 raw read on
  a follower, 503 busy (outcome_unknown false) or leadership lost (true), 504 timeout (write: true, read: false).
SDK (client crate): QuorumClient::{get,get_bytes,put,put_bytes,delete,add_member,remove_member,members}, ClientConfig
{request_timeout, max_attempts, initial_backoff, max_backoff, retry_unknown_writes}.
- Keys are percent-encoded (before: "a?b" silently addressed key "a", "a/b" a different route). Values are bytes; get() on non-UTF-8 is
  ClientError::NotUtf8, never lossy.
- Every answer is classified (pure fn `classify`): Done / NotLeader(hint) / Busy (retry with exponential backoff + jitter, honours
  Retry-After capped at max_backoff) / Unknown / Fatal / Skip (try next node). Errors: InvalidKey, Rejected{status,message},
  OutcomeUnknown, Unavailable, NoLeaderReachable{detail}, NotUtf8.
- A write or membership change whose outcome is unknown (503/504 with outcome_unknown, or a client-side timeout AFTER connecting) is
  NOT resent by default and NOT tried on another node: the cluster has no request de-duplication, so a replay can overwrite a newer
  write. retry_unknown_writes=true opts in. A connection that failed before sending is safe to move past, even for writes.
  members() reads /health to resolve an unknown membership change.
- client/examples/smoke.rs is a runnable tour (QUORUM_NODES=1=host:port,...).
Verification: storage 73, node unit 163, transport 6, raft-core 103, client unit 22 + scripted-server behaviour tests 23, node integration
incl. api_test 12 and sdk_test 5 (451 total), 0 warnings; 19 mutation checks all caught (one needed a new test: leader memory);
full suite twice, new suites five times stable; real 3-process run (SDK example, 5000 random bytes via curl cmp-identical, odd keys
distinct, 400/413/415/421/404 as designed, old JSON client unchanged, SDK works after kill -9 of the leader).
Cargo.lock changed (client -> storage, node dev-dep -> client): commit it, CI uses --locked.

## Phase 24 (done): observability
Full catalog, scrape config, alert rules and dashboard notes: docs/observability.md.
- GET /metrics: Prometheus text 0.0.4 (node/metrics.rs renders; ClusterSnapshot carries the data). Gauges for role (one-hot),
  is_leader, term, commit/applied/last-log/log-base/snapshot indexes, apply lag, members, learners; counters for wal syncs, dropped
  peer messages, snapshots taken/installed, elections started/won, leadership lost; histograms (14 latency buckets) for WAL append,
  snapshot write and HTTP latency; http_requests_total{route,method,code}; leader-only per-peer gauges.
- The HTTP middleware labels by the route TEMPLATE (MatchedPath), "unmatched" otherwise, unknown methods become OTHER: clients
  cannot create series. CORS (`*`) only on GET /health and GET /metrics.
- GET /dashboard: one self-contained page (CSP: nothing external, no framing, no forms), polls each node's /health from the
  browser; `?nodes=host:port,...` (regex-validated). Pure logic is exposed as window.QuorumDashboard.
- Bugs found by verification and fixed in this phase: (1) the dashboard reported a lone stale leader (older term than the rest of
  the cluster) as a healthy leader of the newest term; it is now shown as stale and the cluster as having no current leader.
  (2) the follower AppendEntries path timed heartbeats (no entries, no write) as WAL appends: followers showed 589 observations
  against 201 fsyncs and the near-zero samples would have hidden slow fsyncs in the quantiles; only batches with entries are timed.
- Tests: node/tests/observability_test.rs (9 tests: strict exposition parser, values vs /health, one leader, peers, election
  counters over a leader change, snapshot metrics, keys never create series, CORS/CSP, heartbeats not timed);
  node/tests/dashboard_logic.js (30 checks on the real dashboard.html in a Node vm; run by CI); 13 new node unit tests.
- Verified: 32 mutation checks (21 Rust, 11 JS) all killed; 25 idle + 15 CPU-contended repeat runs of the new tests, 0 failures;
  real 3-process cluster over TCP (load, leader kill + restart): scrapes accepted by the prometheus_client text parser, counters
  right across the failover; every metric named in the alert rules exists in a real scrape.
- NOT verified: the dashboard was never rendered in a real browser (its DOM/polling code is only syntax-checked and its pure
  functions tested); the alert rules were checked for YAML validity and metric names but never loaded into Prometheus/promtool;
  no slow-fsync shim run (the change does not alter what is written or when).

## Phase 24.1 (done): configurable election timeout, 1 s default
- Found by running three real nodes on the user's laptop: the repo's drive (E:) is a spinning HDD (25 ms for ONE 4 KB flush,
  100-900 ms with three nodes flushing at once; the SSD does it in ~2 ms). The election timeout was hard-coded to 150-300 ms, so a
  leader busy in fsync (it sends no heartbeats while it flushes) was replaced again and again: elections won 6/6/4 per node in 10 s
  with no client traffic, and writes failed.
- Reproduced with the LD_PRELOAD fsync shim on real processes, same binary, 250 ms per fsync: old timing 0/40 writes applied, 145
  elections (term 268); new default 40/40, 1 election (term 1); fast disk 200/200, 1 election.
- QUORUM_ELECTION_TIMEOUT_MS (50..=60000, default 1000): a follower waits that long to twice that for its leader; the leader's
  heartbeat is a quarter of it (ElectionTimeoutConfig::from_min / heartbeat_interval in raft-core). Check-quorum uses twice the value.
  The raft-core default stays 150-300 ms. (Until Phase 34 the test harness used it too; see Phase 34.)
- Cost: failover takes ~1.6-1.9 s at the default (measured), ~0.4 s with QUORUM_ELECTION_TIMEOUT_MS=300. A fsync LONGER than the
  minimum timeout would still cause elections: keep the setting well above the slowest flush on the machine (see slow_wal_append in
  docs/observability.md: p99 append latency is the number to compare against).
- Tests: node/tests/startup_config_test.rs (real binary: variable reaches the node, default, bad values refuse to start),
  config + cluster + raft-core unit tests; 10 mutation checks, all killed.
- Not done: no jitter beyond the 1:2 spread, no separate heartbeat setting (always min/4), no election-timing gauge in /metrics.

## Phase 25 (in progress): security, in four slices
25a API token authentication - DONE. 25b TLS for the HTTP API - DONE. 25c mutual TLS on the peer port | 25d certgen (CA + node certs).
Details, limits and token generation: docs/security.md.
- node/src/auth.rs: roles read < write < admin; `Auth::check(route, method, token)` is pure and table-tested; tokens in a file
  (`<role> <token>` lines, BOM and CRLF tolerated, 16..256 printable ASCII, unique); compared in constant time against every token;
  routes: /kv GET=read, PUT/DELETE=write, /admin/*=admin, anything unclassified=admin (fail closed), /health /metrics /ws open unless
  QUORUM_AUTH_PROTECT_OBSERVABILITY, /dashboard always open. Missing file / no tokens / bad token / empty variable / protection without
  tokens all STOP the node (never silently off). Tokens never logged, never in Debug, never in an error message.
- Middleware `authenticate` sits innermost in metrics_api::router (inside the metrics layer, so 401/403 are counted; before body
  limits and handlers, so a refused request's body is never read). AppError::Unauthorized (401 + WWW-Authenticate) / Forbidden (403).
- SDK: `QuorumClient::with_token(..)?` (token validated, redacted Debug), sent on every request incl. members(); 401/403 are Fatal
  `Rejected`, never retried. ClientConfig is unchanged on purpose (struct literals in tests).
- Tests (42 new; workspace total 525 = 483 + 42): 19 unit (auth.rs), 3 config, 2 errors, 2 SDK unit; node/tests/auth_test.rs (11 integration: open when off, 401 everywhere,
  identical answers for missing/wrong tokens, role matrix, refused writes change nothing, refused before the body is read, protected
  observability, refusals counted, SDK uses the token and never retries, SDK members() with protected /health); startup_config_test.rs
  (+5: refuses bad token files, never logs tokens, the RUNNING node enforces its file). 26 mutation checks all killed by a real test
  failure. Real 3-process run with curl: every status as designed, 0 tokens in logs or /metrics.
- NOT done / known: tokens cross the network in clear until 25b; the peer port is unauthenticated until 25c; no rotation without a
  rolling restart, no rate limit, no per-key ACL, no audit log. The dashboard cannot read a protected /health.

### Phase 25b (done): TLS for the HTTP API
- node/src/tls.rs: `load_server_config(cert, key)` (PEM via rustls-pki-types, key/cert consistency checked, ALPN http/1.1, TLS 1.2+1.3,
  `ring` provider on purpose: aws-lc-rs needs CMake/NASM on Windows) and `TlsListener`, an `axum::serve::Listener` that does handshakes in
  spawned tasks (no head-of-line blocking), caps pending handshakes at 256 (dropped, not queued) and times each out (10 s default). main.rs
  wraps the listener only when QUORUM_TLS_CERT_FILE and QUORUM_TLS_KEY_FILE are both set; every misconfiguration stops the node (never
  falls back to plain HTTP); warns when tokens are on without TLS. config::parse_tls_paths = both-or-neither, empty is an error.
- SDK: `QuorumClient::with_tls(Option<&[u8]>)` (https scheme, optional private CA, https_only), ClientError::InvalidCertificate.
- Dashboard: asks the other nodes with the page's own protocol (mixed content otherwise).
- Dependencies added (Cargo.lock changed; CI is --locked): rustls 0.23 + tokio-rustls 0.26 (ring), dev: rcgen 0.13 (ring, no aws-lc).
  ring was in Cargo.lock but NOT in the build graph before: on Windows it needs a C compiler (cl.exe); ring 0.17 ships pregenerated
  assembly objects, so NASM/Perl are not needed (read from its build.rs).
- Tests (workspace total 546): 5 unit (tls.rs), 2 config, 3 SDK unit; node/tests/tls_test.rs (8: whole API over TLS by IP and by name, plain HTTP gets nothing,
  untrusted CA / wrong name / no trust refused, tokens over TLS, stalled clients, handshake cap exact, WebSocket upgrade over TLS, SDK
  https); startup_config_test.rs (+3: unusable TLS settings stop the node, a running node serves HTTPS and not HTTP, warning for tokens
  over plain HTTP); dashboard +1. Shared throwaway PKI in node/tests/pki/. 13 mutation checks killed (+7 on the client certificate check). Real 3-process run with an
  OpenSSL-made CA: curl by name and IP, no-CA refused (exit 60), plain http refused, wrong name refused, tokens over TLS, TLS 1.2/1.3
  negotiate, ALPN http/1.1, nothing secret in logs.
- FOUND ON WINDOWS (first user run): `reqwest::Certificate::from_pem` on input that is not a certificate (empty / non-PEM text) CRASHES the
  process with STATUS_ACCESS_VIOLATION under native-tls/SChannel; on Linux (OpenSSL) it returns an error, so the Linux suite could not see it.
  Fix: `with_tls` now reads the PEM in pure Rust (rustls-pki-types, `certificate_ders`) and requires each certificate to be one complete DER
  sequence (`is_der_sequence`) BEFORE the platform library sees it; then `Certificate::from_der`. The pure part is unit-tested on every
  platform (7 mutations killed, incl. skipping the framing check and skipping a corrupt block). Residual: a bundle that is well-framed but
  not a real certificate still reaches the native library, and a regression back to from_pem is only detectable on a Windows run.
  The same Windows run also showed: ring builds fine with MSVC (clippy ran its build script), the SDK-over-HTTPS-with-private-CA test PASSES on SChannel,
  `link.exe` error 1207 (LNK1207, stale PDB) is cured by `Stop-Process mspdbsrv` + `cargo clean -p node`, and four timing-sensitive tests
  (read_index_test x2, request_lifecycle_test x2) fail right after a big rebuild but pass 3/3 on a quiet machine.
- NOT verified: a browser over HTTPS. The openssl recipe in
  docs/security.md was run on Linux only; `-subj` quoting under Git for Windows is untested. TLS 1.0/1.1 refusal rests on rustls not
  implementing them (my OpenSSL client could not even try).
- Known: no certificate reload or expiry warning; no client-certificate auth on the HTTP port; chaos CLI is plain HTTP; peer port still
  clear and unauthenticated (25c).

## Phase 26 (done): small fixes
README rewritten to match the code; Docker named volumes per node; scripts/demo.ps1 (leader-crash demo); LICENSE; empty
raft-core/src/install_snapshot.rs removed; .cargo/config.toml committed.

## Phase 27 (done): cluster.rs split
node/src/cluster.rs (5578 lines) became node/src/cluster/: mod.rs (Cluster struct, new, run), types.rs (public types,
re-exported so `node::cluster::X` paths are unchanged), rpc.rs, election.rs, replication.rs, requests.rs, snapshot.rs,
membership.rs, status.rs. Methods were moved verbatim by a script; methods outside mod.rs became pub(super). Unit tests moved to
cluster/tests/{mod.rs (helpers), basics, elections, reads, batching, membership, snapshots, install_snapshot}.rs; helpers used by
later topic files are pub(super) in membership.rs / snapshots.rs. No behaviour change: same 546 tests.

## Phase 28 (done): mutual TLS on the peer port (was 25c)
- transport/src/tls.rs: PeerTls (from_files / from_pem: cluster CA + node cert chain + key; one ServerConfig with
  WebPkiClientVerifier = client certs REQUIRED from the CA, one ClientConfig with the same cert as client auth; ring provider,
  TLS 1.2/1.3, ALPN quorum-raft/1, 10 s handshake timeout). Connection now holds Box<dyn PeerStream>; Connection::connect_tls
  (verifies the server cert for the host part of the dialed addr, server_name_of handles host, IPv4, [IPv6]) and accept_tls.
  Errors never quote file contents; Debug of PeerTls shows no key material.
- node: QUORUM_PEER_TLS_CA_FILE / _CERT_FILE / _KEY_FILE (all three or none; empty = error; parse_peer_tls_paths +
  peer_tls_from_env). network::spawn_outbound / run_accept_loop take Option<Arc<PeerTls>>; a failed handshake logs
  "refused a peer connection". main logs "mutual TLS is on for the Raft peer port" or warns the peer port is plain TCP.
- Node certificates need serverAuth AND clientAuth EKUs and SANs for every name peers dial them by. Trust = the whole CA:
  certs are NOT bound to node ids (documented limit). Turning it on is all-or-nothing for a cluster (restart all nodes).
- Tests (+19, total 565): 13 transport (mTLS round trip by IP and name, no client cert / foreign-CA client / server-only cert
  refused server-side, foreign-CA server and wrong name refused client-side, plain TCP refused, handshake timeout, bad PEM,
  key never quoted, missing file named, address parsing); 2 config; node/tests/peer_tls_test.rs (4, real binary: 3 nodes
  over mTLS elect + replicate to every node; a node with a foreign-CA cert gets nothing while the other two commit; bad
  settings stop the node without printing the key; warning without peer TLS). tests/pki gained PeerCa.
- Mutation checks: server without client auth (3 transport tests fail); accept loop skipping TLS (2 integration tests fail).
- Cargo.lock changed (transport -> rustls, tokio-rustls; dev rcgen): commit it, CI uses --locked.

## Phase 29 (done): certgen (was 25d)
- crates/certgen (now a workspace member; was an empty stub): clap CLI. `ca` (ca.pem + ca.key, CN "Quorum cluster CA",
  pathlen 0, 10 years), `node --id N` (nodeN.pem/.key signed by --ca-dir, SANs nodeN + localhost + 127.0.0.1 unless
  --no-local, plus --dns/--ip; EKU serverAuth+clientAuth; 825 days), `cluster --nodes N` (both). ECDSA P-256. Never overwrites
  without --force; refuses a CA key that is not the CA cert's (raw public key looked up in the cert DER); refuses a non-CA
  as CA; keys 0600 on unix. Prints the QUORUM_PEER_TLS_* / QUORUM_TLS_* settings per node.
- Reading an existing CA uses rcgen's x509-parser feature (CertificateParams::from_ca_cert_pem, then self_signed with the CA
  key as the issuer: same name + key as the real ca.pem). Cargo.lock gained x509-parser and its deps: commit it.
- docker-compose.tls.yml: overlay that mounts certs/ca.pem + certs/nodeN.{pem,key} (never ca.key) and sets QUORUM_PEER_TLS_*.
  Validated with `docker compose config`; run end to end in Phase 36.
- Tests (+10 on Windows, +11 on Linux incl. key permissions): generated cluster talks over real mTLS (transport PeerTls),
  node added later is trusted (proves the re-derived issuer), other CA refused, --no-local cert refused for 127.0.0.1, no
  overwrite without --force, missing CA, mismatched CA key, node cert as CA, name validation, days/counts.
- Mutation checks: no clientAuth EKU (2 tests fail); skipped CA key check (1 test fails).

## Phase 30 (done): client sessions, exactly-once writes
- storage::kv_store: new Command variants appended (APPEND-ONLY): RegisterSession (5), Session { client_id, seq,
  first_unanswered, command: Box<Command> } (6). Session id = log index of the RegisterSession entry. KvStore now holds
  sessions: BTreeMap<u64, ClientSession { floor, applied: BTreeSet<u64>, last_used }>. apply_entry(index, cmd) ->
  ApplyOutcome { Applied(prev), Duplicate, SessionRegistered(id), SessionUnknown, SessionFull }; apply() kept for tests.
- Dedup rule: seq < floor or seq in applied -> Duplicate. first_unanswered raises the floor and drops settled seqs, so
  concurrent writes of one session may commit in any order. Limits are constants (nodes must agree): MAX_SESSIONS
  50_000 (LRU by last_used log index, ties by id), MAX_UNACKNOWLEDGED_PER_SESSION 4096.
- Snapshot format version 2 (state includes sessions); version 1 still decoded (SnapshotPayloadV1 -> KvStore::from_data).
- node: ClientCommandResult gained SessionOpened(id), Duplicate, SessionUnknown, SessionFull. HTTP: POST /sessions
  (write role), headers quorum-client-id / quorum-seq / quorum-first-unanswered (default 1, must be <= seq; half a tag
  is 400). Duplicate -> 200 {applied:true, duplicate:true}; unknown session -> 410; full -> 429; outcome_unknown false.
- client SDK: open_session(), session_id(). Session writes get seq numbers; an InFlight guard removes the number from
  `unanswered` however the write ends (incl. a dropped future), and first_unanswered = min(unanswered) per send. Session
  writes resend unknown outcomes regardless of retry_unknown_writes. 410 -> ClientError::SessionExpired, unless an
  earlier copy may have applied -> OutcomeUnknown. Fix: running out of retries after a possibly applied copy now returns
  OutcomeUnknown (before: NoLeaderReachable, which claims nothing was applied). 429 is a Rejected.
- Tests: storage +13, node lib +4 (header parsing), client unit +5, behaviour +7, new session_test (7: retry after a
  later write, new leader, snapshot + full restart, HTTP duplicate/410/400/follower, SDK across a leader isolation).
- Mutation checks: no `applied.contains` check (storage + session_test fail); SDK not resending session writes
  (behaviour tests fail).

## Phase 31 (done): seeded simulation + linearizability checker
- raft-core/src/clock.rs: now(), random_between(); per-thread overrides set_thread_clock(fn), seed_thread_rng(seed),
  reset_thread(). Every algorithm time read goes through clock::now() (raft-core and node/src/cluster); election
  timeouts draw from random_between. RULE: measure as now().saturating_duration_since(t), never Instant::elapsed()
  (it reads the system clock; under virtual time it froze every election: pre-vote saw "heard from leader just now").
- tests/common/linearizability.rs: History recorder (global event counter, not a clock), per-key register check,
  Wing & Gong search with Lowe memo (done-set bitset + value), explicit stack. Unknown-outcome writes: return = never.
- tests/simulation_test.rs: own current-thread runtime with start_paused; 5 nodes, 4 clients (last one in a session,
  resends unknowns), 3 keys, nemesis every 200-900 ms (heal / isolate / partition / crash / restart, <=2 down), 10 s
  virtual by default. QUORUM_SIM_SEEDS=1,5 or 1..200. Requires >=20 reads and >=20 writes answered per seed.
  Scheduler and HashMap order are NOT seeded: replay repeats faults and workload, not every interleaving.
- Workload lesson: sticky clients with a long timeout all follow the leader into a partition and nobody writes on the
  other side, so stale reads cannot show. Now: 500 ms timeout, move on after an unanswered request, 20% random start.
- Mutation checks: quorum = n/2 (caught, seed 1); no ReadIndex proof AND no check-quorum step-down (caught, seed 1);
  no ReadIndex proof alone NOT caught in 6 seeds (check-quorum + pre-vote leave only a sub-election-timeout window);
  the targeted stale_local_reads test covers that window.
- dev-deps of node: rand, tokio test-util (Cargo.lock: node gains rand).

## Phase 32 (done): cross-platform chaos CLI
- crates/chaos rewritten: cluster.rs (presets local:N = API 800i / Raft 700i, compose:N = quorum-nodeI on quorum-net,
  API 1800i, alias nodeI; or a JSON file), plan.rs (pure: Fault x Backend x Platform -> steps), run.rs (Runner trait,
  System runner, --dry-run), status.rs (blocking reqwest, --https/--ca/--token, assess: split brain, stale leader,
  no leader, lost majority). commands.rs removed. Global --cluster (QUORUM_CHAOS_CLUSTER) and --dry-run.
- Docker: kill/pause/unpause/start, network disconnect / connect --alias (alias must come back or peers cannot dial).
  Local: pid from lsof (unix) or netstat -ano (Windows) by Raft port; kill -KILL/-STOP/-CONT, taskkill /F;
  Linux iptables INPUT --dport + OUTPUT --sport with comment quorum-chaos-nodeN; Windows netsh named rule.
- Found: the old netsh partition never worked on 127.0.0.1 (Windows Firewall does not filter loopback, and it was
  inbound only). Documented; Docker is the real partition on one machine. macOS local partition and Windows pause
  refuse with a pointer to the docker backend.
- Tests: 29 (presets checked against docker-compose.yml, plans per platform, pid parsing, dry run, failing commands,
  status against fake HTTP nodes incl. token and 401). Verified for real on Windows: 3 local nodes, status, kill
  --node 2 (netstat + taskkill), leader kill, lost-majority report. Docker backend run end to end in Phase 35.
- Mutation checks: heal without alias, netstat ignoring the port, split brain not flagged (each caught).

## Phase 33 (done): benchmarks
- crates/bench (workspace member): load generator over the SDK. --workload write|read|mixed, --read-percent,
  --concurrency, --duration, --warmup, --value-size, --keys, --session, --token, --ca, --seed, --json; failover:
  --kill-after + --kill-cmd ("{id}" = leader found via /health; no shell, own quote-aware splitter).
- stats.rs: nearest-rank percentiles in INTEGER per-mille (f64 gave 99.9% of 1000 = 999.0000000000001 -> wrong
  rank; caught by a test), failover analysis (first success after kill, longest gap incl. until run end).
- Kill time is taken AFTER the kill command returns (chaos spends time in netstat; timing before it made "writes
  resume after 1 ms" nonsense).
- Results in docs/benchmarks.md (i7-7500U, Win10, release, 3 nodes on loopback): SSD writes 340/s (c=1, p50 2.8 ms)
  to 2757/s (c=64); reads 12.3k/s; HDD writes 2.9/s (c=1) to 84/s (c=64); failover 1.8-2.3 s, 16 unknown outcomes
  without a session, 0 with one. Docker numbers: Phase 35.
- Tests: 10 (percentiles, tail vs median, failover gaps, rates, node lists, durations, kill command splitting).
  Mutation checks: percentile rounding down, stall-until-end ignored (both caught).

## Phase 34 (done): reliable timing-sensitive tests
- Symptom: 8 node suites (api, auth, backpressure, membership, read_index, request_lifecycle, session, tls) failed
  under the full run and passed alone. Amplifier: run all 17 node test binaries at once -> 26 failures.
- Cause 1 (most): every #[tokio::test] is current_thread, so all nodes of a test cluster share one thread, and fsync
  (storage, synchronous) blocks it. A busy disk held heartbeats back past the harness's 150-300 ms election timeout:
  spurious elections mid-test (503 "lost leadership", 421, is_leader:false, "no leader within 2s").
  Fix: common::real_time_elections() = node default (1-2 s); TestCluster::start_simulated keeps 150-300 ms for the
  virtual-time simulation (time does not advance during a blocking fsync there).
- Cause 2: TLS tests wrote temp cert/key folders named by process id only; parallel tests in one binary overwrote
  each other (KeyMismatch, BadSignature, file not found). Fix: per-call counter in the folder name (pki, peer_tls,
  startup_config helpers).
- Budgets: common::ELECTION_WAIT (15 s) for every leader wait / step-down wait; "nothing happens" sleeps scale with
  the timeout (longest_election_timeout, several_election_timeouts = 3 x max) so they still prove something.
  Check-quorum window is 2 x election timeout: cut-off leader assertions use several_election_timeouts (6 s).
- Timing asserts: local-read test drops its 200 ms bound (is_leader:true while isolated already proves no quorum
  round); backpressure refusal bound 300 ms -> 1.5 s against a 3 s stuck deadline (was 600 ms).
- Result: stress (all binaries at once) 26 -> 0 failures, 3 rounds; full workspace suite 3 runs, see verification.

## Phase 35 (done): Docker end to end
- Built the image and ran the 5-node Compose cluster for real (Docker Desktop 29.7, WSL2, 4 CPUs / 6 GB, vhdx on C: SSD).
  Never `docker compose down -v` without asking: it deletes the nodes' volumes.
- chaos on compose:5, all for real: kill leader -> new leader; restart -> rejoins from its volume, catches up; pause
  follower -> unreachable, writes go on; resume -> catches up; partition the leader -> majority elects, writes go on;
  heal -> old leader is a follower at the same commit; data checked through the leader.
- Found and fixed in real use: (1) status said only "ok: node N leads" with a node down -> new "degraded: node(s) [..]
  did not answer; the cluster can lose K more / one more failure stops all writes" line (test + mutation check);
  (2) heal --all printed `Node(1)` (Debug) and the whole docker error for every never-cut-off node -> heal_all_skip():
  "node 1: not cut off, nothing to undo" for known markers (docker "already exists in network", netsh "No rules
  match", iptables "does a matching rule exist"), any other error shown in full (test).
- bench on Docker: writes 2.8/s (c=1) to 129/s (c=64), reads 182/s; ~100x slower than native, measured causes: fsync
  in a container 38-118 ms (dd oflag=dsync), GET /health through port forwarding 30-320 ms. Failover 2.7-3.2 s
  without a session (16 unknown), 1.5 s with one (0). docker kill takes ~4 s to return on Docker Desktop.
- The image has no HTTP client, so in-network latency could not be measured without pulling another image.
- docker-compose.tls.yml was then run end to end in Phase 36.

## Phase 36 (done): peer mutual TLS on Docker, end to end
- certgen cluster --nodes 5 --out certs, then compose with the TLS overlay: nodes log "mutual TLS is on for the Raft peer
  port"; kill / pause / partition of the leader each elected another, writes made during each read back, all nodes ended
  at the same commit index. A node given a certificate from ANOTHER CA (a scratch compose override, not in the repo) was
  shut out, the other four kept working; given its own certificate back it rejoined and caught up.
- Found and fixed: (1) chaos status said "ok" with that node shut out: assess() now reports up nodes that do not follow
  the one clear leader (sole_leader), with how far behind, and counts them against the spare (test + mutation check).
  (2) The log said only "received fatal alert: DecryptError" and the dialer, which knows the cause, logged at debug:
  transport::certificate_problem() turns a rustls error into words (not signed by this cluster's CA / not issued for
  the name / expired / not allowed for this use / no certificate / it rejected this node's certificate); the dialer
  warns (repeat at most every 30 s) and retries every 5 s instead of 500 ms; the acceptor logs the problem. Two certgen
  CAs share a name, so a foreign certificate fails as BadSignature, not UnknownIssuer (both covered by a test).
  (3) certgen cluster printed node 1's "wrote" line twice and "nodes 2..=N" (and "2..=1" for one node): now each file
  once and "nodes 2 to N" / "node 2" / nothing (test).
- A follower answers a write with 200 and "applied":false (documented): a script must check "applied", not the status.
- TLS vs plain on Docker: no reliable difference (runs vary by 40%); TLS at most ~20% slower for writes.
- The E: HDD began reporting bad blocks (255 events, 16 uncorrected read errors): the repo moved to C:\Goooo\quorum
  (fresh clone + the uncommitted work as a patch). Keep working there.

## Phase 37 (done): small fixes (677 tests)
- storage::lock::DirLock: Persistence::open takes an exclusive lock on <dir>/LOCK before reading anything (Windows: open with
  share_mode(0), "in use" = OS error 32/33; Unix: flock LOCK_EX|LOCK_NB via libc, target-only dependency). Held for the life
  of Persistence; the OS drops it when the process dies, so a crash never leaves a stale lock. File::try_lock was avoided
  (Rust 1.89; the project says 1.85). Tests: storage lock unit tests + a real second node on the same directory exits with
  "in use by another running node" (mutation share_mode(7) fails the unit test).
- QUORUM_HEARTBEAT_MS: ElectionTimeoutConfig::heartbeat overrides min/4; parse_heartbeat accepts 10..=min/2 and the node
  refuses to start otherwise. /health shows heartbeat_ms.
- Time-based session expiry NOT done here: the session table is replicated state, so expiry must be decided identically on
  every node, which needs a leader-assigned time in log entries (log + snapshot format change). Its own phase.

## Phase 38 (done): per-record WAL checksums (695 tests)
- WAL version 2: 8-byte header "QWAL" + u32 2, then [len][crc32(len)][crc32(entry)][entry] (12-byte frame). Version 1
  (headerless [len][entry]) still read by recover/replay; Wal::open rewrites it as v2 (temp file + rename, not counted as a
  sync). The header goes out with the first batch (same write and fsync), so an opened-but-unused WAL stays 0 bytes and the
  sync counts tests rely on are unchanged. Unknown version -> UnsupportedVersion, file untouched.
- Why the length has its own CRC: a damaged length pointing past EOF looked exactly like a torn write and recovery would have
  cut off every record after it (acknowledged ones too). Now a sound length that runs past EOF is the only "cut short" case.
- Torn vs corrupt: a record failing a check is torn only if from a 512-byte sector boundary inside it to EOF everything is zero
  (unwritten_tail): what a crash leaves after the file grew but before the data landed. Everything else: WalError::Checksum
  {offset, after_index}, node refuses to start, file untouched. A partial header ("QWA") is a torn first write.
- crc32 moved to storage::checksum (table built at compile time; snapshots use it too). LogEntry now derives PartialEq/Eq.
- Test fakes of a torn write must be a PREFIX of a real record now (a length followed by junk is corruption).

## Phase 39 (done): peer certificates tied to node ids (708 tests)
- Identity = URI SAN urn:quorum:node:<id> (transport::NODE_ID_URI_PREFIX; certgen has its own copy, a test keeps them equal,
  so certgen needs no network crates). Fallback: CN quorum-node<id> (certgen before Phase 39), so old certs keep working.
  Two different ids or a non-number -> no identity. Parsed with x509-parser 0.16 (already in the lock via rcgen).
- connect_tls(addr, Some(id)) refuses a peer whose certificate is another node's (CertificateNodeId); accept_tls refuses a
  certificate without an id (CertificateWithoutNodeId); both record Connection::certified_node_id(). certificate_problem()
  words both. The accept loop refuses a Hello that differs from the certified id.
- RpcMessage::claimed_sender() (candidate_id / leader_id / Hello); Cluster::handle_rpc drops a message whose claimed sender
  is not the connection's node (applies with or without TLS; without TLS Hello itself is unproven).
- Startup: peer_tls_from_env(node_id) -> PeerTls::check_node_id: another node's certificate, or one with no id, stops the node.
- Test PKI helpers take the id now (PeerCa::node(Some(id)), write_node(dir, Some(id))).

## Phase 40 (done): snapshots off the event loop, streamed (731 tests)
- cluster/jobs.rs: Jobs runs one job at a time on spawn_blocking; the next starts only after the loop has handled the last
  result (so reading the snapshot file never overlaps a rename). Jobs never touch node state: they return a JobResult
  (Written / Loaded / Received / Freed) and the loop decides. guarded() turns a panic into an error. Unit tests use
  Runner::ByHand + run_job / run_jobs; after_event is one loop pass, settle also runs the jobs.
- KvStore::freeze() -> FrozenState shares the map (Arc) and later writes go to an overlay (`changes`); thaw() folds them back.
  Drop the FrozenState before thaw or the map is copied. Sessions are Arc'd one by one. Snapshot bytes are unchanged (format 2).
- storage PreparedSnapshot: written + fsynced under snapshot.<pid>-<n>.snap.tmp, adopt() renames, Drop deletes; leftovers are
  removed on Persistence::open. Streams the encoding to the file (no second copy in memory),
  sync_data every 4 MiB (SteadyWriter) so the WAL's fsync does not queue behind hundreds of MB.
- SnapshotSender window: starts at 1, +1 per answer with progress, max 16 chunks / 4 MiB / a quarter of the peer queue; back to 1
  from the confirmed position after 4 quiet heartbeats or when the follower's position goes backwards. Window full: each
  heartbeat sends a probe (no data). Until the file is read: an empty first chunk, so the follower still hears its leader.
- Follower: `installing` set between the last chunk and the result; answers next_offset = total, installed false; the result
  is dropped if it became leader, acknowledged without installing if commit_index passed it. No own snapshot starts meanwhile.
- compact_log_through / install_prepared_snapshot take the kept entries from the in-memory log (Wal::replace_with) instead of reading
  the whole WAL back: that alone was about 0.8 s on the loop per 100 MB. LogGap if they do not continue right after the index.
- Measured (3 nodes, 100 MB, docs/benchmarks.md): slowest write while snapshotting 2.7-6.1 s -> 71-172 ms.
- Found, not fixed: build_append_entries has no size cap (see Known limitations).
- The wire format is the same; an older node can be mixed with these.

## Phase 41 (done): bounded AppendEntries (746 tests)
- raft-core flow.rs ReplicationFlow per follower in LeaderState.flow: sent_through + in_flight (last index of each unconfirmed
  message with entries), MAX_APPENDS_IN_FLIGHT 4. first_to_send = max(next_index, sent_through + 1): entries are sent once.
  confirmed(match) pops; refused(next) clears and restarts from next. handle_append_entries_response updates it;
  apply_snapshot_installed resets it (refused(match + 1)). become_leader resets LeaderState, so a new leader starts clean.
- Log::entries_from(first, max_bytes): command len + 24 per entry, at least one entry, none when max_bytes is 0.
  build_append_entries(.., first_index, .., max_bytes). Limits.max_append_bytes = QUORUM_MAX_APPEND_BYTES (default 1 MiB,
  1..=32 MiB). Window full: max_bytes 0, an entry-less message at prev = sent_through (heartbeat + position probe).
- Node: send_append_entries_to records `sent` only if send_to queued it. continue_replication after each answer sends more
  when the window has room and there are entries past first_to_send (covers refusals too). No timers: a lost message is
  found by the follower refusing the next one (gap), as plain Raft log matching.
- Measured: one follower down while 105 MB written: leader 12 GB -> 221 MB, writes 66 s -> 10 s; restarted follower stuck
  (gap over the 64 MiB frame limit) -> caught up in 2.6 s.

## Phase 42 (done): certificate reload without restart (756 tests)
- transport PeerTls: settings (client + server config, node id, valid_until) behind Arc<RwLock<Arc<Settings>>>, shared by
  every clone; replace_with(&newer) swaps them (handshake timeout kept) and bumps a watch channel; subscribe() hears of it.
  certificate_valid_until(der) via x509-parser.
- node tls::ServerTls (same idea for the HTTP API); TlsListener takes impl Into<ServerTls> and builds the acceptor per
  connection from current(). pem_file_valid_until for the log line.
- node tls_reload: CertificateWatch {files, in_service fingerprint, refused fingerprint, reload closure}. check(): compares
  contents (DefaultHasher over bytes, unreadable = its error kind), reloads on change, Refused once per new contents,
  going back to the files in service clears the refusal. api() / peer() closures (peer checks check_node_id).
  spawn() polls every QUORUM_TLS_RELOAD_SECS (default 10, 0 off, max 86400) on spawn_blocking.
- network.rs: every outbound / inbound peer connection subscribes before its handshake; on a replacement it closes
  (inbound) or reconnects (outbound), and a dial backoff after a certificate problem ends at once. So dropping a CA from
  the CA file cuts off connections made under it.
- config: tls_from_env -> ApiTls {tls, watch, valid_until}; peer_tls_from_env -> PeerTlsSettings {tls, watch}.
- Tests: certificate_reload_test.rs (real processes): API certificate swapped, bad key / non-PEM refused and old kept;
  3-node cluster renewed onto a new CA in two steps (bundle, then new only) with writes after each, another node's
  certificate refused, an old-CA connection closed. Live check with certgen: renewal picked up in one interval.
- Compose single-file bind mounts: overwrite in place (certgen does), a host rename is not seen in the container.

## Phase 43 (done): time-based client-session expiry (761 tests)
- storage Command::Timed { now_ms, idle_timeout_ms, command } (appended variant; older encodings unchanged) wraps
  RegisterSession / Session. KvStore.clock_ms = max of stamps (never back); sweep when clock_ms / 1000 changes
  (SESSION_SWEEP_EVERY_MS), closing sessions with clock - last_active_ms > idle_timeout_ms (0 = none). ClientSession
  .last_active_ms: Option; None (pre-Timed or v2 snapshot) is set to the clock at the first sweep instead of expiring.
  Untimed use after a clock exists records the clock. sessions_expired: process counter, not state.
- Snapshot format 3 (clock + last_active_ms); v2 read through KvStoreV2/ClientSessionV2 (no times), v1 as before.
- node: QUORUM_SESSION_TIMEOUT_SECS (0/unset off, 60..=2592000) -> AppState.session_timeout; metrics_api stamps
  POST /sessions and session writes (timed / stamped / session_registration) with SystemTime. Only the leader's stamp
  reaches the log. ClusterSnapshot.client_sessions(_expired) -> quorum_client_sessions, ..._expired_total.
- Off by default ON PURPOSE: an older node fails to decode Timed, logs and skips it (Applied(None)) -> its KV state would
  diverge. Turn on only after every node is upgraded (README says so; startup log line too).
- Tests: storage (idle vs used, clock not back, unknown time starts counting, v2 snapshot), config parse, HTTP stamping,
  session_test cluster test through snapshots + full restart with a lagging-clock stamp. Mutation: 15/15 caught.

## Phase 44 (done): a dead member no longer pins the leader's log (768 tests)
- node snapshot.rs: is_silent(peer) = last_ack older than 5 x election_timeout.max (no ack yet, i.e. a new learner, is not
  silent; become_leader seeds last_ack, so a new leader gives everyone that long). give_up_on_silent_peers() on every
  heartbeat tick: silent AND holds_more_than(match, snapshot_base - retain, max_lag_bytes) AND the snapshot file fits
  MAX_SNAPSHOT_BYTES -> log_given_up (warn once). slowest_peer_match skips has_given_up_on = in the set && silent.
- Live peers always pin, so base never passes a transfer in progress and a slow follower cannot loop on snapshots.
- Silent peers: transfers dropped, snapshot not loaded; they get the empty keepalive chunk each heartbeat and the transfer
  starts on the heartbeat after they answer. (Before, a new leader with a dead peer held the snapshot bytes for ever.)
- raft-core Log::holds_more_than(after, through, max_bytes) stops counting at the limit.
- Limits.max_lag_bytes = QUORUM_MAX_LAG_BYTES (default 64 MiB, 0 = no limit); quorum_peer_log_given_up{peer}.
- Measured (release, 419 MB written with one of three nodes down, 2 runs each): leader log 420 MB -> 15 MB, peak memory
  387/299 MB -> 57/83 MB (docs/benchmarks.md). A debug build is too slow for this: snapshots of 6.5 MB take seconds.

## Phase 45 (done): certificate expiry metric and alerts (771 tests)
- transport: ValidUntil {unix_seconds, text}; chain_valid_until(chain) = the EARLIEST not_after (replaces
  certificate_valid_until, which read only the first certificate). Log lines use it too.
- node tls_reload: CertificateWatch owns Arc<CertificateStatus>; status().report() -> CertificateReport {endpoint: api|peer,
  expires_at, files_refused}. check() updates it. Taken in main before the watches are handed over, so it is reported with
  QUORUM_TLS_RELOAD_SECS=0 too. AppState.certificates -> metrics::render(snapshot, http, certificates).
- quorum_tls_certificate_expiry_timestamp_seconds{endpoint} (left out when unreadable, never 0) and
  quorum_tls_files_refused{endpoint}. Neither exists without TLS. CA expiry is not reported (rustls ignores a root's dates).
- Alert rules in docs/observability.md: 30 days warn, 3 days page, refused for 10 min warn.
- Tests: certificate_reload_test.rs checks both metrics on real processes through a renewal and through refused files.

## Phase 46 (done): phases 41-45 on Docker Compose, clean stop on SIGTERM (773 tests, 775 on Unix)
- A separate 5-node mTLS cluster derived from docker-compose.yml + docker-compose.tls.yml (`docker compose config --format
  json`, then other container / network / volume names and ports: the files fix those names, so `-p` alone collides).
- Rolling upgrade from the Phase 39 image, one node at a time under writes: 760 writes, none lost, longest wait 3.4 s; a
  session opened on the old build still recognised its retry.
- 5.9 MB missed (limit set to 8 MiB): back in 1.2 s from the log. 27 MB missed: given up, 225 entries kept, back in 1.7 s by
  snapshot. Idle sessions closed on all nodes alike. Another node's certificate refused, a renewal, and a move to a new CA: no
  election, 776 writes, none lost, longest wait 0.5 s.
- Alert rules checked with promtool and a real Prometheus 3.16: QuorumCertificateAboutToExpire fired and cleared.
- Found and fixed: the node is PID 1 in its container, so SIGTERM did nothing and every stop took 10 s and ended in a kill.
  node::shutdown::StopSignal (made first in main) is selected against cluster.run(); then the API gets ANSWER_TIME (1 s) to
  deliver answers. A write whose reply channel closes is now AppError::StoppedMidWrite (503, outcome_unknown TRUE: it may be in
  the log); it was ChannelClosed (false). Still ChannelClosed when the request was never taken.
- Also: certs/ in .dockerignore; a 410 no longer says only "never opened, or evicted" when the session was idle.
- A stopping leader does not hand leadership over: the others wait for an election timeout, as after a crash.
- Test scripts on Windows: connecting to a closed port on 127.0.0.1 takes 2 s, so do not poll stopped nodes.
- After: docker stop about 1 s, exit code 0; a leader stopped under 8 writers: 227 acknowledged writes all kept, the 7 cut off
  answered "unknown". shutdown_test.rs is Unix only (run in a Linux container with clippy; Windows counts 0 tests for it).

## Phase 47 (done): a stopping leader hands leadership over (793 tests, 796 on Unix)
- raft-core: RpcMessage::TimeoutNow(TimeoutNowRequest {term, leader_id}) appended at the END (wire number 9, pinned by a
  codec test; older builds cannot decode it and drop the connection, so the handover just times out). claimed_sender covers it.
  election::choose_transfer_target: a voting member that answered within the max election timeout, most match_index, lowest id.
- node: Cluster::run_until(stop) (run() = run_until(pending)); main passes the signal future. On stop a leader calls
  begin_handover (false for a follower or with no live member: return at once), refuses new writes with NotLeader{hint: target},
  sends TimeoutNow once the target's match_index >= last index AND pending_commands is empty (so no write ends "unknown"),
  and returns once another node is known_leader; deadline = election_timeout.max, then it stops anyway.
- take_over: believed only in the current term from the node this one follows (never a newer term, never a leader); a voting
  member only; begin_election directly (no pre-vote). Followers grant real votes without leader stickiness, so no flag is needed.
- On return, answer_queued_requests closes the command and query channels and answers what is queued NotLeader: those were
  never logged, so not StoppedMidWrite. Found on Docker: two writes queued at exit came back 503 unknown.
- Tests: raft-core 2, cluster unit 12 (tests/handover.rs), handover_test 4, codec 2, shutdown_test 1 (3 real nodes, Unix).
  TestCluster::stop(id) stops a node the way a signal does. Mutation checks: 17 caught (a redundant leader guard was removed).
- Docker, 5 nodes with mTLS, 8 writers, leader stopped: no write acknowledged for 1.8-2.6 s before, 0.2-0.8 s after; 8 writes
  unknown or unanswered per run before, 0 after; nothing lost either way.

## Phase 48 (done): snapshots sent and received through files, resumed after a restart (816 tests, 819 on Unix)
- raft-core: SnapshotSource trait (total_len, read_at); SnapshotSender holds Arc<dyn SnapshotSource>, next_chunk returns
  io::Result<Option<..>> and changes nothing on a read error. SnapshotAssembler keeps only `received`; accept(offset, len,
  done); ChunkOutcome::Complete carries no bytes; resume(.., have) (more than the size: 0) and restart().
- storage/snapshot_file.rs: SnapshotFile::open_checked (verify = streamed CRC + exact length, then metadata) implements
  SnapshotSource with positional reads (read_exact_at / seek_read). PartialSnapshot "snapshot.<index>-<term>-<size>.part":
  opened not truncated (longer than the size: emptied), other parts deleted, append only at the end, continues_with(first)
  (needs at least the 20-byte header, which holds the payload CRC), sync_due every 4 MiB (synced off the loop), complete()
  -> PreparedSnapshot. decode_snapshot_file: verify first, then decode from the file; load_snapshot uses it.
  Persistence::open removes parts the stored snapshot covers. Windows: an open file keeps reading the old contents when a
  rename replaces it (checked), and a DirEntry's size can lag behind a file still open (use fs::metadata).
- node: snapshot_cache holds Arc<SnapshotFile>; a read error stops that transfer and drops the cache. Incoming {assembler,
  file}. A keepalive (total_len 0) touches nothing; offset 0 with a stored part: empty data -> answer 0, continues_with ->
  answer what is stored, else start over. Logs "found part of this snapshot already stored - carrying on from it".
- A wiped member restarted under the same id is never caught up (next_index never goes below match_index + 1): remove and
  re-add it instead, as the README says. Found while measuring; not a bug.
- Measured (release, 229 MB snapshot): leader +231 MB -> +3 MB during the transfer, returning node peak 490 -> 350 MB; killed
  with 94 and 120 MB stored, it carried on from them after a restart. Mutation checks: 17 caught (one redundant bounds
  check removed).

## Phase 49 (done): a slow member holds back neither the log nor the writes (824 tests, 827 on Unix)
- cluster/snapshot.rs find_outrun_peers, every heartbeat tick: a peer that answers, match_index > 0 (0 = a new leader does not
  know yet), not already in need of a snapshot, holds_more_than(match, snapshot_base - retain) both max_lag_bytes and the
  snapshot file's size, file <= MAX_SNAPSHOT_BYTES -> `outrun` set, skipped by slowest_peer_match, so the next compact_log
  trims past it and it is sent the snapshot. Mark removed when the transfer starts (send_snapshot): from then on its old
  match_index keeps the log after that snapshot. No new setting. outrun_total -> quorum_peer_outrun_total{peer}, alert
  QuorumPeerTooSlow.
- Bug found by measuring (older than this phase): with a slow peer as the limit of trimming, every answer from it made
  compact_log rewrite and fsync the whole WAL on the event loop; writes ran at the slow link's speed. compact_log now waits
  until dropped >= half of what stays, unless nobody holds the log back.
- Measured, 0.5 MB/s link to one member, 312 MB written: 816 / 966 s -> 32 / 33 s; log peak 153 MB (limit 64 MiB + writes
  during one transfer). A slow link needs QUORUM_MAX_APPEND_BYTES / QUORUM_ELECTION_TIMEOUT_MS to match, or the member
  starts elections.
- Harness: TestCluster::slow_down(id, bytes_per_second). Mutation checks: 14 caught. Flaky test fixed: extending a file to
  1 GB can take seconds, long enough for a test leader nobody answers to step down.

## Phase 50 (done): linearizable reads answered by followers (847 tests, 850 on Unix)
- ReadMode::AnyNode = QUORUM_FOLLOWER_READS (default off; an error together with QUORUM_LOCAL_READS). RpcMessage::ReadIndex {id}
  (wire number 10) / ReadIndexResponse {id, read_index: Option} (11), no term: the leader's quorum round after the question is
  the proof. Older builds close the connection on them, so turn it on only after upgrading every node.
- cluster/follower_reads.rs. Follower: queued -> asked (one question open, covers all reads queued then) -> confirmed (until
  last_applied >= read_index) -> QueryResult::FollowerValue. Later reads must not join the open question. Ids start at a random
  number, so an answer from before a restart cannot match. Redirected to the leader: refused, leader changed, send failed,
  waited election_timeout.min, node stopping. drive_follower_reads runs every event-loop pass. Leader: remote_reads (one per
  follower), read_index() = max(commit, no-op), own round, answered when a quorum acked it; None when not or no longer leading.
- HTTP: GET JSON has `answered`; a follower's answer has is_leader:false and header Quorum-Answered-By: follower (raw too).
  SDK: ClientConfig.read_from_any_node (new public field: struct literals without ..Default need it), read_spreading.rs takes
  turns, rests a node 5 s after no answer, falls back to the usual path. bench --read-from-any-node.
  Metric quorum_follower_reads_total.
- Simulation with reads at random nodes: 63 seeds linearizable; with the apply check removed it fails by seed 4. Mutation
  checks: 19 caught.
- Measured: nodes capped at half a core, reads only 5.5k/4.7k -> 7.1k/7.1k per second; 90% reads mix 15% slower; on one shared
  laptop CPU slower throughout. The leader still pays one heartbeat round per question; sharing rounds is the next gain.

## Phase 51 (done): reads share heartbeat rounds (848 tests, 851 on Unix)
- requests.rs start_read_round: a read (own or a follower's question) is tagged required_seq = heartbeat_seq + 1, "any round
  that begins from now on"; a round is begun only if one is needed and the newest is proven (has_quorum_acked), so the
  waiting ones share the next. Any broadcast (write, heartbeat tick) serves them too, which also covers a lost round.
  drive_reads = start_read_round, complete_ready_reads, answer_proven_read_indexes, drive_follower_reads; run by the event
  loop after every event and by the unit tests.
- Measured: reads only faster in 8 of 8 pairs (4-63%, noisy machine); 90/10 mix: reads -2%, read p50 +5%, write p50 -20%.
  Mutation checks: 7 caught.

## Phase 52 (done): cleanup, and checks on Linux, Docker and in a browser (847 tests, 851 on Unix)
- Removed: empty install_snapshot_test.rs, dependencies nothing used (uuid; tracing in client, raft-core, transport; bincode in
  node; thiserror in raft-core; serde in transport). Unix runs 4 more tests than Windows, not 3 as written until now.
- Whole suite in a rust:1-slim-bookworm container (needs pkg-config, libssl-dev): one failure, a unit test's leader stepped down
  because a slow disk outlasted its 300 ms election timeout. Unit-test clusters now use 5-10 s (tests/mod.rs patient()); time
  passes only by hand (age_all_acks, silence: 60 s).
- Docker, 5 nodes, 64 KB values: 300 writes each read back at another node, none stale; a snapshot transfer killed with 10 of
  86 MiB stored carried on from there; one member on a 4 Mbit/s link: writes as fast as with all links open.
- FOUND, NOT FIXED: compact_log -> Wal::replace_with writes and fsyncs all kept entries on the event loop. Measured up to
  977 ms, on every node at nearly the same moment. In one earlier run, on a slower disk, a leader was silent for over 2 s while
  all nodes wrote snapshots and lost its leadership (9 unknown outcomes); trimming is the likely cause, not proven.
- Dashboard viewed in a browser for the first time: right under load and when a leader is killed. Fixed: on a phone-sized
  screen the node list pushed the button off the edge.

## Phase 53 (done): the log is trimmed without stopping the node (860 tests, 864 on Unix)
- storage/log_rewrite.rs: Persistence::begin_log_rewrite(upto) -> LogRewrite::write(kept) on any thread -> RewrittenLog
  (extend, through) -> adopt_rewritten_log(new, since) on the event loop. Wal.generation counts replacements of the file; one
  begun before the last replacement is refused (StaleLogRewrite). Not adopted = deleted; wal.*.trim.tmp removed at startup.
- node: compact_log only submits the job (trimming_log); log_rewritten adopts it. More than 1 MiB appended meanwhile is added
  by another job first (submit_next, at most 8). Failure: retried after 10 s (trim_retry_at), before it was with every event.
- Two older gaps closed in Wal::swap_in: the handle of the new file is kept (reopening could fail after the rename, and
  appends would have gone to the deleted file), and the directory is synced after the rename (ReplacementNotDurable is fatal).
- The simulation had never run with snapshots. New plan snapshot_every; jobs take 40 ms of virtual time
  (Cluster::simulate_job_time): without that nothing arrives during a job and a lost tail went unnoticed; with it, caught.
- Measured (64 KB values): longest freeze 3.0-3.1 s -> 0.6-1.0 s, unknown outcomes 95 -> 0. Mutation checks: 17 caught.

## Phase 54 (done): the freeze measured on five nodes, on GitHub
- scripts/measure_freezes.py: any number of builds in turn, 64 KB writes, one local read after another to every node (answered
  by the event loop without quorum or disk). Fails if a node dies, never trims, or the nodes do not end up equal.
- .github/workflows/freezes.yml: started by hand, builds a baseline (default 8b176de, before Phase 53) and this version on one
  machine. Not part of CI: timings there vary, so they are reported and not checked.
- Result (run 51831450792, 4 x 40 s each): longest read 2.1-2.3 s -> 0.5-0.6 s, reads over 1 s 163 -> 0, elections 3 -> 0,
  unknown outcomes 20 -> 0, writes/s the same. Reads over 100 ms went UP, 617 -> 1864: probably the disk is shared with the
  file being written; not examined.
- CI on Linux for Phase 53: 864 tests passed.

## Phase 55 (done): damaged files, a full disk, vulnerable dependencies (869 tests, 873 on Unix)
- damage_tests.rs flips every bit of the log, a snapshot and the vote file, and cuts them short. It found:
  - WAL: one flipped bit in the 4-byte magic made recovery take the file for the legacy format with one huge unfinished record,
    and cut the WHOLE log to zero bytes. Legacy records over 64 MiB are now an error (WalError::Unrecognised), file untouched.
  - Snapshot: the version number is outside the checksum; 3 -> 2 or 1 decoded without an error and lost sessions or the clock.
    Bytes left over after decoding are now an error (TrailingBytes). SnapshotFile::open_checked reads only the metadata and
    does not notice; the receiver does.
  - hard.state had no checksum. Now a trailer "QHS2" + CRC-32 behind the state: older builds still read it, and files without
    it are still accepted.
  - Absurd lengths behind a valid checksum are errors before memory is reserved (bincode limit = payload length).
- A committed command that cannot be decoded HALTS the node (was: a warning, then skipped, so nodes silently diverged). Test
  entries must therefore hold real commands (the `entry` helper).
- scripts/full_disk.py (CI, Linux, sudo): 3 nodes, one on a small tmpfs. It stops with an error, two go on, and with more room it
  comes back with every acknowledged write. Reads need QUORUM_FOLLOWER_READS, else only the leader's copy is checked.
- cargo audit reported 10 vulnerabilities in the locked dependencies: updated. dependencies.yml + deny.toml check them on lock
  changes and weekly. RUSTSEC-2025-0141 (bincode 1 unmaintained) was ignored until Phase 61 replaced it.
- rustls marks its *ring* provider deprecated (no post-quantum key exchange): one allowed use, transport::tls::crypto_provider.
- Minimum Rust was 1.88 (the `time` crate); 1.90 since Phase 60 (redb).

## Phase 56 (done): five real machines in three data centres (872 tests, 877 on Linux)
- scripts/aws_machines.py (up / run / results / allow / down; state and key in target/aws-machines) + scripts/machines_trial.py,
  which runs on a sixth machine: speed, crash, client, zone, cut, restart. Power loss = sysrq `b`, so nothing is flushed. Unique
  keys, read back from every node itself (QUORUM_FOLLOWER_READS). All passed, 102,685 acknowledged writes, none lost.
- Found: machines that vanish do not refuse. (1) The SDK waited request_timeout (5 s) on a dead leader, twice: stall 7-10 s ->
  2.0-2.2 s. ClientConfig::unresponsive_after (2 s): connect timeout, and while an answer is outstanding GET /health decides
  whether the node is there; LeaderTracker::record_silent tries it last for 5 s and ignores hints at it. (2) After a network cut
  peers kept retransmitting on the old connection with growing intervals: caught up 38-40 s after a 60 s cut -> 0.3-1.1 s.
  transport::tcp::{dial, prepare}: 2 s connect timeout, keepalive, TCP_USER_TIMEOUT 5 s (Linux only).
- The bench tool counts a stall from the END of --kill-cmd: run a slow command (ssh to a dying machine) in the background.
- Machines delete themselves at a fixed date (systemd timer, survives resets). Fetch results while they run: they are gone after.
- Three zones in Stockholm, so 2 + 2 + 1. The PC's address changes now and then: `allow` updates the firewall rule.

## Phase 57 (done): backup and restore (899 tests, 904 on Linux)
- GET /admin/backup (admin role, leader only, else 421): cluster/backup.rs waits like a linearizable read (required_seq =
  heartbeat_seq + 1, last_applied >= read_index), freezes the state, a job writes backup.*.snap.tmp beside the node's own
  snapshot and reads it back; backup_stream.rs sends it and deletes it. One at a time (an Arc shared with the file), a stalled
  download is dropped after 60 s. Snapshots and backups take turns: the state can be frozen for one purpose only.
- `node check-backup FILE`, `node restore FILE` (commands.rs, storage/src/backup.rs). Same file format as snapshots (QSNP v3).
  Restore writes ONLY the snapshot file, by one rename: Persistence::open derives the term from it, so there is no half-restored
  directory. Members come from the environment; refuses a directory with snapshot.snap, wal.log or hard.state.
- INDEX_GAP 2^40: a session's id is a log index, so without the gap a session opened after the backup could share its id with a new
  one, and its writes would be dropped as repeats. TERM_GAP 2^20: a forgotten node with the old data (longer log) cannot win.
- scripts/backup_drill.py (also in CI, 200 MB). On one m7i-flex.large: 271 MB backup 8.9 s, 825 MB 23.8 s; slowest 64 KB write
  147 ms before, 135 ms during; restore of 825 MB on three nodes 43.5 s, writable 22.9 s later; every value on every node.
- CI of Phase 56 was red: peer_tls_test talked to the wrong node. free_port() let go of the port at once, so the same one could be
  given twice. Now tests/ports: below the systems' own range, never twice in one program.
- Guide: docs/backup.md. `aws_machines.py up --nodes 0` makes one machine with the build tools.

## Phase 58 (done): compare-and-set, transactions over several keys (924 tests, 929 on Linux)
- storage/src/transaction.rs: Transaction { checks, writes }, Expected { Absent, Present, Value }; Command::Transaction is a new
  last variant, one log entry applied in one step. All checks first, then the writes. validate() is shared by server and client:
  at most 128 operations, each key written once. All keys and values together at most QUORUM_MAX_VALUE_BYTES.
- POST /transactions (write role, JSON only). A check that does not hold: 409 with failed_check and key.
- Sessions remember REFUSED transactions too (ClientSession.refused: seq -> position of the check). Without that a late copy of one
  the client was told is refused could go through once its check holds. Hence snapshot format 4; versions 1 to 3 still load.
- Client: Transaction builder, commit() -> Committed::{Yes, Conflict { key }}, compare_and_set() -> bool. Outside a session a
  transaction with checks is never resent: the second copy would meet the first one's writes and be told "refused".
- simulation_test: compare-and-set in the workload and in the linearizability checker; transfers between accounts with receipts.
  Reading the balances first leads every client to a working leader, so at first no transfer ever reached a cut-off one (0 unknown
  outcomes in 100 runs). Hence some go to a random node, and some answered ones are sent again and must get the same answer.
- An older node stops at a transaction in the log: every node must run this version before the first one is sent (Phase 61).
- The base64 codec moved from node to storage, so that the client uses the same one.

## Phase 59 (done): list by prefix, keys that expire (956 tests, 961 on Linux)
- KvStore.data is a BTreeMap<String, Stored { value, expires_at_ms (0 = never) }> (was a HashMap); the changes kept while frozen
  too. storage/src/listing.rs merges the two for one page. Snapshot format 5; versions 1 to 4 still load.
- GET /kv?prefix&after&limit&values. ClientQuery { read: Read::Key | Read::Keys(Listing) }, QueryResult::Page { page,
  from_follower }: same ReadIndex path as a read of one key. A page: at most 1000 keys and about 1 MiB, at least one key.
- Expiry: the accepting node turns the ttl into an absolute time (raft_core::clock::wall_ms, virtual in simulations).
  Command::ExpiringTransaction { transaction, expires_at_ms: position -> time } (9), also for a PUT with Quorum-Ttl-Ms;
  Command::Transaction is unchanged so Phase 58 logs stay readable. Command::ExpireKeys { now_ms } (10) removes at most 1000,
  soonest first. A key exists until that entry is applied: no node ever compares a key's time with its own clock.
- node/src/cluster/expiry.rs: the leader logs ExpireKeys at a heartbeat if a key is due, one at a time, not before its no-op is
  applied, not during a handover; if one entry was not enough it goes on as soon as that is applied.
- KvStore.expiring: BTreeSet (time, key), rebuilt from the data on load, not in snapshots.
- ExpireKeys does not move clock_ms: that would use up the once-a-second sweep for idle sessions.
- Client: list, list_page, put_expiring, Transaction::put_expiring.
- simulation_test: listings in the workload (checked as a read of each key), an auditor that adds up all accounts in one page,
  and keys_expire_on_every_node_never_early_and_never_come_back.
- Measured with a million keys: a get or put costs about 0.6 us more than with the hash map, a page of 1000 keys takes 0.09 ms,
  an entry that expires 1000 keys 0.6 ms. Mutation: all caught.

## Phase 60 (done): data larger than memory (1005 tests, 1011 on Linux)
- QUORUM_DATA=memory|disk per node, QUORUM_DISK_CACHE_BYTES, QUORUM_CHECK_DATA. Nodes may be mixed; changing it works at a restart.
- storage/src: kv_store.rs has enum Data { memory.rs, disk.rs }. disk.rs: redb file data-<pid>-<n>.redb = the state exactly at the
  last checkpoint; newer writes in memory layers (current, frozen ones) and in the log. snapshot.snap is then a marker (version
  1000) that names the data file: renaming it is what makes a file count. Left-over files are deleted last in open_with,
  after everything proved sound (a damaged marker once made it delete the node's data).
- Checkpoint after threshold entries, 64 MiB (CHECKPOINT_BYTES) or 60 s; done on a job thread. A failed one stops the node.
- disk_is_behind(): 128 MiB unsaved (64 while the log is being trimmed). Then nothing is applied, a leader takes no writes from the
  queue and a follower treats AppendEntries as empty. Without that the log in memory grew until the node was killed.
- ordered_file.rs lies under redb: collects 16 MiB of page writes, sorts and joins them, syncs every 4 MiB. redb alone writes in
  LRU order: a 270 MB checkpoint took 78 s on a disk with 3000 operations/s.
- raft-core/flow.rs: a follower that refuses the same place twice is only asked once per heartbeat. Before, every refusal was
  answered with another full message: a member without its log filled the leader's queue with 1.4 GB.
- Adding a member: QUORUM_CATCH_UP_TIMEOUT_MS now limits the time WITHOUT PROGRESS (LearnerProgress, learner_is_busy), and
  POST /admin/members has no limit of its own. Before, whatever the setting, a node that needed more than 30 s could not join.
- Log.entries are Arc<LogEntry>: trimming the log used to copy all that stays. storage/src/allocator.rs: glibc gives freed memory
  back (mallopt, malloc_trim), only with the data on the disk. Together: 250-500 MB per node instead of 600-1000.
- The log kept for a node that is sent a snapshot: beyond 192 MiB in memory (DiskLimits.log_memory_bytes) its oldest part moves
  to files (storage/stored_log.rs, raft-core Log::store, cluster/snapshot.rs store_kept_log). Log::get finds only what is in
  memory; everything else on Log works across both. The log file is not rewritten while a part that must stay is stored.
  Before, replacing a node of a 3 GB cluster under load took the leader over 1000 MB and it was killed.
- Wal::recover_after reads the log piece by piece and returns only what the snapshot does not cover.
- network.rs: the task that connects to a peer ends when the peer is not needed any more. Before, it dialed for ever, and
  hundreds of times a second if the peer was up (a removed member, a joining node that was given up on).
- Snapshots to followers and backups are written from the last checkpoint beside the job queue (submit_beside).
- keys / keys_expiring in /health are as of the last checkpoint on the disk; keys_expired is exact.
- Tests: QUORUM_TEST_DATA=disk runs the node tests on disk; simulations give even node ids a disk and switch at restarts.
  A "crashed" node's checkpoint thread shares the test process: common::open_storage waits until the file is free.
- scripts/more_than_memory.py (Linux, sudo for cgroups). Measured: docs/benchmarks.md.

## Phase 61 (done): safe upgrades, version policy, off bincode (1031 tests, 1037 on Linux)
- crates/encoding replaces bincode 1, same bytes (fixed width LE, u64 lengths, u32 variant index). to_writer reserves
  encoded_size first: without that it was half as fast. storage/src/formats.txt holds bytes recorded from Phase 60;
  format_tests.rs, disk.rs and codec.rs compare with them. Never edit a line there: it is data that clusters have on disk.
- Cluster version: storage::CLUSTER_VERSION (1; Phase 60 and before = 0), KvStore::cluster_version(), Command::RaiseVersion.
  To add a format, command or message: raise CLUSTER_VERSION, add a line to the tables in cluster_version.rs and
  docs/upgrading.md, use it only while cluster_version() is at least that.
- cluster/versions.rs: every heartbeat the leader looks whether all members and learners have announced a version (Hello), agree
  to it, and answer. last_ack is not enough for "answers": a new leader starts as if it had just heard from all; ack_seq is.
- RpcMessage::Hello { node_id, supports, allows }: Phase 60 ignores the extra bytes; its short Hello is padded with zeros in
  read_frame. network.rs forwards the Hello to the cluster task.
- While the version is 0, everything is written exactly as Phase 60 did. From 1 on: snapshot format 6, data file format 2, which
  Phase 60 refuses with a message, and it halts at the log entry. AdminRejection::TooOld (409) for a joining old node.
- QUORUM_MAX_CLUSTER_VERSION on any one node holds the whole cluster back.
- transport/tcp.rs: every address of a host name gets its own 2 s. Before, a first address that did not answer (localhost as ::1 on
  some Windows machines) used up the time of the second, and the node was never reached.
- scripts/upgrade_drill.py OLD NEW: rolling upgrade of a real older build. CI job "upgrade" builds Phase 60; move its commit on with
  every release. tests/upgrade_test.rs and the simulations do it with one build (node 1 holds at 0 until it is restarted).
- A new cluster logs one RaiseVersion by itself shortly after its first election: a test that compares log lengths first calls
  TestCluster::wait_for_the_cluster_version. Copying sources to a machine with old file times makes cargo keep stale tests:
  extract with `tar xm` or use an empty target folder.

## Phase 62 (done): 48 hours under faults (1033 tests, 1039 on Linux)
- scripts/endurance.py, through `aws_machines.py run --endure H` or `--rehearse`. Passed: 452 faults, 16.8 M writes right on
  every node. Numbers in docs/benchmarks.md. It stops at the first wrong answer and leaves the nodes as they are.
- Nodes 4 and 5 are never restarted: only they can show a leak. Compare medians of the quiet minutes, not single samples.
- Found: crates/node/src/connections.rs, the settings of every client connection (HTTPS in tls.rs, plain HTTP in main.rs).
  No delay (the first answer on an HTTPS connection took 40 ms more) and keepalive after 60 s, every 10 s (a client that
  vanished kept its connection for ever). Peer connections have their own, stricter settings in transport/tcp.rs.
- The 48 hours ran without the keepalive fix; it was tried afterwards on the same machines, beside the old build.
- /var/log grows with every power loss on Ubuntu (journald starts new files after a crash): not the node.

## Phase 63 (done): release 1.0.0 (1034 tests, 1040 on Linux)
- One version for all crates: [workspace.package] in Cargo.toml. .github/workflows/release.yml builds five packages, runs
  scripts/try_package.py on each system, and publishes only for a tag vX.Y.Z that equals that version and has a section in
  CHANGELOG.md. On main it runs without publishing when one of its own files or Cargo.toml changes.
- To release: version in Cargo.toml, `cargo update -w`, CHANGELOG.md, commit, wait for the Release run on main, then the tag.
  Afterwards move OLD in ci.yml (job upgrade) to the released commit.
- Linux is built inside an ubuntu:22.04 container (glibc 2.35), not on a runner of that name: those end in April 2027.
  Windows is linked with the C runtime. The crate's program stays `node`; packages and the Docker image call it quorum-node.
- scripts/package.py writes the licences of all compiled-in packages into the package. All were permissive at 1.0.0.
- README is short now; its sections moved unchanged into docs/ (design, api, configuration, client, testing, features,
  local-clusters), new: docs/operations.md. scripts/check_links.py runs in CI.
- Fixed: a node whose API port was taken logged an error and ran on without an API. It stops now and names the setting.
- On Windows a connection to `localhost` first tries IPv6 for about 2 s when only 127.0.0.1 listens: use 127.0.0.1 in scripts.

- README in the style of the owner's other projects: centred header, badges, GIF that links to the video, contents, pictures
  in docs/media. They are one real run on 1 January 2027 (five local nodes, debug build); its figures in the README (11,225
  writes, 2.3 s) are what the pictures show, so change both together.
  The video is linked through jsDelivr at the v1.0.0 tag: GitHub's own file page does not play videos from a repository.

## Remaining plan
26 small fixes: README brought up to date with the code, Docker volumes, scripts/demo.ps1, LICENSE, empty placeholder removed
27 split node/src/cluster.rs into submodules (no behaviour change) | 28 mutual TLS on the peer port (was 25c, done)
29 certgen: CA + node certificates (was 25d, done) | 30 client sessions: exactly-once writes, safe SDK retries (done)
31 seeded simulation + linearizability checker (done) | 32 cross-platform chaos CLI (Linux/macOS/Docker, any node count, done)
33 benchmarks: load generator, throughput / p99 / failover numbers (done)
34 reliable timing-sensitive tests (done) | 35 Docker end to end: chaos + bench on Compose (done)
36 peer mutual TLS on Docker end to end, readable certificate errors, status catches a shut-out node (done)
37 small fixes: storage directory lock, QUORUM_HEARTBEAT_MS, README roadmap (done)
38 per-record WAL checksums (done) | 39 peer certificates tied to node ids (done) | 40 snapshots off the event loop, streamed (done)
41 bounded AppendEntries (done) | 42 certificate reload without restart (done) | 43 time-based session expiry (done)
44 bounded log for a dead member (done) | 45 certificate expiry metric and alerts (done)
46 phases 41-45 on Docker Compose, clean stop on SIGTERM (done) | 47 leadership handover on stop (done)
48 snapshots sent and received through files, resumed after a restart (done)
49 a slow member holds back neither the log nor the writes (done)
50 linearizable reads answered by followers (done)
51 reads share heartbeat rounds (done)
52 cleanup, and checks on Linux, Docker and in a browser (done)
53 the log is trimmed without stopping the node (done)
54 the freeze measured on five nodes, on GitHub (done)
55 damaged files, a full disk, vulnerable dependencies (done)
56 five real machines in three data centres (done)
57 backup and restore (done)
58 compare-and-set, multi-key writes (done)
59 list by prefix, key expiry (done)
60 data larger than memory (done) | 61 safe upgrades, version policy, off bincode (done)
62 48-hour endurance test (done) | 63 v1.0 release (done)

## How we work
- Each phase is implemented and verified in a Linux build environment (Rust 1.91), then delivered as PowerShell that writes files
  (Write-RepoFile, UTF-8 no BOM, LF) or applies exact-match edits (Edit-RepoFileMany: atomic, all or nothing).
- Verification: unit + integration tests, mutation checks (break each mechanism, confirm a test fails), repeat runs for
  flakiness, a slow-fsync LD_PRELOAD shim (80 to 200 ms), and a real multi-process run over TCP.
- User runs: cargo test --workspace --no-fail-fast, then git add/commit/push, then checks the GitHub Actions run.
- Commit message format: "Phase N: Name, description".

## Gotchas learned
- CODE STYLE IS A CI GATE: run `cargo fmt --all` and `cargo clippy --workspace --all-targets -- -D warnings` before every commit
  (both were made blocking after a one-off cleanup of ~660 rustfmt diffs and 10 clippy findings; behaviour unchanged, 451 tests).
  Clippy suggests newer std APIs (is_none_or needs Rust 1.82, is_multiple_of needs 1.90): the project needs 1.90+, so prefer the
  portable form when a suggestion needs newer than that.
- Files extracted from a zip keep the SANDBOX's modification times; Cargo decides what changed by mtime, so a crate can be silently
  left un-rebuilt (symptom: "cannot find function" for something that is in the source; no `Compiling <crate>` line). After
  extracting, set LastWriteTime to now on the extracted files (or `cargo clean -p <crate>`). Never commit unless the tests pass.
- Cluster tests run all nodes on ONE thread (#[tokio::test] default), so one node's slow fsync freezes the others and a leader
  steps down (check-quorum). Symptoms on a slow/virus-scanned disk: random failures in read_index_test / request_lifecycle_test
  (sanity reads answering is_leader:false). Reproduced with an LD_PRELOAD shim (5% of fsyncs taking 800 ms). A constant delay up
  to ~100 ms is tolerated. On Windows exclude the repo's target dir and %TEMP% from Defender real-time scanning (it also halves
  build time). Do not assert a timing the test cannot guarantee: sdk_test once assumed a cut-off leader had NOT yet stepped down.
- Write-RepoFile leaves NO trailing newline; edits that match the end of a file must not assume one.
- Timing-sensitive tests must stamp "last contact" AFTER durable writes (slow CI disks caused a real failure).
- cargo test stops at the first failing binary, so CI uses --no-fail-fast.
- A node added later must have its QUORUM_PEERS list CURRENT members (it replies to the leader through them). Until a node has
  a snapshot its QUORUM_PEERS must not change between restarts (it is the base the log's config entries build on); a snapshot's
  membership replaces it.
- Persistence::open now errors on a log that does not start at 1 (or at snapshot+1) or has gaps; a damaged snapshot stops startup.
- A removed node that was partitioned at removal time never learns it was removed (the leader stops sending once the removal
  commits); it is harmless (non-member votes are refused) but stays stale.
- Shell checks of acknowledgements must require "applied":true: a not-leader redirect is HTTP 200 with is_leader:false, and a dead connection is an empty body.
- Wire format changes (new RPC fields) need all nodes rebuilt together; WAL/command encodings only append variants.

- A mutation harness that is killed mid-run leaves the mutated file in place: always diff the tree against a backup afterwards.
- `pkill -f`/`pgrep -f` match the calling shell's own command line (it killed the shell once, and once reported a finished job as running): use `pkill -x node` or look in /proc.
- Never point two git worktrees at one CARGO_TARGET_DIR: the two builds of the same crate contaminated each other (spurious E0560).
- A laptop with an HDD and an SSD: keep the repo's data directory and CARGO_TARGET_DIR on the SSD (C:). Run test clusters with
  QUORUM_STORAGE_DIR under %TEMP%. Measure first: a 4 KB write+flush loop shows the disk in seconds (25 ms HDD vs 2 ms SSD here).
- `sh` (dash) executes the commands it has already parsed BEFORE reporting a later syntax error: a failed multi-line script can have
  half-run (it applied a mutation once). Check the state after a syntax error; `time (...)` is not valid in dash.
- Cluster tests fail in bulk under parallel load on the user's 4-core Windows laptop (13 failures, mostly "is_leader:false" from a node just
  waited on as leader, in api_test, backpressure_test, read_index_test, request_lifecycle_test, tls_test) right after a recompile, and pass
  with --test-threads=2 (546/546) and when rerun alone. Defender (MsMpEng) was the top CPU process; not proven to be the cause. Fix:
  `.cargo/config.toml` sets RUST_TEST_THREADS=2 with force=false (an environment variable still overrides). Verified that [env] reaches the
  test harness and that an explicit variable wins (throwaway crate). A failing run right after a rebuild is NOT a regression: rerun first.
- Sandbox disk fills up (252G device, ~18 GB quota): `CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0` (kept
  in a local env script) keeps target/ near 1.5 GB instead of 6+; "No space left on device" shows up as an lld crash. The sandbox also
  resets without warning: commit-sized checkpoints (zips kept outside it) are the only safe copy.
- Sandbox: test binaries linking reqwest need LD_LIBRARY_PATH=<conda env>/lib (exit status 127 = loader error, not a test failure).
  Without it ~28 SDK-linked tests (client lib, sdk_test, behaviour_test) silently did not run in the sandbox: a binary that fails to
  launch prints no `test result` line, so summing those lines still said "0 failed" (sandbox totals were 28 short of the user's Windows
  total for phases 24-24.1: 455 vs 483, which I wrongly put down to Windows-only tests). Always also grep for "process didn't exit
  successfully" and compare the total with the user's;
  `create_file` refuses to overwrite the empty placeholder files (auth.rs, certgen/*): `rm` them first. A mutation harness must count a
  kill only when a test actually FAILED (not any non-zero exit).
- Process-local counters reset on restart; use rate()/increase(). Leader-only per-peer metrics move with leadership.

## Known limitations (roadmap)
With QUORUM_DATA=memory the state must fit in memory, and twice while a snapshot is installed;
a leader that is killed (not stopped) still leaves the others to wait out an election timeout.
The storage directory is locked since Phase 37.
Replacing entries that conflict with a new leader's (Wal::truncate_from) still reads and rewrites the log file on the event loop.
