# HTTP API

Everything a node answers over HTTP. For Rust there is the [client library](client.md).

Every node serves the same API on `QUORUM_METRICS_ADDR` (default `:8000`; `18001`–`18005` on the host in Docker Compose).

| Method | Path | Role needed* | Description |
|---|---|---|---|
| `GET` | `/kv/{key}` | read | Read a value (linearizable by default) |
| `GET` | `/kv?prefix=user/` | read | List keys by prefix, in order, a page at a time |
| `PUT` | `/kv/{key}` | write | Write a value. Replicated, committed, then applied before the response |
| `DELETE` | `/kv/{key}` | write | Delete. Same commit path as `PUT` |
| `POST` | `/transactions` | write | Several writes that take effect together, if every check holds |
| `POST` | `/sessions` | write | Open a client session for exactly-once writes: `{"client_id": 42, ...}` |
| `POST` | `/admin/members` | admin | Add a node: `{"id": 4, "addr": "host:7000"}` |
| `DELETE` | `/admin/members/{id}` | admin | Remove a node |
| `GET` | `/admin/backup` | admin | Download a backup of everything (from the leader) |
| `GET` | `/health` | open** | This node's state as JSON |
| `GET` | `/metrics` | open** | Prometheus text format |
| `GET` | `/ws` | open** | WebSocket: the `/health` document pushed on every change |
| `GET` | `/dashboard` | open | Live cluster view in the browser |

\* Only when API tokens are configured (`QUORUM_TOKENS_FILE`). \*\* Protected too with `QUORUM_AUTH_PROTECT_OBSERVABILITY=true`.

## Keys and values

- **Keys**: non-empty, at most 512 bytes, no control characters, not `.` or `..`. Percent-encode them in the URL. A bad key is `400`.
- **Values** are binary-safe, at most `QUORUM_MAX_VALUE_BYTES` (1 MiB default, 16 MiB max; larger is `413`, nothing logged).
  - `PUT` with `Content-Type: application/octet-stream`: the body is the value.
  - `PUT` with `Content-Type: application/json`: `{"value": "text"}` or `{"value_b64": "..."}` (exactly one).
  - `GET` returns JSON `{is_leader, answered, found, value, value_b64, leader_hint}`; `answered` is `true` whenever there is an answer, from the leader or (with `QUORUM_FOLLOWER_READS`) a follower, whose answers also carry the header `Quorum-Answered-By: follower`; `value` is `null` when the bytes are not UTF-8, `value_b64` is always exact. Send `Accept: application/octet-stream` to get the raw bytes.

## Listing keys

`GET /kv` lists keys in byte order. Every part of the query may be left out:

| Query | Meaning |
|---|---|
| `prefix=user/` | Only keys that start with this |
| `limit=100` | At most this many keys: 100 if left out, 1000 at most |
| `after=user/42` | Only keys after this one: the `next` of the page before |
| `values=false` | Keys only |

```json
{ "is_leader": true, "answered": true, "leader_hint": null, "next": "user/2",
  "keys": [ { "key": "user/1", "value": "ada", "value_b64": "YWRh" },
            { "key": "user/2", "value": "bob", "value_b64": "Ym9i", "expires_at_ms": 1767225600000 } ] }
```

`next` is `null` on the last page. A page also ends once it holds about 1 MiB, so it can be shorter than `limit`; only
`next` says whether there is more. A listing is as current as a read of one key and is answered by followers too
(`QUORUM_FOLLOWER_READS`). **A page is one moment**: a transaction shows in it as a whole or not at all. Writes may come
between two pages.

## Keys that expire

A `PUT` with the header `Quorum-Ttl-Ms: 30000`, or a write in a transaction with `"ttl_ms": 30000`, makes a key that is
deleted by itself after that time (1 second to 10 years). The last write decides: a new time to live starts again, a
write without one keeps the key for good. With a check that the key does not exist this makes a lock that frees itself
when its holder dies.

The leader's clock decides when the time has come, and the leader then logs an entry that removes the key. So a key goes
at the same place in the log on every node, whatever their clocks say, and no two reads disagree about it. What follows:

- A key goes a little late, normally within a heartbeat and a round trip, and later while the cluster has no leader.
- After a change of leader the time is off by as much as the two leaders' clocks differ. Keep the clocks in step (NTP), and
  do not let anything rest on a key being there until the last moment: a holder of a lock should stop well before.
- One entry removes at most 1000 keys, so many that expire at once do not stop the node.
- A restored backup holds the keys it had, and those whose time has passed go at once.

`quorum_keys`, `quorum_keys_expiring` and `quorum_keys_expired_total` are in `/metrics`. **Write the first key with a time
to live only once every node runs a version that knows them.** An older node stops when it meets one.

## Transactions (compare-and-set, several keys at once)

`POST /transactions` takes checks and writes. If every check holds, all the writes are made; otherwise none is:

```json
{ "checks": [ { "key": "alice", "value": "100" }, { "key": "bob", "value": "20" }, { "key": "receipt-7", "exists": false } ],
  "writes": [ { "key": "alice", "value": "90" }, { "key": "bob", "value": "30" }, { "key": "receipt-7", "value": "10" } ] }
```

- A **check** gives a key and one of `value` / `value_b64` (it holds exactly this) and `exists` (`true` or `false`). `checks` may be left out.
- A **write** gives a key and one of `value` / `value_b64` and `"delete": true`. Each key can be written once. With a value it may have a `ttl_ms`, see [Keys that expire](#keys-that-expire).
- Compare-and-set is one check and one write of the same key.
- When a check fails the answer is `409` with `failed_check` (its position, from 0) and `key`. Read the keys again and decide anew.
- At most 128 checks and writes together, and `QUORUM_MAX_VALUE_BYTES` for all keys and values together, compared ones included.

A transaction is one log entry, applied in one step. Its checks are made at its place in the log, so every node decides the
same and no other write comes between a check and the writes. No read ever sees some of the writes without the others.
Reading several keys takes several requests, unless they share a prefix and fit in one page, and a transaction may be made
between two of them: check every key the decision rests on. A check compares values, so it does not notice one that changed and changed back; where that matters,
keep a counter in the value.

**Use a session for transactions with checks.** If the answer is lost outside one, sending the transaction again can say
`409` although the first copy went through: its own writes are what the check met. In a session the cluster remembers what
it decided, and a second copy gets the first answer, also when that was `409` and the check would hold by now.

**Send the first transaction only once every node runs a version that knows them.** An older node stops when it meets one.

## Client sessions (exactly-once writes)

A write whose answer is lost (a timeout, a leader that crashed) may or may not have been applied. Sending it again
blindly can put an old value back on top of a newer one. Client sessions (Raft dissertation §6.3) make the retry safe:

1. `POST /sessions` opens a session; its `client_id` is the log index of the entry that opened it, so every node agrees on it.
2. Each `PUT`, `DELETE` and transaction carries three headers: `Quorum-Client-Id`, `Quorum-Seq` (1, 2, 3, ... per write; a retry
   sends the **same** number), and `Quorum-First-Unanswered` (the lowest number the client still has no answer for,
   so the cluster can forget everything below it).
3. A copy of a write that was already applied answers `200` with `"applied": true, "duplicate": true` and changes nothing.

The session table is part of the replicated state machine: it is decided identically on every node, survives a change of
leader, and travels in snapshots. Writes from one session may be
in flight together and commit in any order. The cluster keeps at most 50,000 sessions (the least recently used is
evicted; a write in an evicted session is `410`) and at most 4,096 unacknowledged writes per session (`429`).

**Idle sessions** are closed after `QUORUM_SESSION_TIMEOUT_SECS` without a write (off by default; 60 s to 30 days). The
node that accepts a session request stamps it with its clock and that limit before it goes into the log (a `Timed`
entry), and the state machine keeps a clock that is the latest stamp it has applied. A session is closed when that clock
is more than the limit past the session's last use; the check runs at most once per second of log time. So time comes
from the log, never from the applying node's clock: every node closes the same sessions at the same entry, a restart or a
snapshot changes nothing, and a new leader whose clock is behind cannot move the clock back. A write in a closed session
is `410`, like one in an evicted session, and the SDK reports `ClientError::SessionExpired`. Sessions from before this
existed start counting their idle time at the first stamped entry. `quorum_client_sessions` and
`quorum_client_sessions_expired_total` are in `/metrics`.

**Turn it on only once every node runs a version that knows `Timed` entries.** An older node cannot read one and would
skip it, so its data would no longer match the others'. A leader's clock that jumps far ahead closes every session idle
for longer than the limit from that jumped time; the limit is the margin.

## Response shapes

```json
// GET /kv/demo on the leader
{ "is_leader": true,  "answered": true,  "found": true,  "value": "quorum-works", "value_b64": "cXVvcnVtLXdvcmtz", "leader_hint": null }
// GET /kv/demo on a follower
{ "is_leader": false, "answered": false, "found": false, "value": null, "value_b64": null, "leader_hint": 5 }
// PUT / DELETE
{ "is_leader": true,  "applied": true,  "leader_hint": null }
{ "is_leader": true,  "applied": true,  "leader_hint": null, "duplicate": true }   // a retried session write
// POST /transactions with a check that does not hold (409)
{ "error": "the check on key \"bob\" did not hold; nothing was written", "outcome_unknown": false,
  "is_leader": true,  "applied": false, "failed_check": 1, "key": "bob" }
// POST /sessions
{ "is_leader": true,  "applied": true,  "leader_hint": null, "client_id": 42 }
{ "is_leader": false, "applied": false, "leader_hint": 5 }
```

Always check `is_leader` first (for a read, `answered`): a follower answers `200` with a redirect hint, not an error.

`GET /health` (abridged):

```json
{
  "node_id": 3, "role": "Leader", "current_term": 4,
  "commit_index": 17, "last_applied": 17, "log_len": 17, "leader_hint": 3,
  "members": [1, 2, 3], "learners": [],
  "snapshot_index": 0, "log_base": 0, "snapshots_taken": 0, "snapshots_installed": 0,
  "elections_started": 1, "leader_elections_won": 1, "leadership_lost": 0,
  "wal_syncs": 12, "dropped_messages": 0,
  "peers": [ { "id": 1, "match_index": 17, "next_index": 18, "...": "..." } ]
}
```

## Status codes

| Code | When | `outcome_unknown` |
|---|---|---|
| `200` | Success, including "not the leader" redirects | – |
| `400` | Bad key, malformed body, or incomplete session headers | – |
| `401` / `403` | Missing or wrong token / role too low | – |
| `409` | A check of a transaction did not hold, nothing written; membership change refused (another in flight, unknown node, ...), nothing logged; or a backup is already being taken | – |
| `413` | Value, or all keys and values of a transaction together, larger than `QUORUM_MAX_VALUE_BYTES` | – |
| `410` | Session write naming a session the cluster does not have (never opened, or closed for being idle or to make room); nothing applied | – |
| `415` | `PUT` or transaction with an unsupported `Content-Type` | – |
| `421` | Raw (`application/octet-stream`) read, or a backup, asked of a follower | – |
| `429` | The session holds 4,096 unacknowledged writes; nothing applied | – |
| `500` | A backup could not be written, for example because the disk is full; the node carries on | – |
| `503` | Overloaded (`Retry-After` set) or new leader not ready | `false` |
| `503` | Leadership lost, or the node stopped, while the write was pending | `true` |
| `504` | Deadline passed | `true` for writes, `false` for reads |

## Examples

<details open>
<summary><b>curl</b></summary>

```bash
# who is the leader?
for p in 18001 18002 18003 18004 18005; do curl -s localhost:$p/health | jq -c '{node_id,role,current_term}'; done

curl -s -X PUT localhost:18005/kv/demo -H 'content-type: application/json' -d '{"value":"quorum-works"}'
curl -s localhost:18005/kv/demo
curl -s -X PUT localhost:18005/kv/blob --data-binary @photo.jpg -H 'content-type: application/octet-stream'
curl -s localhost:18005/kv/blob -H 'accept: application/octet-stream' -o copy.jpg
curl -s -X DELETE localhost:18005/kv/demo
# the first ten keys that start with "d"
curl -s 'localhost:18005/kv?prefix=d&limit=10'
# a key that is gone after a minute
curl -s -X PUT localhost:18005/kv/session-1 --data 'x' -H 'content-type: application/octet-stream' -H 'quorum-ttl-ms: 60000'
# take a lock for 30 seconds, if nobody holds it
curl -s -X POST localhost:18005/transactions -H 'content-type: application/json' \
  -d '{"checks":[{"key":"lock","exists":false}],"writes":[{"key":"lock","value":"me","ttl_ms":30000}]}'
```

</details>

<details>
<summary><b>PowerShell</b></summary>

```powershell
Invoke-RestMethod http://localhost:18001/health

Invoke-RestMethod -Method Put -Uri "http://localhost:18005/kv/demo" `
  -ContentType "application/json" -Body '{"value":"quorum-works"}'

Invoke-RestMethod http://localhost:18005/kv/demo
```

</details>
