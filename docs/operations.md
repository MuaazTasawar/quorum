# Running Quorum

How to set up a cluster on real machines, keep an eye on it, and get it out of trouble. To try Quorum on one computer see
[local-clusters.md](local-clusters.md).

- [Plan](#plan) · [Install](#install) · [Set up a cluster](#set-up-a-cluster) · [Is it healthy?](#is-it-healthy)
- [Restart a node](#restart-a-node) · [Replace a node](#replace-a-node) · [Add or remove a node](#add-or-remove-a-node) ·
  [Upgrade](#upgrade) · [Renew certificates](#renew-certificates) · [Back up](#back-up)
- [When something is wrong](#when-something-is-wrong)

## Plan

**How many nodes.** Writes need more than half of them. An even number tolerates no more than the odd one below it.

| Nodes | May be down at once |
|---:|---:|
| 1 | 0 (for development) |
| 3 | 1 |
| 5 | 2 |

Spread them over as many machines, and if you can data centres, as there are nodes: with three data centres, losing one
never stops the cluster. Every write travels to another node and back, so keep them within a few milliseconds of each other.

**The machine.** Tried at length: 2 vCPUs, 4 GB of memory, Ubuntu 24.04, a network disk that stores 4 KB safely in 3 ms.
That gave about 5,000 writes a second with 64 clients; see [benchmarks.md](benchmarks.md).

- **Disk speed decides how fast writes are**, because each one is flushed on more than half of the nodes before it is
  acknowledged. Use an SSD, and do not share it with something busy.
- **Disk room**: with `QUORUM_DATA=memory` about three times the data, for the newest snapshot, the next one and a backup,
  plus the log. With `QUORUM_DATA=disk` about three times as well: the data file is about twice the data, and a backup or a
  transfer to another node takes one more copy. Never let it fill up: a node that cannot write its log stops.
- **Memory**: with `QUORUM_DATA=memory` all keys and values must fit twice. With `disk`, a few hundred megabytes and
  `QUORUM_DISK_CACHE_BYTES`.
- **Clocks**: keep them synchronised (NTP). Keys that expire follow the leader's clock; nothing else depends on it.

**Ports.**

| Port | Who must reach it |
|---|---|
| 7000 (`QUORUM_LISTEN_ADDR`) | The other nodes, and nobody else |
| 8000 (`QUORUM_METRICS_ADDR`) | Clients, Prometheus, and you |

## Install

Download the package for your system from the [releases](https://github.com/MuaazTasawar/quorum/releases), with
`SHA256SUMS` beside it:

```bash
sha256sum --check --ignore-missing SHA256SUMS
tar xzf quorum-1.0.0-linux-x86_64.tar.gz
sudo install quorum-1.0.0-linux-x86_64/quorum-* /usr/local/bin/
quorum-node --version
```

The Linux programs need glibc 2.35 or newer (Ubuntu 22.04, Debian 12 and later). `quorum-node` and `quorum-certgen` need
nothing else; `quorum-chaos` and `quorum-bench` use the system's OpenSSL 3. Linux is where Quorum has been run for long
and under faults. It is tested on Windows and the packages are tried on Windows and macOS, but nobody has run a cluster
there for days.

To build it yourself: `cargo build --release --locked`. The programs are then `target/release/node`, `certgen`, `chaos` and
`bench`.

## Set up a cluster

Three Linux machines, here `10.0.0.1` to `10.0.0.3`, with HTTPS, tokens and encrypted traffic between the nodes.

**1. Make certificates and tokens**, on your own computer:

```bash
quorum-certgen ca --out certs
quorum-certgen node --id 1 --ca-dir certs --ip 10.0.0.1
quorum-certgen node --id 2 --ca-dir certs --ip 10.0.0.2
quorum-certgen node --id 3 --ca-dir certs --ip 10.0.0.3
for role in read write admin; do echo "$role $(openssl rand -hex 32)"; done > tokens
```

Use `--dns` for names. **Keep `certs/ca.key` off the nodes** and somewhere safe: whoever has it can pass for any node, and
you need it for the next certificate. More in [security.md](security.md).

**2. On every node**, here node 1, create a user and put the files in place: `ca.pem`, the node's own `node1.pem` and
`node1.key`, and `tokens`, which is the same everywhere.

```bash
sudo useradd --system --no-create-home --shell /usr/sbin/nologin quorum
sudo mkdir -p /etc/quorum
sudo install -m 644 ca.pem /etc/quorum/ca.pem
sudo install -m 644 node1.pem /etc/quorum/node.pem
sudo install -m 600 -o quorum node1.key /etc/quorum/node.key
sudo install -m 600 -o quorum tokens /etc/quorum/tokens
```

**3. The settings**, in `/etc/quorum/env`. `QUORUM_NODE_ID` is the node's own number and never changes;
`QUORUM_PEERS` lists the **other** nodes, by their port 7000.

```ini
QUORUM_NODE_ID=1
QUORUM_PEERS=2=10.0.0.2:7000,3=10.0.0.3:7000
QUORUM_STORAGE_DIR=/var/lib/quorum
QUORUM_TOKENS_FILE=/etc/quorum/tokens
QUORUM_TLS_CERT_FILE=/etc/quorum/node.pem
QUORUM_TLS_KEY_FILE=/etc/quorum/node.key
QUORUM_PEER_TLS_CA_FILE=/etc/quorum/ca.pem
QUORUM_PEER_TLS_CERT_FILE=/etc/quorum/node.pem
QUORUM_PEER_TLS_KEY_FILE=/etc/quorum/node.key
```

Everything else has a default that suits most clusters; [configuration.md](configuration.md) has the whole list. Worth a
thought before you start: `QUORUM_DATA=disk` for more data than fits in memory, and `QUORUM_SESSION_TIMEOUT_SECS` if many
clients come and go.

**4. The service**, in `/etc/systemd/system/quorum.service`:

```ini
[Unit]
Description=Quorum node
After=network-online.target
Wants=network-online.target
StartLimitIntervalSec=0

[Service]
User=quorum
EnvironmentFile=/etc/quorum/env
ExecStart=/usr/local/bin/quorum-node
StateDirectory=quorum
Restart=on-failure
RestartSec=1
LimitNOFILE=65536

[Install]
WantedBy=multi-user.target
```

```bash
sudo systemctl daemon-reload
sudo systemctl enable --now quorum
journalctl -u quorum -o cat -f
```

**5. Try it**, from any machine that has `ca.pem` and the tokens:

```bash
export QUORUM_TOKEN=...   # the admin token
ask() { curl --fail-with-body -sS --cacert certs/ca.pem -H "Authorization: Bearer $QUORUM_TOKEN" "$@"; echo; }

ask https://10.0.0.1:8000/health
ask -X PUT https://10.0.0.1:8000/kv/hello -H 'content-type: application/json' -d '{"value":"world"}'
ask https://10.0.0.1:8000/kv/hello
```

A node that is not the leader answers `"is_leader": false` and names the leader in `leader_hint`: send the write there.
The [Rust client](client.md) does that by itself. The commands below use the same `ask`.

**6. Before you rely on it**: set up [alerts](observability.md#alert-rules) and [backups](backup.md), and restore one
backup to see that you can.

## Is it healthy?

- **The dashboard**: `https://10.0.0.1:8000/dashboard?nodes=10.0.0.1:8000,10.0.0.2:8000,10.0.0.3:8000`. Your browser has to
  trust `ca.pem`.
- **On the command line**, with a file that lists the nodes:

  ```json
  { "backend": "local", "nodes": [ { "id": 1, "api": "10.0.0.1:8000", "raft_port": 7000 },
                                   { "id": 2, "api": "10.0.0.2:8000", "raft_port": 7000 },
                                   { "id": 3, "api": "10.0.0.3:8000", "raft_port": 7000 } ] }
  ```

  `quorum-chaos --cluster cluster.json status --https --ca certs/ca.pem` shows all of them and ends with a verdict, for
  example `ok: node 1 leads term 4`, or how many more nodes the cluster can lose. (The other commands of `quorum-chaos` break
  things on purpose.)
- **Prometheus**: every node has `/metrics`. [observability.md](observability.md) explains them and has alert rules to copy.

What `/health` should show: exactly one node with `"role": "Leader"`, the same `current_term` and `members` everywhere, and
`last_applied` close together.

## Restart a node

```bash
sudo systemctl restart quorum
```

One at a time, and wait until its `last_applied` is close to that of the others before the next one. A leader that is
stopped hands over first, so writes pause for well under a second. Settings are read at the start, so this is also how they
are changed.

Never change `QUORUM_NODE_ID` or the storage directory of a node that has data. Leave `QUORUM_PEERS` as it is too, even
after nodes were added or removed: it only describes how the cluster began, and the nodes know the rest from their log.

## Replace a node

For a machine that is lost, a disk that failed, or data that is damaged.

> **Never start a node again under its old number with an empty directory.** It has forgotten what it voted for and what it
> confirmed, and the others still count on both: acknowledged writes can be lost. Give the new node a **new number**.

Node 2 is gone; node 4 on `10.0.0.4` takes its place:

1. **Remove the old one.** Ask the leader:

   ```bash
   ask -X DELETE https://10.0.0.1:8000/admin/members/2
   ```

2. **Prepare the new machine** like the first ones, with a certificate for node 4, an empty storage directory, and:

   ```ini
   QUORUM_NODE_ID=4
   QUORUM_JOIN=true
   QUORUM_PEERS=1=10.0.0.1:7000,3=10.0.0.3:7000
   ```

   Start it. It waits to be added. `QUORUM_JOIN` stays in its settings.

3. **Add it**, again through the leader:

   ```bash
   ask -X POST https://10.0.0.1:8000/admin/members -H 'content-type: application/json' \
     -d '{"id":4,"addr":"10.0.0.4:7000"}'
   ```

   The answer comes when it has all the data and counts as a member, which takes as long as copying the data does. The
   cluster goes on working meanwhile.

4. Look at `members` in `/health`, and update what has a list of the nodes: clients, Prometheus, the backup job.

If the old machine ever comes back, do not start its node: delete its data first.

## Add or remove a node

Adding: steps 2 to 4 above. Removing: step 1, then stop the node. One change at a time; a second one gets `409` until the
first is done. Going from three to five, add both: four nodes tolerate no more than three do.

## Upgrade

One node at a time, the leader last, while the cluster goes on working: [upgrading.md](upgrading.md). Take a backup first.

## Renew certificates

Write the new files over the old ones; the nodes notice within ten seconds, no restart needed. Node certificates from
`quorum-certgen` last 825 days, and there are alert rules for the time before they end.

```bash
quorum-certgen node --id 1 --ca-dir certs --ip 10.0.0.1 --force
```

Moving to another CA without stopping: [security.md](security.md#replacing-certificates-without-a-restart).

## Back up

Copies on several nodes do not help against a mistake, or against losing all of them. [backup.md](backup.md) has a script for
a daily job and says how to restore. Keep the backups somewhere else, and try a restore before you need one.

## When something is wrong

### Writes fail

| What you see | What it is | What to do |
|---|---|---|
| No node is `Leader` | Fewer than half of the nodes are up, or they cannot reach each other on port 7000 | Start the missing ones; check the firewall. `RUST_LOG=debug` shows who cannot be reached |
| Every node is `Follower` or `Candidate` from the first start | `QUORUM_PEERS` names the wrong host or port | It needs the port 7000, not 8000 |
| `is_leader: false`, `leader_hint: null` | An election is going on | Try again after a moment; the Rust client does |
| `503` with `Retry-After` | Too many requests at once, or the leader is new | Wait and try again; the Rust client does |
| `503` or `504` with `outcome_unknown: true` | The leader was lost, or time ran out, in the middle of a write | It may have happened or not: read the key. With a [session](api.md#client-sessions-exactly-once-writes) it is safe to send it again |
| Terms keep rising, the leader keeps changing | The disk is slower than the election timeout allows | Compare the p99 of `quorum_wal_append_duration_seconds` with `QUORUM_ELECTION_TIMEOUT_MS`; a faster disk, or a longer timeout on every node |

### A node does not start

It always says why, in its last log line.

| Message | What happened | What to do |
|---|---|---|
| something about a `QUORUM_...` setting | A mistake in the settings. Nothing falls back to a default | Correct it |
| `cannot listen on ...` | Another program uses that port, often a second node | Stop it, or choose another port |
| `No space left on device` | The disk is full | Make room and start it again: everything it acknowledged is there, and it catches up |
| `corrupt WAL: the record at byte N fails its checksum` | The log was damaged on the disk | Check the disk, and [replace the node](#replace-a-node). Do not delete the file and start again |
| `the hard-state file is damaged` | The file with its vote was damaged on the disk | The same |
| `the cluster has moved on to a version this build does not support`, `cannot read a committed command` | An older program on the data of a newer one | Start the newer one; the data is fine |
| `its certificate is not signed by this cluster's CA` (on another node) | A certificate from a different CA | Make one with this cluster's `ca.key` |

### More than half of the nodes are gone for good

What is left cannot go on by itself: nobody can tell whether the lost nodes had acknowledged something that the others never
received. There is no switch to force it. [Restore the newest backup](backup.md#restoring) into a new cluster; what was
written after it is lost. Keep the old data directories until that is done.

### Asking for help

Open an [issue](https://github.com/MuaazTasawar/quorum/issues) with `quorum-node --version`, `/health` of every node, and the
logs around the time it happened. Logs and `/health` contain no keys, values or tokens, but they do contain addresses.
