# Security

Status: **API authentication, TLS for the HTTP API, mutual TLS between nodes and a certificate generator (`certgen`) are
done.** Read "What this does not protect yet" before relying on any of it.

## API authentication

Every request to `/kv/*` and `/admin/*` can be required to carry `Authorization: Bearer <token>`. A token has one
of three roles, each allowed everything the one before it is:

| Role | May do |
|---|---|
| `read` | read and list keys (`GET /kv/{key}`, `GET /kv`) |
| `write` | read, write and delete keys (`PUT`, `DELETE /kv/{key}`, `POST /transactions`) |
| `admin` | all of the above, change the membership (`/admin/members...`), and download everything (`/admin/backup`) |

A route this code does not know about needs `admin`, so a route added in the future is closed until someone decides
otherwise.

### Turning it on

Put the tokens in a file and point `QUORUM_TOKENS_FILE` at it, on every node:

```
# role token        (blank lines and # comments are ignored)
read  3f9c...64 hex characters...
write 8a41...
admin c07d...
```

A token is 16 to 256 printable ASCII characters with no spaces; **generate 32 random bytes as hex (64 characters)**.
Tokens must be unique. The role word comes first. Generating a file on Windows PowerShell (5.1 or 7):

```powershell
function New-Token { $b = New-Object byte[] 32; [Security.Cryptography.RandomNumberGenerator]::Create().GetBytes($b); ($b | ForEach-Object { $_.ToString("x2") }) -join "" }
@("read $(New-Token)", "write $(New-Token)", "admin $(New-Token)") | Set-Content -Encoding ascii tokens.txt
```

or on Linux: `printf 'read %s\nwrite %s\nadmin %s\n' $(openssl rand -hex 32) $(openssl rand -hex 32) $(openssl rand -hex 32) > tokens.txt && chmod 600 tokens.txt`.

Keep the file out of the repository (`tokens.txt`, `*.tokens` and `/secrets/` are git-ignored) and readable only by the
user running the node (the node warns on Linux if other users can read it). In Docker, mount it as a secret or a
read-only volume; do not bake it into an image.

| Setting | Meaning |
|---|---|
| `QUORUM_TOKENS_FILE` | Path to the token file. Unset: authentication is **off** and the node logs a warning. |
| `QUORUM_AUTH_PROTECT_OBSERVABILITY` | `true` also requires a `read` token for `/health`, `/metrics` and `/ws`. Default `false`. |

The node refuses to start, rather than quietly running without protection, if the file is missing, unreadable,
contains no tokens, has a malformed or too-short or repeated token, if `QUORUM_TOKENS_FILE` is set but empty, or if
`QUORUM_AUTH_PROTECT_OBSERVABILITY` is set without a token file.

### What a client sees

| Status | Meaning |
|---|---|
| `401` | No usable token, or one that matches nothing. A missing token and a wrong one get the identical answer. Carries `WWW-Authenticate: Bearer realm="quorum"`. |
| `403` | A valid token whose role is too low. The body names the role needed. |

Both have the usual `{"error": ..., "outcome_unknown": false}` body: a refused request is never applied, so retrying it
unchanged cannot help. The Rust SDK sends a token with `QuorumClient::new(nodes).with_token(token)?` (on every request,
including the `/health` call `members()` makes) and reports a refusal as `ClientError::Rejected { status: 401 | 403, .. }`
without retrying it.

A refused request is turned away before its body is read and before any handler runs. Refusals show up in
`quorum_http_requests_total{route,method,code}` with `code` 401 or 403, like any other response.

### Open by default: `/health`, `/metrics`, `/ws`, `/dashboard`

A Prometheus scrape and the dashboard have no token to send, so these stay open unless `QUORUM_AUTH_PROTECT_OBSERVABILITY`
is `true`. `/dashboard` is a static page with no data in it and is always open. What `/health` and `/metrics` reveal:
roles, terms, log indexes, member ids, peer lag and request counters; never keys or values.

If you protect them:
- Give Prometheus a token: `authorization: { type: Bearer, credentials_file: /etc/prometheus/quorum.token }` in the scrape config (a `read` token is enough).
- The dashboard page still loads but cannot read `/health` from the browser (it has nowhere to put a token), so it will show every node as unreachable. Use Prometheus/Grafana, or leave observability open on a private network.

### Rotating tokens

Tokens are read once, at startup. To rotate: add the new token to the file next to the old one, restart the nodes one
at a time, move clients to the new token, then remove the old one and restart again. A node restart is cheap (it recovers
from its log).

## TLS for the HTTP API

Set both of these, on every node, and the HTTP API (keys, admin, health, metrics, dashboard and the WebSocket stream)
is served over HTTPS instead of HTTP:

| Setting | Meaning |
|---|---|
| `QUORUM_TLS_CERT_FILE` | PEM file with the server certificate first, then any intermediates (a "fullchain" file). |
| `QUORUM_TLS_KEY_FILE` | PEM file with its private key (PKCS#8, PKCS#1 or SEC1), **not** password-protected. |

TLS 1.2 and 1.3 only, HTTP/1.1 only, rustls' default cipher suites. The files are read at startup, and again whenever
they change (see [Replacing certificates without a restart](#replacing-certificates-without-a-restart)). The node refuses
to start, and never falls back to plain HTTP, if only one of the two is set, either is empty, missing or not PEM, or the
key does not belong to the certificate. With API tokens on and TLS off the node logs a warning that tokens cross the
network in clear text.

The certificate must be valid for the name or address clients use: it is checked by the client. A client that does not
trust the issuing CA, or that uses a name the certificate does not list, is refused. A client that speaks plain HTTP to
the port gets no answer. Handshakes cannot be used to hold the node up: they happen off the accept path, at most 256 are
in progress at once (more connections are dropped), and each is abandoned after 10 seconds.

### Making certificates with `certgen`

The workspace's `certgen` tool makes a cluster CA and one certificate per node. Every node certificate works for **both**
the HTTPS API and peer mutual TLS (it carries `serverAuth` and `clientAuth`), and is valid for `nodeN`, `localhost` and
`127.0.0.1`, plus any `--dns` / `--ip` you add:

```powershell
cargo run -p certgen -- cluster --nodes 3 --out certs          # certs/ca.pem, ca.key, node1..3.pem/.key
cargo run -p certgen -- node --id 4 --ca-dir certs --dns db4.internal --ip 10.0.0.4   # a node added later
cargo run -p certgen -- ca --out certs                          # only a CA (then `node` for each node)
```

It prints the settings to use for each node. ECDSA P-256 keys; CA valid 10 years, node certificates 825 days (`--days`).
It never overwrites an existing file without `--force`, refuses a CA key that is not the CA certificate's, and on Linux
writes keys readable by their owner only. `certs/` is git-ignored. Keep `ca.key` off the nodes: only `ca.pem` and each
node's own two files go to that node.

### Making a certificate with openssl instead

`openssl.exe` ships with Git for Windows. This makes a small CA and one server certificate valid for `localhost` and
`127.0.0.1` (add `IP:` / `DNS:` entries for the addresses your clients really use):

```powershell
$env:Path += ";C:\Program Files\Git\usr\bin"
New-Item -ItemType Directory -Force certs | Out-Null
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -keyout certs/ca.key -out certs/ca.pem -days 825 -subj "/CN=Quorum local CA"
openssl req -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -keyout certs/node.key -out certs/node.csr -subj "/CN=quorum-node"
Set-Content -Encoding ascii certs/san.ext "subjectAltName=DNS:localhost,IP:127.0.0.1`nextendedKeyUsage=serverAuth"
openssl x509 -req -in certs/node.csr -CA certs/ca.pem -CAkey certs/ca.key -CAcreateserial -out certs/node.pem -days 365 -extfile certs/san.ext
```

(If `-subj` is rejected because the leading `/` was turned into a path, write it as `//CN=...`.) Then start each node with
`QUORUM_TLS_CERT_FILE=certs/node.pem` and `QUORUM_TLS_KEY_FILE=certs/node.key`. On Linux the same commands work with
`printf 'subjectAltName=DNS:localhost,IP:127.0.0.1\nextendedKeyUsage=serverAuth\n' > certs/san.ext`. `certs/` is git-ignored.
For real use, give each node its own certificate from a CA you keep safe; `certgen` (above) does that.

### Connecting

- `curl --cacert certs/ca.pem https://localhost:8000/health`
- Rust SDK: `QuorumClient::new(nodes).with_tls(Some(&std::fs::read("certs/ca.pem")?))?` (addresses stay `host:port`; the host
  must be one the certificate lists). With `None` the system's trusted roots are used. A client on HTTPS also refuses to
  follow a redirect to plain HTTP.
- Browser/dashboard: `https://localhost:8000/dashboard?nodes=localhost:8000,localhost:8001,localhost:8002`. The page asks the
  other nodes over HTTPS too, so every node must serve a certificate the browser trusts (import `ca.pem` into the Windows
  trusted root store, or accept each site once).
- Prometheus: `scheme: https` and `tls_config: { ca_file: /etc/prometheus/quorum-ca.pem }` in the scrape config.

## Mutual TLS for the peer (Raft) port

Set all three of these, on **every** node, and all Raft traffic between nodes (`QUORUM_LISTEN_ADDR`) is mutual TLS:

| Setting | Meaning |
|---|---|
| `QUORUM_PEER_TLS_CA_FILE` | PEM file with the cluster CA certificate(s). Only certificates this CA signed are accepted from peers. |
| `QUORUM_PEER_TLS_CERT_FILE` | PEM file with this node's certificate first, then any intermediates. |
| `QUORUM_PEER_TLS_KEY_FILE` | PEM file with its private key, **not** password-protected. |

Both ends of every peer connection prove themselves:

- The **dialing** node checks that the node it reached holds a certificate from the cluster CA that is valid for the host
  it dialed: the host part of that peer's `QUORUM_PEERS` entry (or of the address in an `/admin/members` request).
- The **accepting** node requires a certificate from the cluster CA from the dialer. A connection without one, or with one
  from any other CA, is dropped before a single Raft message is read, and the refusal is logged as
  `refused a peer connection`.
- **Each certificate is one node's.** It names its node id as the URI subject alternative name `urn:quorum:node:<id>`.
  The dialer checks that the node it reached is the node it meant to reach (`its certificate is node 3's, not node 2's`
  if, say, `QUORUM_PEERS` gives node 2 the wrong address). The acceptor takes the caller's id from its certificate: a
  `Hello` naming another node is refused (`it says it is node 2 but its certificate is node 3's`). And every node drops
  a message that names another node as its sender (a vote request for another candidate, entries in another leader's
  name), so one member's certificate cannot be used to vote or lead as another.
- At startup a node checks that its own certificate is its own: started with another node's, or with one that names no
  node, it stops with `the peer certificate is node 2's, but this is node 1`.

So each node's certificate is used as both a server and a client certificate. It needs:

- the `serverAuth` **and** `clientAuth` extended key usages,
- every name and address its peers dial it by, as subject alternative names (`DNS:node2` in Docker Compose,
  `IP:10.0.0.12` for a node listed by address), and
- its node id, as `URI:urn:quorum:node:<id>`. certgen adds it. Certificates certgen made before it did (common name
  `quorum-node<id>`, no such URI) are still accepted by that common name, so an existing cluster need not be re-keyed.

TLS 1.2 and 1.3, rustls' default cipher suites, ALPN `quorum-raft/1`. A handshake has 10 seconds to finish. The files are
read at startup and again whenever they change (below); the node refuses to start, and never falls back to plain TCP, if only some of the three are set,
any is empty, missing or not PEM, the CA file holds no certificate, or the key does not belong to the certificate. Without
peer TLS the node logs a warning that the peer port is plain TCP.

**Turning it on is all or nothing for a cluster.** A node with peer TLS cannot talk to one without it. Stop every node,
set the variables on all of them, and start them again (their data is untouched).

**Trust is the CA.** Any holder of a certificate the cluster CA signed is accepted as the node that certificate names.
Whoever holds the CA key can make a certificate for any node id. Use a CA for this cluster alone, keep its key off the
nodes, and do not reuse the HTTPS API's CA for it if that one also signs certificates for other things.

### Making node certificates

`cargo run -p certgen -- cluster --nodes 3 --out certs` (see above) is the easy way. With `openssl`: the same steps as above, with both key usages and one certificate per node (repeat the last three lines for
each node, with its own names):

```powershell
$env:Path += ";C:\Program Files\Git\usr\bin"
New-Item -ItemType Directory -Force certs | Out-Null
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -keyout certs/peer-ca.key -out certs/peer-ca.pem -days 825 -subj "/CN=Quorum peer CA"
openssl req -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -keyout certs/node1.key -out certs/node1.csr -subj "/CN=quorum-node1"
Set-Content -Encoding ascii certs/node1.ext "subjectAltName=DNS:localhost,DNS:node1,IP:127.0.0.1,URI:urn:quorum:node:1`nextendedKeyUsage=serverAuth,clientAuth"
openssl x509 -req -in certs/node1.csr -CA certs/peer-ca.pem -CAkey certs/peer-ca.key -CAcreateserial -out certs/node1.pem -days 365 -extfile certs/node1.ext
```

Then start node 1 with `QUORUM_PEER_TLS_CA_FILE=certs/peer-ca.pem`, `QUORUM_PEER_TLS_CERT_FILE=certs/node1.pem` and
`QUORUM_PEER_TLS_KEY_FILE=certs/node1.key`, and the same for the others.

For the 5-node Docker Compose cluster:

```powershell
cargo run -p certgen -- cluster --nodes 5 --out certs
docker compose -f docker-compose.yml -f docker-compose.tls.yml up -d --build
```

The overlay mounts `ca.pem` and each node's own certificate and key (never `ca.key`) and sets the three settings; the
certificates are valid for the service names `node1`..`node5` the nodes dial each other by.

## Replacing certificates without a restart

Every `QUORUM_TLS_RELOAD_SECS` seconds (default `10`, at most a day, `0` turns it off) each node reads its certificate,
key and CA files again. When their contents changed, it loads them:

- **If they can be used**, they are put in service and the node logs
  `new TLS certificate in use for new connections`, with the new certificate's `valid_until`. For the HTTP API, the next
  connection gets the new certificate; connections already open keep theirs. For the peer port, every peer connection
  made before is closed and made again at once, so each is checked against the new CA file: a certificate the node no
  longer trusts does not keep an old connection open. The Raft traffic resumes within milliseconds; no election follows.
- **If they cannot**, the certificate in use **stays** and the node logs
  `the changed TLS files cannot be used; the certificate in use stays`, with the reason, once for each new set of
  contents. That covers a file caught half written, a key written before its certificate, a file that is not PEM, and, for
  the peer port, another node's certificate. The next complete, matching set is picked up at the following check.

The files are compared by contents, not by date, so it does not matter how they are replaced: overwritten in place (as
certgen does), or written beside and renamed (as most secret stores and Kubernetes do). With Docker bind mounts of single
files, as in `docker-compose.tls.yml`, overwrite in place: a rename on the host leaves the container with the old file.

At startup the node logs when its certificates stop being valid (`valid_until` on the `HTTPS is on` and `mutual TLS is on`
lines). `/metrics` has the same date, and whether the files on disk were refused, for alerts: see
[observability.md](observability.md#alert-rules). Both give the earliest end in the certificate file, because a chain with
an expired intermediate certificate is refused too.

**Renewing a certificate** (same CA): write the new certificate and key over the old ones, for example
`cargo run -p certgen -- node --id 1 --ca-dir certs --force`, and wait for the log line. Nothing else changes.

**Moving the cluster to a new CA**, without stopping it, in two steps. Wait for the log line on every node after each:

1. On every node, make the CA file hold **both** CAs (old, then new: the two PEM files one after the other) and give the
   node a certificate from the new CA. Nodes that already moved and nodes that have not yet still trust each other.
2. On every node, make the CA file hold only the new CA. From here a certificate from the old CA is refused, including on
   connections made before.

`certificate_reload_test.rs` does exactly this with three real node processes, writing to the cluster after each step.

## What this does not protect yet

- **Without TLS the token travels in the clear.** Anyone who can watch the network between a client and a node can read it
  and use it. Turn TLS on (above) for anything but a trusted network.
- **Peer TLS is off unless you turn it on.** Without the `QUORUM_PEER_TLS_*` settings the Raft port accepts anyone who can
  reach it and speaks the protocol, and does not encrypt. Turn it on (above), or keep that port on a private network.
- **An expired certificate stops a node from being reached.** Every client, and every peer, refuses it. The node reports the
  date in `/metrics`, but only an alert rule on it warns anyone (see [observability.md](observability.md#alert-rules)), and
  the CA certificate's own end is not reported. Clients of the HTTP API are not authenticated by certificate (that is what the tokens are
  for).
- **Chaos partitions on one host are partial** (see [testing.md](testing.md#chaos-testing-cli)); the chaos CLI's `status` speaks HTTPS (`--https`, `--ca`) and sends an API token (`--token` / `QUORUM_TOKEN`).
- **A compromised member is still a member.** Its certificate cannot pass for another node, but with it a thief can take
  that node's place: vote and acknowledge as it, and read the log. Revoke it by removing that node from the cluster and
  replacing the CA (see below).
- **No certificate revocation.** A leaked node certificate stays valid until it expires; replacing the CA (and every node
  certificate) is the only way to shut it out. That needs no restart (see
  [above](#replacing-certificates-without-a-restart)), and connections made with the old CA's certificates are closed.
- **Backups are not encrypted.** The file from `/admin/backup` holds every key and value in the clear, as the nodes' own files
  do. Keep it as safe as the nodes (see [backup.md](backup.md)).
- **No lockout, rate limit or token expiry.** A caller can try tokens as fast as the node answers; a 64-hex-character token
  makes guessing hopeless, which is why short ones are refused.
- **No per-key permissions and no audit log.** Roles apply to the whole keyspace. Counts of refusals are in the metrics; who
  made them is not recorded.
- **Tokens are not logged anywhere**, but anyone who can read the token file or the node's environment can read them.
