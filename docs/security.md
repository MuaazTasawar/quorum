# Security

Status: **API authentication (25a) and TLS for the HTTP API (25b) are done.** Mutual TLS between nodes (25c) and a
certificate generator (25d) are still to come. Read "What this does not protect yet" before relying on any of it.

## API authentication

Every request to `/kv/*` and `/admin/*` can be required to carry `Authorization: Bearer <token>`. A token has one
of three roles, each allowed everything the one before it is:

| Role | May do |
|---|---|
| `read` | read keys (`GET /kv/{key}`) |
| `write` | read, write and delete keys (`PUT`, `DELETE /kv/{key}`) |
| `admin` | all of the above, and change the membership (`/admin/members...`) |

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

TLS 1.2 and 1.3 only, HTTP/1.1 only, rustls' default cipher suites. The files are read once at startup. The node refuses
to start, and never falls back to plain HTTP, if only one of the two is set, either is empty, missing or not PEM, or the
key does not belong to the certificate. With API tokens on and TLS off the node logs a warning that tokens cross the
network in clear text.

The certificate must be valid for the name or address clients use: it is checked by the client. A client that does not
trust the issuing CA, or that uses a name the certificate does not list, is refused. A client that speaks plain HTTP to
the port gets no answer. Handshakes cannot be used to hold the node up: they happen off the accept path, at most 256 are
in progress at once (more connections are dropped), and each is abandoned after 10 seconds.

### Making a certificate for trying it out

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
For real use, give each node its own certificate from a CA you keep safe; the certificate generator (25d) will do that.

### Connecting

- `curl --cacert certs/ca.pem https://localhost:8000/health`
- Rust SDK: `QuorumClient::new(nodes).with_tls(Some(&std::fs::read("certs/ca.pem")?))?` (addresses stay `host:port`; the host
  must be one the certificate lists). With `None` the system's trusted roots are used. A client on HTTPS also refuses to
  follow a redirect to plain HTTP.
- Browser/dashboard: `https://localhost:8000/dashboard?nodes=localhost:8000,localhost:8001,localhost:8002`. The page asks the
  other nodes over HTTPS too, so every node must serve a certificate the browser trusts (import `ca.pem` into the Windows
  trusted root store, or accept each site once).
- Prometheus: `scheme: https` and `tls_config: { ca_file: /etc/prometheus/quorum-ca.pem }` in the scrape config.

## What this does not protect yet

- **Without TLS the token travels in the clear.** Anyone who can watch the network between a client and a node can read it
  and use it. Turn TLS on (above) for anything but a trusted network.
- **TLS covers the HTTP API only.** Raft traffic between nodes on `QUORUM_LISTEN_ADDR` is still unencrypted.
- **No certificate reload or expiry warning.** The node reads its certificate once; replace it by restarting the node, and
  note the expiry date yourself: an expired certificate makes every client refuse the node. Clients are not authenticated
  by certificate (that is what the tokens are for).
- **The Windows chaos CLI speaks plain HTTP** and cannot probe a node that has TLS on (Phase 26).
- **The peer port is unauthenticated.** The Raft port (`QUORUM_LISTEN_ADDR`) accepts anyone who can reach it and speaks the
  protocol, and does not encrypt. Keep it on a private network or behind a firewall until mutual TLS (25c).
- **No lockout, rate limit or token expiry.** A caller can try tokens as fast as the node answers; a 64-hex-character token
  makes guessing hopeless, which is why short ones are refused.
- **No per-key permissions and no audit log.** Roles apply to the whole keyspace. Counts of refusals are in the metrics; who
  made them is not recorded.
- **Tokens are not logged anywhere**, but anyone who can read the token file or the node's environment can read them.
