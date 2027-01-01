# Rust client library

`QuorumClient` hides leader discovery and retries.

```rust
use client::{ClientConfig, Committed, QuorumClient, Transaction};
use std::collections::HashMap;
use std::time::Duration;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let nodes = HashMap::from([
        (1, "127.0.0.1:18001".to_string()),
        (2, "127.0.0.1:18002".to_string()),
        (3, "127.0.0.1:18003".to_string()),
    ]);

    let db = QuorumClient::with_config(nodes, ClientConfig::default());
    // Optional: .with_token("...")? and .with_tls(Some(ca_pem))?

    db.put("greeting", "hello").await?;
    assert_eq!(db.get("greeting").await?, Some("hello".to_string()));
    db.put_bytes("blob", [0u8, 159, 146, 150]).await?;
    db.delete("greeting").await?;

    // A session makes it safe to ask again when an answer is lost.
    db.open_session().await?;
    // Sets the key only if it does not exist yet; false if it does.
    let first = db.compare_and_set("visits", None, "1").await?;
    println!("first visit: {first}");
    let transfer = Transaction::new()
        .if_absent("receipt-7")
        .put("alice", "90")
        .put("bob", "110")
        .put("receipt-7", "10");
    if let Committed::Conflict { key } = db.commit(transfer).await? {
        println!("nothing was written, because of {key}");
    }
    db.put_expiring("online/ada", "1", Duration::from_secs(30)).await?;
    for entry in db.list("online/").await? {
        println!("{} is online", entry.key);
    }
    println!("members: {:?}", db.members().await?);
    Ok(())
}
```

A runnable tour lives in [`crates/client/examples/smoke.rs`](../crates/client/examples/smoke.rs) (`QUORUM_NODES=1=host:port,... cargo run -p client --example smoke`).

| Behaviour | Detail |
|---|---|
| Sticky leader | The last confirmed leader is tried first |
| Nodes that are gone | A machine without power refuses nothing, it just never answers. If an answer takes long the client asks the node whether it is there, gives it up after 2 s (`unresponsive_after`) and tries it last for 5 s |
| Untrusted hints | A `leader_hint` naming a node not in the client's map is ignored, not followed |
| Retries | `503` busy is retried with exponential backoff and jitter (`initial_backoff` 50 ms, `max_backoff` 2 s, `Retry-After` honoured), up to `max_attempts` (5) |
| Sessions | `open_session()` numbers every later `put`, `delete` and `commit`; a write whose outcome is unknown is then resent and applied once. `ClientError::SessionExpired` if the cluster evicted the session |
| Transactions | `commit` and `compare_and_set`. A check that does not hold is an answer (`Committed::Conflict`, `false`), not an error. Outside a session a transaction with checks is never resent, whatever `retry_unknown_writes` says |
| Listing | `list(prefix)` reads every page, `list_page` one. Read from any node like `get` with `read_from_any_node` |
| Expiry | `put_expiring`, also in a `Transaction`. A time to live the server would refuse is `ClientError::InvalidTtl` and nothing is sent |
| Unknown outcomes | Without a session, a write whose outcome is unknown is **not** replayed (it could overwrite a newer write) and returns `ClientError::OutcomeUnknown`; `retry_unknown_writes: true` opts in. Running out of retries after a possibly applied copy is still `OutcomeUnknown`, never "nothing applied" |
| Reads | Go to the leader. `read_from_any_node: true` spreads them over all nodes (started with `QUORUM_FOLLOWER_READS=true`); a node that does not answer one is left out for 5 s and the read goes to the leader |
| Keys | Validated with the server's own rules and percent-encoded |
| Values | Bytes end to end; `get()` on non-UTF-8 data returns `ClientError::NotUtf8`, never a lossy string |
| Auth / TLS | `with_token` (redacted in `Debug`), `with_tls` (HTTPS only, optional private CA) |
| Timeout | 5 s per HTTP request (`request_timeout`) |
