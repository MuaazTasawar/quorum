use anyhow::Context;
use node::{
    cluster::{Cluster, PeerConnector},
    config::{
        auth_from_env, parse_max_value_bytes, peer_tls_from_env, request_timeout_from_env,
        session_timeout_from_env, tls_from_env, tls_reload_from_env, NodeConfig,
    },
    metrics_api, network,
};
use std::collections::HashMap;
use storage::Persistence;
use tokio::sync::mpsc;
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // `node` alone runs a node; anything after it is a command that does its work and ends.
    if let Some(command) = node::commands::parse(std::env::args_os().skip(1))? {
        return node::commands::run(command);
    }
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env().add_directive("info".parse()?))
        .json()
        .init();

    // First, so that a request to stop during a long recovery is not missed.
    let mut stop = node::shutdown::StopSignal::new()?;
    let config = NodeConfig::from_env()?;
    tracing::info!(
        node_id = config.id,
        read_mode = ?config.read_mode,
        join = config.join,
        "starting quorum node"
    );

    if matches!(config.data, storage::DataMode::Disk(_)) {
        storage::allocator::prefer_little_memory();
    }

    // Recovers the log AND the hard state (current_term / voted_for) from disk.
    // A node that restarts without its vote could vote twice in one term, so a
    // corrupt hard-state file stops startup here instead of silently resetting.
    let recovered = Persistence::open_with(&config.storage_dir, config.data)?;
    tracing::info!(
        term = recovered.hard_state.current_term,
        voted_for = ?recovered.hard_state.voted_for,
        recovered_entries = recovered.entries.len(),
        data_on_disk = recovered.state.is_on_disk(),
        cluster_version = recovered.state.cluster_version(),
        supported_cluster_version = storage::CLUSTER_VERSION,
        max_cluster_version = config.max_cluster_version,
        "recovered state from disk"
    );
    if recovered.discarded_wal_bytes > 0 {
        // The previous run died part-way through writing a log entry. That write
        // never finished, so nothing acknowledged was lost; the partial tail was cut off.
        tracing::warn!(
            discarded_bytes = recovered.discarded_wal_bytes,
            "dropped an unfinished write from the end of the log left by a crash"
        );
    }

    tracing::info!(
        channel_capacity = config.limits.channel_capacity,
        max_batch = config.limits.max_batch,
        "queue limits"
    );
    let (inbox_tx, inbox_rx) = mpsc::channel(config.limits.channel_capacity);

    // Read before any connection is made: unusable peer TLS settings stop the node here, it never
    // falls back to talking to its peers in the clear.
    let tls_reload = tls_reload_from_env()?;
    let mut certificate_watches = Vec::new();
    let peer_tls = peer_tls_from_env(config.id)?.map(|settings| {
        certificate_watches.push(settings.watch);
        settings.tls
    });
    if let Some(tls) = &peer_tls {
        tracing::info!(
            valid_until = %tls.valid_until().map_or_else(|e| e, |until| until.text),
            "mutual TLS is on for the Raft peer port"
        );
    } else {
        tracing::warn!(
            "the Raft peer port is plain TCP: anyone who can reach it can read the replicated log \
             and speak to this node as a peer (set QUORUM_PEER_TLS_CA_FILE, \
             QUORUM_PEER_TLS_CERT_FILE and QUORUM_PEER_TLS_KEY_FILE)"
        );
    }

    // How this node dials a peer. Used now for the configured peers, and by the
    // cluster later for any member it learns about from the log.
    let connector: PeerConnector = {
        let hello = config.hello();
        let inbox_tx = inbox_tx.clone();
        let capacity = config.limits.channel_capacity;
        let peer_tls = peer_tls.clone();
        Box::new(move |peer_id, addr| {
            network::spawn_outbound(
                hello.clone(),
                peer_id,
                addr.to_string(),
                inbox_tx.clone(),
                capacity,
                peer_tls.clone(),
            )
        })
    };

    let mut peer_outboxes = HashMap::new();
    for (&peer_id, addr) in &config.peers {
        peer_outboxes.insert(peer_id, connector(peer_id, addr));
    }

    let listener = tokio::net::TcpListener::bind(&config.listen_addr)
        .await
        .with_context(|| {
            format!(
                "QUORUM_LISTEN_ADDR: cannot listen on {}",
                config.listen_addr
            )
        })?;
    tokio::spawn(network::run_accept_loop(listener, inbox_tx, peer_tls));

    let metrics_addr = config.metrics_addr.clone();
    let request_timeout = request_timeout_from_env()?;
    tracing::info!(
        timeout_ms = request_timeout.as_millis() as u64,
        "request timeout"
    );
    tracing::info!(
        election_timeout_min_ms = config.election_timeout.min.as_millis() as u64,
        election_timeout_max_ms = config.election_timeout.max.as_millis() as u64,
        heartbeat_ms = config.election_timeout.heartbeat_interval().as_millis() as u64,
        "election timing"
    );
    let (cluster, handle) = Cluster::new(config, recovered, peer_outboxes, inbox_rx, connector);

    let max_value_bytes =
        parse_max_value_bytes(std::env::var("QUORUM_MAX_VALUE_BYTES").ok().as_deref())?;
    tracing::info!(max_value_bytes, "largest accepted value");
    // Read before the node starts serving, so a mistake in the token settings stops it here.
    let auth = auth_from_env()?;
    if auth.enabled() {
        let [read, write, admin] = auth.role_counts();
        tracing::info!(
            read_tokens = read,
            write_tokens = write,
            admin_tokens = admin,
            protect_observability = auth.protects_observability(),
            "API authentication is on"
        );
    } else {
        tracing::warn!(
            "API authentication is OFF: anyone who can reach this node's HTTP port can read, \
             write and reconfigure it (set QUORUM_TOKENS_FILE to turn it on)"
        );
    }
    // Also read before serving: a certificate or key that cannot be used stops the node here, it
    // never falls back to plain HTTP.
    let tls = tls_from_env()?.map(|settings| {
        tracing::info!(
            valid_until = %settings.valid_until,
            "HTTPS is on for the HTTP API (TLS 1.2 and 1.3, HTTP/1.1)"
        );
        certificate_watches.push(settings.watch);
        settings.tls
    });
    match (&tls, auth.enabled()) {
        (Some(_), _) => {}
        (None, true) => tracing::warn!(
            "API tokens are on but the HTTP API is plain HTTP: tokens and data cross the network \
             in clear text (set QUORUM_TLS_CERT_FILE and QUORUM_TLS_KEY_FILE)"
        ),
        (None, false) => {}
    }
    // Taken before the watches are handed over: reported even when the files are not watched.
    let certificates = certificate_watches.iter().map(|w| w.status()).collect();
    match tls_reload {
        Some(every) if !certificate_watches.is_empty() => {
            tracing::info!(
                every_secs = every.as_secs(),
                "TLS files are read again when they change"
            );
            node::tls_reload::spawn(certificate_watches, every);
        }
        Some(_) => {}
        None if !certificate_watches.is_empty() => {
            tracing::info!("TLS files are read only at startup (QUORUM_TLS_RELOAD_SECS=0)")
        }
        None => {}
    }
    let session_timeout = session_timeout_from_env()?;
    match session_timeout {
        Some(limit) => tracing::info!(
            idle_limit_secs = limit.as_secs(),
            "client sessions unused for longer than this are closed (every node must run a \
             version that knows timed sessions)"
        ),
        None => tracing::info!("client sessions have no idle limit"),
    }
    let app_state = metrics_api::AppState::from_handle(handle, request_timeout)
        .with_session_timeout(session_timeout)
        .with_max_value_bytes(max_value_bytes)
        .with_auth(auth)
        .with_certificates(certificates);
    let router = metrics_api::router(app_state);
    // A node that cannot be reached by its clients must not look as if it ran.
    let listener = tokio::net::TcpListener::bind(&metrics_addr)
        .await
        .with_context(|| format!("QUORUM_METRICS_ADDR: cannot listen on {metrics_addr}"))?;
    let (stop_api, api_stops) = tokio::sync::oneshot::channel::<()>();
    let api = tokio::spawn(async move {
        // Also when the sender is dropped, however the node comes to its end.
        let stopped = async move {
            let _ = api_stops.await;
        };
        tracing::info!(%metrics_addr, "metrics API listening");
        let served = match tls {
            Some(config) => {
                match node::tls::TlsListener::new(
                    listener,
                    config,
                    node::tls::DEFAULT_HANDSHAKE_TIMEOUT,
                ) {
                    Ok(listener) => {
                        axum::serve(listener, router)
                            .with_graceful_shutdown(stopped)
                            .await
                    }
                    Err(e) => Err(e),
                }
            }
            None => {
                let listener = axum::serve::ListenerExt::tap_io(listener, |tcp| {
                    node::connections::prepare(tcp);
                });
                axum::serve(listener, router)
                    .with_graceful_shutdown(stopped)
                    .await
            }
        };
        if let Err(e) = served {
            tracing::error!(error = %e, "metrics API server error");
        }
    });

    // A leader hands leadership over before this returns (at most an election timeout); the
    // cluster is let go between two steps, never inside one.
    cluster
        .run_until(async move {
            let signal = stop.received().await;
            tracing::info!(signal, "asked to stop");
        })
        .await;
    // Every request still waiting on the cluster has its answer now; let them reach the clients,
    // but do not wait for connections that have no reason to end.
    let _ = stop_api.send(());
    let _ = tokio::time::timeout(node::shutdown::ANSWER_TIME, api).await;
    tracing::info!("stopped");
    Ok(())
}
