//! A load generator for a running Quorum cluster: throughput, latency percentiles, and how
//! long a leader failure stalls writes.
//!
//! ```text
//! bench --nodes 1=127.0.0.1:8001,2=127.0.0.1:8002,3=127.0.0.1:8003 --workload write --concurrency 16 --duration 30s
//! bench --nodes ... --workload mixed --read-percent 90
//! bench --nodes ... --kill-after 10s --kill-cmd "docker kill quorum-node{id}"
//! ```
//!
//! It drives the cluster through the client SDK, exactly as an application would: leader
//! discovery, redirects and retries are part of what is measured.

mod parse;
mod stats;

use anyhow::Context;
use clap::{Parser, ValueEnum};
use client::{ClientConfig, ClientError, QuorumClient};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use serde::Deserialize;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

#[derive(Clone, Copy, PartialEq, Eq, ValueEnum, Debug)]
enum Workload {
    /// Writes only.
    Write,
    /// Linearizable reads only (the keys are written once first).
    Read,
    /// Reads and writes, `--read-percent` of them reads.
    Mixed,
}

#[derive(Parser, Debug)]
#[command(
    name = "bench",
    about = "Load generator and failover timer for a Quorum cluster"
)]
struct Cli {
    /// The nodes' HTTP API addresses: 1=host:port,2=host:port,...
    #[arg(long, env = "QUORUM_NODES")]
    nodes: String,
    #[arg(long, value_enum, default_value = "write")]
    workload: Workload,
    /// Share of reads in the mixed workload.
    #[arg(long, default_value_t = 50, value_parser = clap::value_parser!(u8).range(0..=100))]
    read_percent: u8,
    /// Requests in flight at once.
    #[arg(long, default_value_t = 16)]
    concurrency: usize,
    /// How long to measure (30s, 500ms, 2m).
    #[arg(long, default_value = "30s", value_parser = parse::duration)]
    duration: Duration,
    /// Load before measuring starts, not counted.
    #[arg(long, default_value = "3s", value_parser = parse::duration)]
    warmup: Duration,
    /// Bytes per value.
    #[arg(long, default_value_t = 128)]
    value_size: usize,
    /// How many distinct keys the load is spread over.
    #[arg(long, default_value_t = 1000)]
    keys: usize,
    /// Write inside a client session, so writes with an unknown outcome are resent safely.
    #[arg(long)]
    session: bool,
    /// Spread reads over all the nodes (they need QUORUM_FOLLOWER_READS=true).
    #[arg(long)]
    read_from_any_node: bool,
    /// An API token with the write role.
    #[arg(long, env = "QUORUM_TOKEN", hide_env_values = true)]
    token: Option<String>,
    /// Talk HTTPS, trusting this CA certificate (for example certs/ca.pem).
    #[arg(long)]
    ca: Option<String>,
    /// Kill the leader this long into the measured run...
    #[arg(long, value_parser = parse::duration, requires = "kill_cmd")]
    kill_after: Option<Duration>,
    /// ...with this command; `{id}` becomes the leader's node id. For example
    /// "docker kill quorum-node{id}" or "cargo run -p chaos -- kill --node {id}".
    #[arg(long, requires = "kill_after")]
    kill_cmd: Option<String>,
    /// Seed for the choice of keys and operations.
    #[arg(long, default_value_t = 1)]
    seed: u64,
    /// Print the results as JSON.
    #[arg(long)]
    json: bool,
}

/// How one operation ended.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Outcome {
    Ok,
    Unknown,
    Unavailable,
    Other,
}

/// What the workers recorded.
#[derive(Default)]
struct Record {
    write_latency: Vec<Duration>,
    read_latency: Vec<Duration>,
    /// When each successful write finished, measured from the start of the run.
    write_done_at: Vec<Duration>,
    unknown: usize,
    unavailable: usize,
    other: usize,
    first_error: Option<String>,
}

#[derive(Deserialize)]
struct Health {
    role: String,
    current_term: u64,
}

fn main() {
    let cli = Cli::parse();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("a runtime");
    if let Err(error) = runtime.block_on(run(cli)) {
        eprintln!("error: {error:#}");
        std::process::exit(1);
    }
}

async fn run(cli: Cli) -> anyhow::Result<()> {
    let nodes = parse::nodes(&cli.nodes)?;
    if cli.concurrency == 0 || cli.keys == 0 {
        anyhow::bail!("--concurrency and --keys must be at least 1");
    }
    let ca_pem = cli
        .ca
        .as_ref()
        .map(|p| std::fs::read(p).with_context(|| format!("cannot read {p}")))
        .transpose()?;
    let mut client = QuorumClient::with_config(
        nodes.clone(),
        ClientConfig {
            read_from_any_node: cli.read_from_any_node,
            ..ClientConfig::default()
        },
    );
    if let Some(pem) = &ca_pem {
        client = client.with_tls(Some(pem)).context("the CA certificate")?;
    }
    if let Some(token) = &cli.token {
        client = client.with_token(token.clone()).context("the API token")?;
    }
    if cli.session {
        client
            .open_session()
            .await
            .context("opening a client session")?;
    }
    let client = Arc::new(client);
    let value = vec![b'x'; cli.value_size];
    let read_percent = match cli.workload {
        Workload::Write => 0,
        Workload::Read => 100,
        Workload::Mixed => cli.read_percent,
    };

    if read_percent > 0 {
        eprintln!("writing {} keys so reads find values...", cli.keys);
        preload(&client, cli.keys, &value, cli.concurrency).await?;
    }
    if !cli.warmup.is_zero() {
        eprintln!("warming up for {:?}...", cli.warmup);
        load(&client, &cli, read_percent, &value, cli.warmup, None).await;
    }
    eprintln!("measuring for {:?}...", cli.duration);

    let record = Arc::new(Mutex::new(Record::default()));
    let started = Instant::now();
    let killer = match (cli.kill_after, cli.kill_cmd.clone()) {
        (Some(after), Some(template)) => {
            let (nodes, token, ca) = (nodes.clone(), cli.token.clone(), ca_pem.clone());
            Some(tokio::spawn(async move {
                tokio::time::sleep(after).await;
                kill_leader(&nodes, token.as_deref(), ca.as_deref(), &template, started).await
            }))
        }
        _ => None,
    };
    load(
        &client,
        &cli,
        read_percent,
        &value,
        cli.duration,
        Some((record.clone(), started)),
    )
    .await;
    let elapsed = started.elapsed();
    let kill = match killer {
        Some(task) => Some(task.await.context("the kill task")??),
        None => None,
    };

    let mut record = std::mem::take(&mut *record.lock().unwrap());
    report(&cli, &mut record, elapsed, kill)
}

/// Writes every key once.
async fn preload(
    client: &Arc<QuorumClient>,
    keys: usize,
    value: &[u8],
    concurrency: usize,
) -> anyhow::Result<()> {
    let next = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let mut tasks = Vec::new();
    for _ in 0..concurrency {
        let (client, next, value) = (client.clone(), next.clone(), value.to_vec());
        tasks.push(tokio::spawn(async move {
            loop {
                let i = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                if i >= keys {
                    return Ok::<(), ClientError>(());
                }
                client.put_bytes(&key(i), &value).await?;
            }
        }));
    }
    for task in tasks {
        task.await?.context("preloading the keys")?;
    }
    Ok(())
}

fn key(i: usize) -> String {
    format!("bench-{i}")
}

/// Runs the workload for `duration`; with a record, every result is kept.
async fn load(
    client: &Arc<QuorumClient>,
    cli: &Cli,
    read_percent: u8,
    value: &[u8],
    duration: Duration,
    record: Option<(Arc<Mutex<Record>>, Instant)>,
) {
    let deadline = Instant::now() + duration;
    let mut tasks = Vec::new();
    for worker in 0..cli.concurrency {
        let (client, value, record) = (client.clone(), value.to_vec(), record.clone());
        let mut rng =
            StdRng::seed_from_u64(cli.seed.wrapping_mul(1_000_003).wrapping_add(worker as u64));
        let keys = cli.keys;
        tasks.push(tokio::spawn(async move {
            while Instant::now() < deadline {
                let k = key(rng.gen_range(0..keys));
                let is_read = rng.gen_range(0..100) < read_percent;
                let begun = Instant::now();
                let result = if is_read {
                    client.get_bytes(&k).await.map(|_| ())
                } else {
                    client.put_bytes(&k, &value).await
                };
                let took = begun.elapsed();
                let Some((record, started)) = &record else {
                    continue;
                };
                let outcome = match &result {
                    Ok(()) => Outcome::Ok,
                    Err(ClientError::OutcomeUnknown { .. }) => Outcome::Unknown,
                    Err(
                        ClientError::Unavailable { .. } | ClientError::NoLeaderReachable { .. },
                    ) => Outcome::Unavailable,
                    Err(_) => Outcome::Other,
                };
                let mut r = record.lock().unwrap();
                match outcome {
                    Outcome::Ok if is_read => r.read_latency.push(took),
                    Outcome::Ok => {
                        r.write_latency.push(took);
                        r.write_done_at.push(started.elapsed());
                    }
                    Outcome::Unknown => r.unknown += 1,
                    Outcome::Unavailable => r.unavailable += 1,
                    Outcome::Other => r.other += 1,
                }
                if let (Err(e), None) = (&result, &r.first_error) {
                    r.first_error = Some(e.to_string());
                }
            }
        }));
    }
    for task in tasks {
        let _ = task.await;
    }
}

/// Which node leads, by asking every node; the leader of the newest term wins.
async fn find_leader(
    nodes: &HashMap<u32, String>,
    token: Option<&str>,
    ca: Option<&[u8]>,
) -> anyhow::Result<u32> {
    let mut builder = reqwest::Client::builder().timeout(Duration::from_secs(2));
    if let Some(pem) = ca {
        builder = builder.add_root_certificate(reqwest::Certificate::from_pem(pem)?);
    }
    let http = builder.build()?;
    let scheme = if ca.is_some() { "https" } else { "http" };
    let mut best: Option<(u64, u32)> = None;
    for (&id, addr) in nodes {
        let mut request = http.get(format!("{scheme}://{addr}/health"));
        if let Some(token) = token {
            request = request.bearer_auth(token);
        }
        if let Ok(resp) = request.send().await {
            if let Ok(h) = resp.json::<Health>().await {
                if h.role == "Leader" && best.is_none_or(|(term, _)| h.current_term > term) {
                    best = Some((h.current_term, id));
                }
            }
        }
    }
    best.map(|(_, id)| id)
        .context("no node says it is the leader")
}

/// When the leader was killed (since the run started), and which node it was.
struct Kill {
    at: Duration,
    leader: u32,
}

async fn kill_leader(
    nodes: &HashMap<u32, String>,
    token: Option<&str>,
    ca: Option<&[u8]>,
    template: &str,
    started: Instant,
) -> anyhow::Result<Kill> {
    let leader = find_leader(nodes, token, ca).await?;
    let words = parse::kill_command(template, leader)?;
    let output = tokio::process::Command::new(&words[0])
        .args(&words[1..])
        .output()
        .await
        .with_context(|| format!("could not run {}", words[0]))?;
    if !output.status.success() {
        anyhow::bail!(
            "the kill command failed ({}): {}",
            output.status,
            String::from_utf8_lossy(&output.stderr).trim()
        );
    }
    // Measured once the command has finished: kill commands (taskkill /F, kill -9, docker
    // kill) return after the process is gone, but may spend a while finding it first, and
    // the leader keeps committing writes until then.
    let at = started.elapsed();
    eprintln!(
        "killed the leader, node {leader}, {:.2}s into the run",
        at.as_secs_f64()
    );
    Ok(Kill { at, leader })
}

fn report(
    cli: &Cli,
    record: &mut Record,
    elapsed: Duration,
    kill: Option<Kill>,
) -> anyhow::Result<()> {
    let writes = stats::summarize(&mut record.write_latency);
    let reads = stats::summarize(&mut record.read_latency);
    let failover = kill
        .as_ref()
        .map(|k| stats::failover(&mut record.write_done_at, k.at, elapsed));
    let summary_json = |s: &stats::Summary| {
        serde_json::json!({
            "count": s.count,
            "per_second": stats::rate(s.count, elapsed),
            "mean_ms": s.mean.as_secs_f64() * 1000.0,
            "p50_ms": s.p50.as_secs_f64() * 1000.0,
            "p90_ms": s.p90.as_secs_f64() * 1000.0,
            "p99_ms": s.p99.as_secs_f64() * 1000.0,
            "p999_ms": s.p999.as_secs_f64() * 1000.0,
            "max_ms": s.max.as_secs_f64() * 1000.0,
        })
    };
    if cli.json {
        let mut out = serde_json::json!({
            "workload": format!("{:?}", cli.workload).to_lowercase(),
            "concurrency": cli.concurrency,
            "value_bytes": cli.value_size,
            "keys": cli.keys,
            "session": cli.session,
            "read_from_any_node": cli.read_from_any_node,
            "seconds": elapsed.as_secs_f64(),
            "writes": summary_json(&writes),
            "reads": summary_json(&reads),
            "errors": { "outcome_unknown": record.unknown, "unavailable": record.unavailable, "other": record.other },
        });
        if let (Some(k), Some(f)) = (&kill, failover) {
            out["failover"] = serde_json::json!({
                "leader": k.leader,
                "killed_at_s": k.at.as_secs_f64(),
                "first_write_after_ms": f.first_success_after.map(|d| d.as_secs_f64() * 1000.0),
                "longest_gap_ms": f.longest_gap.as_secs_f64() * 1000.0,
            });
        }
        println!("{}", serde_json::to_string_pretty(&out)?);
        return Ok(());
    }
    println!(
        "workload {:?}, concurrency {}, {} B values, {} keys{}, {:.1}s measured",
        cli.workload,
        cli.concurrency,
        cli.value_size,
        cli.keys,
        if cli.session { ", session" } else { "" },
        elapsed.as_secs_f64()
    );
    for (name, s) in [("writes", writes), ("reads", reads)] {
        if s.count == 0 {
            continue;
        }
        println!(
            "{name:<7} {:>8} ok {:>9.1}/s   p50 {}  p90 {}  p99 {}  p99.9 {}  max {}",
            s.count,
            stats::rate(s.count, elapsed),
            stats::ms(s.p50),
            stats::ms(s.p90),
            stats::ms(s.p99),
            stats::ms(s.p999),
            stats::ms(s.max)
        );
    }
    println!(
        "errors  outcome unknown {}, unavailable {}, other {}",
        record.unknown, record.unavailable, record.other
    );
    if let Some(e) = &record.first_error {
        println!("        first error: {e}");
    }
    if let (Some(k), Some(f)) = (&kill, failover) {
        println!(
            "failover: leader node {} killed at {:.2}s; first write after {}; longest stall {}",
            k.leader,
            k.at.as_secs_f64(),
            f.first_success_after
                .map_or_else(|| "never".to_string(), stats::ms),
            stats::ms(f.longest_gap)
        );
    }
    Ok(())
}
