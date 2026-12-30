//! Seeded simulation with a linearizability check.
//!
//! A five-node cluster runs on simulated time (tokio's paused clock, which jumps straight to
//! the next timer whenever every task is waiting) while client tasks read and write a few
//! keys and a fault injector partitions, isolates, crashes and restarts nodes. Every client
//! operation is recorded with when it was invoked and when (if ever) it was answered, and
//! afterwards the whole history must be linearizable: explainable by a single copy of the
//! map executing every operation at one instant inside its own window.
//!
//! The fault schedule, the workload and every election timeout come from one seed, and
//! ten seconds of cluster time take seconds of real time, so a run can try many
//! seeds. A failing run prints its seed: `QUORUM_SIM_SEEDS=<seed> cargo test -p node --test
//! simulation_test` runs that seed again. The task scheduler and hash-map ordering are not
//! seeded, so a replay follows the same faults and the same workload but is not guaranteed
//! to interleave every message identically.
//!
//! `QUORUM_SIM_SEEDS` takes a list (`1,5,9`) or a range (`1..200`).

mod common;

use common::linearizability::{check, Action, History};
use common::TestCluster;
use node::cluster::{ClientCommandResult, QueryResult, Read};
use node::config::ReadMode;
use raft_core::clock::wall_ms;
use raft_core::NodeId;
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use storage::{Check, Command, Expected, Listing, Transaction, Write};
use tokio::time::Instant;

// ---- the simulation --------------------------------------------------------------------

#[derive(Clone, Copy)]
struct Plan {
    nodes: NodeId,
    clients: usize,
    keys: usize,
    /// Simulated time the workload and the faults run for.
    duration: Duration,
    /// How long a client waits for one answer before calling the outcome unknown.
    request_timeout: Duration,
    read_mode: ReadMode,
    /// Whether the fault injector runs.
    faults: bool,
    /// Every node takes a snapshot, and trims its log, after this many entries (0: never).
    snapshot_every: u64,
}

impl Default for Plan {
    fn default() -> Self {
        Self {
            nodes: 5,
            clients: 4,
            keys: 3,
            duration: Duration::from_secs(10),
            request_timeout: Duration::from_millis(500),
            read_mode: ReadMode::Linearizable,
            faults: true,
            snapshot_every: 0,
        }
    }
}

/// What a run did, for the report and for the checks.
struct Run {
    history: History,
    faults: Vec<String>,
    /// Reads answered by a node that was not the leader.
    follower_reads: usize,
    /// How far the logs of the nodes running at the end have been trimmed.
    trimmed_through: Vec<u64>,
}

type Shared = Arc<tokio::sync::Mutex<TestCluster>>;

/// Runs one simulation on its own single-threaded runtime with paused time, so the clock
/// the algorithm reads and the random numbers it draws can follow the simulation.
fn simulate(seed: u64, plan: Plan) -> Run {
    on_simulated_time(seed, run_simulation(seed, plan))
}

fn on_simulated_time<T>(seed: u64, simulation: impl std::future::Future<Output = T>) -> T {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .unwrap();
    raft_core::clock::set_thread_clock(|| tokio::time::Instant::now().into_std());
    raft_core::clock::seed_thread_rng(seed);
    let result = runtime.block_on(simulation);
    raft_core::clock::reset_thread();
    result
}

async fn run_simulation(seed: u64, plan: Plan) -> Run {
    let ids: Vec<NodeId> = (1..=plan.nodes).collect();
    let cluster: Shared = Arc::new(tokio::sync::Mutex::new(TestCluster::start_simulated(
        &ids,
        plan.read_mode,
        plan.snapshot_every,
    )));
    let history = Arc::new(Mutex::new(History::new()));
    let end = Instant::now() + plan.duration;
    let follower_reads = Arc::new(AtomicUsize::new(0));

    let mut clients = Vec::new();
    for client in 0..plan.clients {
        let (cluster, history, ids) = (cluster.clone(), history.clone(), ids.clone());
        // The last client writes inside a session and resends writes whose outcome is
        // unknown, so the exactly-once guarantee is checked too.
        let with_session = client == plan.clients - 1;
        let follower_reads = follower_reads.clone();
        clients.push(tokio::spawn(async move {
            client_loop(ClientCtx {
                id: client,
                seed: seed.wrapping_mul(31).wrapping_add(client as u64 + 1),
                cluster,
                history,
                ids,
                plan,
                end,
                with_session,
                follower_reads,
            })
            .await
        }));
    }
    let faults = if plan.faults {
        nemesis(seed, cluster.clone(), ids.clone(), end).await
    } else {
        tokio::time::sleep_until(end).await;
        Vec::new()
    };
    for client in clients {
        client.await.unwrap();
    }
    let history = std::mem::take(&mut *history.lock().unwrap());
    let cluster = cluster.lock().await;
    let running = ids.iter().filter(|&&id| cluster.is_running(id));
    let trimmed_through = running.map(|&id| cluster.snapshot(id).log_base).collect();
    Run {
        history,
        faults,
        follower_reads: follower_reads.load(Ordering::Relaxed),
        trimmed_through,
    }
}

struct ClientCtx {
    id: usize,
    seed: u64,
    cluster: Shared,
    history: Arc<Mutex<History>>,
    ids: Vec<NodeId>,
    plan: Plan,
    end: Instant,
    with_session: bool,
    follower_reads: Arc<AtomicUsize>,
}

/// How one attempt at one node went.
enum Attempt<T> {
    /// The answer.
    Done(T),
    /// Not taken (not the leader, overloaded, node down): try elsewhere. `hint` names
    /// the leader if the node knew it.
    Elsewhere { hint: Option<NodeId> },
    /// Sent but no definite answer: the write may have been applied.
    Unknown,
}

async fn client_loop(ctx: ClientCtx) {
    let mut rng = StdRng::seed_from_u64(ctx.seed);
    let mut leader: NodeId = ctx.ids[rng.gen_range(0..ctx.ids.len())];
    let mut session: Option<u64> = None;
    let mut seq = 0u64;
    let mut written = 0u64;
    // What this client last knew each key to hold: what its next compare-and-set expects.
    let mut known: HashMap<String, Option<String>> = HashMap::new();

    while Instant::now() < ctx.end {
        tokio::time::sleep(Duration::from_millis(rng.gen_range(0..40))).await;
        if ctx.with_session && session.is_none() {
            session = open_session(&ctx, &mut leader).await;
            continue;
        }
        // Clients do not all stick to one node: now and then one starts somewhere else,
        // as a client with a stale idea of the leader would. Without this every client
        // follows the same leader into a partition and nobody writes on the other side.
        if rng.gen_range(0..100) < 20 {
            leader = ctx.ids[rng.gen_range(0..ctx.ids.len())];
        }
        let key = format!("k{}", rng.gen_range(0..ctx.plan.keys));
        let roll = rng.gen_range(0..100);
        if roll < 8 {
            let mut node = leader;
            if ctx.plan.read_mode == ReadMode::AnyNode {
                node = ctx.ids[rng.gen_range(0..ctx.ids.len())];
            }
            list_all(&ctx, &mut node).await;
            continue;
        }
        if roll < 50 {
            if ctx.plan.read_mode == ReadMode::AnyNode {
                // Any node will do, and it says nothing about who leads.
                let mut node = ctx.ids[rng.gen_range(0..ctx.ids.len())];
                if let Some(value) = read(&ctx, &mut node, &key).await {
                    known.insert(key, value);
                }
            } else if let Some(value) = read(&ctx, &mut leader, &key).await {
                known.insert(key, value);
            }
            continue;
        }
        written += 1;
        let value = format!("c{}-{written}", ctx.id);
        let action = if roll < 70 {
            Action::Put(value)
        } else if roll < 92 {
            Action::CompareAndSet {
                expected: known.get(&key).cloned().flatten(),
                new: value,
                applied: false,
            }
        } else {
            Action::Delete
        };
        let (command, after) = match &action {
            Action::Put(v) => (
                Command::Put {
                    key: key.clone(),
                    value: v.as_bytes().to_vec(),
                },
                Some(v.clone()),
            ),
            Action::CompareAndSet { expected, new, .. } => (
                Command::Transaction(Transaction {
                    checks: vec![holds(&key, expected.as_deref())],
                    writes: vec![sets(&key, new)],
                }),
                Some(new.clone()),
            ),
            _ => (Command::Delete { key: key.clone() }, None),
        };
        let command = in_session(session, &mut seq, command);
        let pending = ctx.history.lock().unwrap().invoke(ctx.id, &key, action);
        let ended = submit(&ctx, &mut leader, command, session.is_some()).await;
        let mut history = ctx.history.lock().unwrap();
        match ended {
            Ended::Answered { applied } => {
                history.decided(pending, applied);
                if applied {
                    known.insert(key, after);
                }
            }
            Ended::Unknown => history.unknown(pending),
            Ended::NotTaken => history.failed(pending),
        }
    }
}

fn holds(key: &str, value: Option<&str>) -> Check {
    Check {
        key: key.to_string(),
        expected: match value {
            Some(value) => Expected::Value(value.as_bytes().to_vec()),
            None => Expected::Absent,
        },
    }
}

fn sets(key: &str, value: &str) -> Write {
    Write {
        key: key.to_string(),
        value: Some(value.as_bytes().to_vec()),
    }
}

/// Numbers a write in the session, if there is one. A client has one write at a time.
fn in_session(session: Option<u64>, seq: &mut u64, command: Command) -> Command {
    let Some(client_id) = session else {
        return command;
    };
    *seq += 1;
    Command::Session {
        client_id,
        seq: *seq,
        first_unanswered: *seq,
        command: Box::new(command),
    }
}

/// Tries the nodes in turn, starting with the believed leader, for up to a few rounds.
fn next_target(ctx: &ClientCtx, current: NodeId, hint: Option<NodeId>) -> NodeId {
    match hint {
        Some(h) if h != current && ctx.ids.contains(&h) => h,
        _ => {
            let i = ctx.ids.iter().position(|&n| n == current).unwrap_or(0);
            ctx.ids[(i + 1) % ctx.ids.len()]
        }
    }
}

/// What a client knows about its write in the end.
enum Ended {
    /// The cluster decided: made (perhaps by an earlier copy), or refused by a check.
    Answered { applied: bool },
    /// Some copy may have been made, or may yet be.
    Unknown,
    /// No copy was ever taken.
    NotTaken,
}

async fn submit(
    ctx: &ClientCtx,
    leader: &mut NodeId,
    command: Command,
    resend_unknown: bool,
) -> Ended {
    let mut maybe_applied = false;
    for _ in 0..ctx.ids.len() * 3 {
        let receiver = ctx
            .cluster
            .lock()
            .await
            .try_submit(*leader, command.clone());
        let attempt = match receiver {
            None => Attempt::Elsewhere { hint: None },
            Some(rx) => match tokio::time::timeout(ctx.plan.request_timeout, rx).await {
                Ok(Ok(ClientCommandResult::Applied(_) | ClientCommandResult::Duplicate)) => {
                    Attempt::Done(true)
                }
                Ok(Ok(ClientCommandResult::Conflict { failed_check: _ })) => Attempt::Done(false),
                Ok(Ok(ClientCommandResult::NotLeader { leader_hint })) => {
                    Attempt::Elsewhere { hint: leader_hint }
                }
                Ok(Ok(ClientCommandResult::Overloaded)) => Attempt::Elsewhere { hint: None },
                // The leader lost office with the write pending: it may yet commit.
                Ok(Ok(ClientCommandResult::LeadershipLost)) => Attempt::Unknown,
                Ok(Ok(other)) => panic!("unexpected answer to a write: {other:?}"),
                // Lost leadership, crashed before answering, or no answer in time.
                Ok(Err(_)) | Err(_) => Attempt::Unknown,
            },
        };
        match attempt {
            Attempt::Done(applied) => return Ended::Answered { applied },
            Attempt::Elsewhere { hint } => {
                *leader = next_target(ctx, *leader, hint);
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            Attempt::Unknown => {
                maybe_applied = true;
                // A node that did not answer is not worth asking first next time.
                *leader = next_target(ctx, *leader, None);
                if !resend_unknown {
                    return Ended::Unknown;
                }
            }
        }
    }
    if maybe_applied {
        Ended::Unknown
    } else {
        Ended::NotTaken
    }
}

/// Asks until a node gives an answer, for up to a few rounds.
async fn ask(ctx: &ClientCtx, leader: &mut NodeId, read: Read) -> Option<QueryResult> {
    for _ in 0..ctx.ids.len() * 3 {
        let receiver = ctx.cluster.lock().await.try_read(*leader, read.clone());
        let hint = match receiver {
            None => None,
            Some(rx) => match tokio::time::timeout(ctx.plan.request_timeout, rx).await {
                Ok(Ok(QueryResult::NotLeader { leader_hint })) => leader_hint,
                // A read changes nothing, so a lost answer is just "try elsewhere".
                Ok(Ok(QueryResult::Overloaded)) | Ok(Err(_)) | Err(_) => None,
                Ok(Ok(answer)) => return Some(answer),
            },
        };
        *leader = next_target(ctx, *leader, hint);
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    None
}

fn text(value: Vec<u8>) -> String {
    String::from_utf8(value).unwrap()
}

/// Reads a key and records it. `None` if no node gave an answer.
async fn read(ctx: &ClientCtx, leader: &mut NodeId, key: &str) -> Option<Option<String>> {
    let action = Action::Get(None);
    let pending = ctx.history.lock().unwrap().invoke(ctx.id, key, action);
    let value = match ask(ctx, leader, Read::Key(key.to_string())).await {
        Some(QueryResult::Value(value)) => value,
        Some(QueryResult::FollowerValue(value)) => {
            ctx.follower_reads.fetch_add(1, Ordering::Relaxed);
            value
        }
        // A read that never got an answer tells nothing.
        _ => {
            ctx.history.lock().unwrap().failed(pending);
            return None;
        }
    };
    let value = value.map(text);
    ctx.history.lock().unwrap().ok(pending, Some(value.clone()));
    Some(value)
}

/// Lists every key with the prefix. `None` if no node gave an answer.
async fn list(ctx: &ClientCtx, leader: &mut NodeId, prefix: &str) -> Option<Vec<(String, String)>> {
    let listing = Listing {
        prefix: prefix.to_string(),
        after: None,
        limit: usize::MAX,
        max_bytes: usize::MAX,
        values: true,
    };
    let Some(QueryResult::Page { page, .. }) = ask(ctx, leader, Read::Keys(listing)).await else {
        return None;
    };
    let entries = page.entries.into_iter();
    Some(entries.map(|e| (e.key, text(e.value.unwrap()))).collect())
}

/// Lists the keys of the workload and records it as a read of each one: what a page says about a
/// key must hold for that key as if it had been read by itself.
async fn list_all(ctx: &ClientCtx, leader: &mut NodeId) {
    let keys: Vec<String> = (0..ctx.plan.keys).map(|n| format!("k{n}")).collect();
    let pending: Vec<_> = {
        let mut history = ctx.history.lock().unwrap();
        let reads = keys.iter();
        reads
            .map(|key| history.invoke(ctx.id, key, Action::Get(None)))
            .collect()
    };
    let found = list(ctx, leader, "k").await;
    let mut history = ctx.history.lock().unwrap();
    for (key, pending) in keys.iter().zip(pending) {
        match &found {
            Some(found) => {
                let value = found.iter().find(|(k, _)| k == key).map(|(_, v)| v.clone());
                history.ok(pending, Some(value));
            }
            None => history.failed(pending),
        }
    }
}

async fn open_session(ctx: &ClientCtx, leader: &mut NodeId) -> Option<u64> {
    let receiver = ctx
        .cluster
        .lock()
        .await
        .try_submit(*leader, Command::RegisterSession);
    let answer = match receiver {
        None => None,
        Some(rx) => tokio::time::timeout(ctx.plan.request_timeout, rx)
            .await
            .ok()
            .and_then(Result::ok),
    };
    match answer {
        Some(ClientCommandResult::SessionOpened(id)) => Some(id),
        Some(ClientCommandResult::NotLeader { leader_hint }) => {
            *leader = next_target(ctx, *leader, leader_hint);
            None
        }
        _ => {
            *leader = next_target(ctx, *leader, None);
            None
        }
    }
}

/// The fault injector: every so often heals the network or breaks something, keeping at
/// most two of the five nodes crashed at a time. At the end everything is healed and
/// restarted, so the clients' last operations can finish.
async fn nemesis(seed: u64, cluster: Shared, ids: Vec<NodeId>, end: Instant) -> Vec<String> {
    let mut rng = StdRng::seed_from_u64(seed ^ 0x9E37_79B9_7F4A_7C15);
    let mut log = Vec::new();
    let mut crashed: Vec<NodeId> = Vec::new();
    let started = Instant::now();
    let stamp = |log: &mut Vec<String>, what: String| {
        log.push(format!(
            "{:>6} ms  {what}",
            (Instant::now() - started).as_millis()
        ));
    };
    loop {
        let pause = Duration::from_millis(rng.gen_range(200..900));
        if Instant::now() + pause >= end {
            break;
        }
        tokio::time::sleep(pause).await;
        let mut c = cluster.lock().await;
        match rng.gen_range(0..100) {
            0..=24 => {
                c.heal();
                stamp(&mut log, "heal the network".into());
            }
            25..=44 => {
                let id = ids[rng.gen_range(0..ids.len())];
                c.heal();
                c.isolate(id);
                stamp(&mut log, format!("isolate node {id}"));
            }
            45..=64 => {
                let mut shuffled = ids.clone();
                for i in (1..shuffled.len()).rev() {
                    shuffled.swap(i, rng.gen_range(0..=i));
                }
                let cut = rng.gen_range(1..shuffled.len());
                let (a, b) = shuffled.split_at(cut);
                c.heal();
                c.partition(a, b);
                stamp(&mut log, format!("partition {a:?} | {b:?}"));
            }
            65..=84 if crashed.len() < 2 => {
                let up: Vec<NodeId> = ids
                    .iter()
                    .copied()
                    .filter(|id| !crashed.contains(id))
                    .collect();
                let id = up[rng.gen_range(0..up.len())];
                c.crash(id).await;
                crashed.push(id);
                stamp(&mut log, format!("crash node {id}"));
            }
            _ => {
                if !crashed.is_empty() {
                    let id = crashed.remove(rng.gen_range(0..crashed.len()));
                    let on_disk = rng.gen_bool(0.5);
                    c.set_on_disk(id, on_disk);
                    // As if it had been upgraded: once every node was, the cluster moves on.
                    c.set_max_cluster_version(id, storage::CLUSTER_VERSION);
                    c.restart(id).await;
                    let data = if on_disk { "on the disk" } else { "in memory" };
                    stamp(&mut log, format!("restart node {id} with its data {data}"));
                }
            }
        }
    }
    let mut c = cluster.lock().await;
    c.heal();
    for id in crashed {
        c.restart(id).await;
    }
    stamp(&mut log, "heal and restart everything".into());
    log
}

// ---- running seeds ---------------------------------------------------------------------

fn seeds(default: &[u64]) -> Vec<u64> {
    let Ok(raw) = std::env::var("QUORUM_SIM_SEEDS") else {
        return default.to_vec();
    };
    let raw = raw.trim();
    if let Some((from, to)) = raw.split_once("..") {
        let (from, to): (u64, u64) = (from.trim().parse().unwrap(), to.trim().parse().unwrap());
        return (from..to).collect();
    }
    raw.split(',').map(|s| s.trim().parse().unwrap()).collect()
}

/// Runs `plan` for each seed and fails, naming the seed and showing the faults and the
/// offending key's history, at the first that is not linearizable.
fn run_seeds(default: &[u64], plan: Plan) {
    for seed in seeds(default) {
        let started = std::time::Instant::now();
        let run = simulate(seed, plan);
        let ops = run.history.operations();
        let (definite, unknown) = run.history.counts();
        if let Err(violation) = check(&ops) {
            panic!(
                "seed {seed} is NOT linearizable.\nfaults:\n  {}\n{violation}\n\
                 rerun with QUORUM_SIM_SEEDS={seed}",
                run.faults.join("\n  ")
            );
        }
        let writes = ops
            .iter()
            .filter(|op| !matches!(op.action, Action::Get(_)) && op.returned.is_some())
            .count();
        let reads = definite - writes;
        let conditional = |made: bool| {
            ops.iter()
                .filter(|op| {
                    op.returned.is_some()
                        && matches!(op.action, Action::CompareAndSet { applied, .. } if applied == made)
                })
                .count()
        };
        let (made, refused) = (conditional(true), conditional(false));
        println!(
            "seed {seed}: linearizable; {reads} reads and {writes} writes answered, \
             {made} compare-and-sets made and {refused} refused, \
             {unknown} writes with an unknown outcome, {} faults, {:?} real time",
            run.faults.len(),
            started.elapsed()
        );
        // A run in which nothing got through has checked nothing.
        assert!(
            reads >= 20 && writes >= 20,
            "seed {seed}: too little got through to check anything ({reads} reads, {writes} writes)"
        );
        assert!(
            made >= 3 && refused >= 3,
            "seed {seed}: too few compare-and-sets went either way ({made}, {refused})"
        );
        assert!(
            plan.read_mode != ReadMode::AnyNode || run.follower_reads >= 20,
            "seed {seed}: only {} reads were answered by followers",
            run.follower_reads
        );
        assert!(
            plan.snapshot_every == 0
                || run.trimmed_through.iter().any(|&t| t > plan.snapshot_every),
            "seed {seed}: no log was trimmed more than once: {:?}",
            run.trimmed_through
        );
    }
}

#[test]
fn seeded_runs_with_partitions_and_crashes_are_linearizable() {
    run_seeds(&[1, 2, 3], Plan::default());
}

/// The same, with every read sent to a random node and answered there if it can be.
#[test]
fn seeded_runs_with_followers_answering_reads_are_linearizable() {
    let plan = Plan {
        read_mode: ReadMode::AnyNode,
        ..Plan::default()
    };
    run_seeds(&[1, 2, 3], plan);
}

/// The same, with every node trimming its log every few entries, so that crashes, elections and
/// replaced entries meet a log file that is just being rewritten, and nodes that were away are
/// sent snapshots.
#[test]
fn seeded_runs_with_logs_being_trimmed_are_linearizable() {
    let plan = Plan {
        snapshot_every: 20,
        ..Plan::default()
    };
    run_seeds(&[1, 2, 3], plan);
}

#[test]
fn a_run_without_faults_is_linearizable_and_gets_everything_through() {
    let plan = Plan {
        faults: false,
        duration: Duration::from_secs(5),
        ..Plan::default()
    };
    let run = simulate(42, plan);
    check(&run.history.operations()).unwrap_or_else(|v| panic!("{v}"));
    let (_, unknown) = run.history.counts();
    assert_eq!(unknown, 0, "with no faults every write is answered");
}

// ---- transfers between accounts ----------------------------------------------------------

const ACCOUNTS: usize = 4;
const OPENING_BALANCE: i64 = 100;
/// Amounts are multiples of this. With so few different balances an old one often comes back,
/// and with it the moment at which a late copy of a refused transfer would go through.
const STEP: i64 = 50;

fn account(n: usize) -> String {
    format!("account-{n}")
}

/// A transfer a client tried, the key of the receipt it writes in the same transaction, and
/// what the client was told.
struct Transfer {
    receipt: String,
    from: usize,
    to: usize,
    amount: i64,
    ended: Ended,
}

struct Bank {
    transfers: Vec<Transfer>,
    /// What the cluster held long after the last transfer.
    balances: Vec<i64>,
    receipts: Vec<bool>,
    /// How often all the accounts were added up while money was being moved.
    audits: usize,
}

/// Adds up all the accounts again and again. A page shows one moment, so never a transfer that
/// is half made.
async fn audit_loop(ctx: &ClientCtx) -> usize {
    let mut leader = ctx.ids[0];
    let mut audits = 0;
    while Instant::now() < ctx.end {
        tokio::time::sleep(Duration::from_millis(15)).await;
        if let Some(accounts) = list(ctx, &mut leader, "account-").await {
            assert_eq!(accounts.len(), ACCOUNTS, "{accounts:?}");
            let total: i64 = accounts
                .iter()
                .map(|(_, v)| v.parse::<i64>().unwrap())
                .sum();
            assert_eq!(total, OPENING_BALANCE * ACCOUNTS as i64, "{accounts:?}");
            audits += 1;
        }
    }
    audits
}

/// Reads until some node answers.
async fn read_surely(ctx: &ClientCtx, leader: &mut NodeId, key: &str) -> Option<String> {
    loop {
        if let Some(value) = read(ctx, leader, key).await {
            return value;
        }
    }
}

/// Reads two accounts and moves money between them, if both still hold what was read.
async fn transfer_loop(ctx: &ClientCtx) -> Vec<Transfer> {
    let mut rng = StdRng::seed_from_u64(ctx.seed);
    let mut leader: NodeId = ctx.ids[rng.gen_range(0..ctx.ids.len())];
    let (mut session, mut seq) = (None, 0u64);
    let mut transfers = Vec::new();
    while Instant::now() < ctx.end {
        tokio::time::sleep(Duration::from_millis(rng.gen_range(0..40))).await;
        if ctx.with_session && session.is_none() {
            session = open_session(ctx, &mut leader).await;
            continue;
        }
        let from = rng.gen_range(0..ACCOUNTS);
        let to = (from + rng.gen_range(1..ACCOUNTS)) % ACCOUNTS;
        let (Some(Some(a)), Some(Some(b))) = (
            read(ctx, &mut leader, &account(from)).await,
            read(ctx, &mut leader, &account(to)).await,
        ) else {
            continue;
        };
        let (has, other): (i64, i64) = (a.parse().unwrap(), b.parse().unwrap());
        if has == 0 {
            continue;
        }
        let amount = STEP * rng.gen_range(1..=has / STEP);
        let receipt = format!("receipt-{}-{}", ctx.id, transfers.len());
        let command = Command::Transaction(Transaction {
            checks: vec![
                holds(&account(from), Some(&a)),
                holds(&account(to), Some(&b)),
            ],
            writes: vec![
                sets(&account(from), &(has - amount).to_string()),
                sets(&account(to), &(other + amount).to_string()),
                sets(&receipt, "made"),
            ],
        });
        let command = in_session(session, &mut seq, command);
        // The reads have just found a leader that works. Without this no transfer would ever
        // be sent to one that has been cut off.
        if rng.gen_range(0..100) < 20 {
            leader = ctx.ids[rng.gen_range(0..ctx.ids.len())];
        }
        let ended = submit(ctx, &mut leader, command.clone(), session.is_some()).await;
        // Now and then a copy arrives after the answer. It must get the same answer.
        if let (Some(_), Ended::Answered { applied }) = (session, &ended) {
            if rng.gen_range(0..100) < 50 {
                tokio::time::sleep(Duration::from_millis(rng.gen_range(0..200))).await;
                if let Ended::Answered { applied: late } =
                    submit(ctx, &mut leader, command, true).await
                {
                    assert_eq!(
                        late, *applied,
                        "a late copy of {receipt} was answered differently"
                    );
                }
            }
        }
        transfers.push(Transfer {
            receipt,
            from,
            to,
            amount,
            ended,
        });
    }
    transfers
}

async fn run_bank(seed: u64, plan: Plan) -> Bank {
    let ids: Vec<NodeId> = (1..=plan.nodes).collect();
    let cluster: Shared = Arc::new(tokio::sync::Mutex::new(TestCluster::start_simulated(
        &ids,
        plan.read_mode,
        plan.snapshot_every,
    )));
    let first = cluster
        .lock()
        .await
        .wait_for_leader(Duration::from_secs(10))
        .await;
    let opening = Command::Transaction(Transaction {
        checks: Vec::new(),
        writes: (0..ACCOUNTS)
            .map(|n| sets(&account(n), &OPENING_BALANCE.to_string()))
            .collect(),
    });
    let opened = cluster.lock().await.submit_command(first, opening).await;
    assert!(matches!(opened, ClientCommandResult::Applied(_)));

    let end = Instant::now() + plan.duration;
    let ctx = |id: usize| ClientCtx {
        id,
        seed: seed.wrapping_mul(37).wrapping_add(id as u64 + 1),
        cluster: cluster.clone(),
        history: Arc::new(Mutex::new(History::new())),
        ids: ids.clone(),
        plan,
        end,
        with_session: id % 2 == 1,
        follower_reads: Arc::new(AtomicUsize::new(0)),
    };
    let clients: Vec<_> = (0..plan.clients)
        .map(|id| {
            let ctx = ctx(id);
            tokio::spawn(async move { transfer_loop(&ctx).await })
        })
        .collect();
    let auditor = ctx(plan.clients);
    let audits = tokio::spawn(async move { audit_loop(&auditor).await });
    nemesis(seed, cluster.clone(), ids.clone(), end).await;
    let mut transfers = Vec::new();
    for client in clients {
        transfers.extend(client.await.unwrap());
    }
    let audits = audits.await.unwrap();
    // Copies whose outcome is unknown may still go through.
    tokio::time::sleep(Duration::from_secs(10)).await;

    let reader = ctx(plan.clients + 1);
    let mut leader = ids[0];
    let mut balances = Vec::new();
    for n in 0..ACCOUNTS {
        let balance = read_surely(&reader, &mut leader, &account(n)).await;
        balances.push(balance.unwrap().parse().unwrap());
    }
    let mut receipts = Vec::new();
    for transfer in &transfers {
        let receipt = read_surely(&reader, &mut leader, &transfer.receipt).await;
        receipts.push(receipt.is_some());
    }
    Bank {
        transfers,
        balances,
        receipts,
        audits,
    }
}

/// Every transfer happened as a whole or not at all, and as its client was told: the balances
/// are what the receipts add up to, a transfer that was confirmed has its receipt, and one that
/// was refused never went through later, although copies of it were still under way.
#[test]
fn transfers_between_accounts_never_lose_or_make_money() {
    let plan = Plan {
        snapshot_every: 25,
        ..Plan::default()
    };
    for seed in seeds(&[1, 2, 3]) {
        let bank = on_simulated_time(seed, run_bank(seed, plan));
        let mut expected = vec![OPENING_BALANCE; ACCOUNTS];
        let (mut made, mut refused, mut unknown) = (0, 0, 0);
        for (transfer, receipt) in bank.transfers.iter().zip(&bank.receipts) {
            if *receipt {
                expected[transfer.from] -= transfer.amount;
                expected[transfer.to] += transfer.amount;
            }
            let name = &transfer.receipt;
            match transfer.ended {
                Ended::Answered { applied: true } => {
                    made += 1;
                    assert!(receipt, "seed {seed}: {name} was confirmed and is missing");
                }
                Ended::Answered { applied: false } => {
                    refused += 1;
                    assert!(!receipt, "seed {seed}: {name} was refused and went through");
                }
                Ended::NotTaken => {
                    assert!(!receipt, "seed {seed}: {name} was never taken");
                }
                Ended::Unknown => unknown += 1,
            }
        }
        println!("seed {seed}: {made} transfers made, {refused} refused, {unknown} unknown");
        assert_eq!(bank.balances, expected, "seed {seed}");
        assert!(
            bank.audits >= 20,
            "seed {seed}: only {} audits",
            bank.audits
        );
        let total: i64 = bank.balances.iter().sum();
        assert_eq!(total, OPENING_BALANCE * ACCOUNTS as i64, "seed {seed}");
        assert!(
            made >= 20 && refused >= 3,
            "seed {seed}: too little happened to check anything ({made} made, {refused} refused)"
        );
    }
}

// ---- keys that expire --------------------------------------------------------------------

/// A key written once, with a time to live.
#[derive(Clone)]
struct Lease {
    key: String,
    expires_at_ms: u64,
}

/// What a read said about a lease that had been confirmed before the read began.
struct Look {
    lease: Lease,
    began_ms: u64,
    ended_ms: u64,
    found: bool,
}

/// The leases confirmed so far, and what was seen of them.
#[derive(Default)]
struct Leases {
    confirmed: Vec<Lease>,
    looks: Vec<Look>,
}

/// Writes keys that expire after one to three seconds.
async fn lease_loop(ctx: &ClientCtx, leases: &Mutex<Leases>) {
    let mut rng = StdRng::seed_from_u64(ctx.seed);
    let mut leader: NodeId = ctx.ids[rng.gen_range(0..ctx.ids.len())];
    let (mut session, mut seq) = (None, 0u64);
    for n in 0.. {
        if Instant::now() >= ctx.end {
            return;
        }
        tokio::time::sleep(Duration::from_millis(rng.gen_range(0..80))).await;
        if ctx.with_session && session.is_none() {
            session = open_session(ctx, &mut leader).await;
            continue;
        }
        let lease = Lease {
            key: format!("lease-{}-{n}", ctx.id),
            expires_at_ms: wall_ms() + rng.gen_range(1000..3000),
        };
        let command = Command::ExpiringTransaction {
            transaction: Transaction {
                checks: Vec::new(),
                writes: vec![sets(&lease.key, "held")],
            },
            expires_at_ms: [(0, lease.expires_at_ms)].into(),
        };
        let command = in_session(session, &mut seq, command);
        let ended = submit(ctx, &mut leader, command, session.is_some()).await;
        if let Ended::Answered { applied: true } = ended {
            leases.lock().unwrap().confirmed.push(lease);
        }
    }
}

/// Looks at one lease by itself or at all of them in one page, at any node.
async fn look_loop(ctx: &ClientCtx, leases: &Mutex<Leases>) {
    let mut rng = StdRng::seed_from_u64(ctx.seed);
    while Instant::now() < ctx.end {
        tokio::time::sleep(Duration::from_millis(rng.gen_range(0..30))).await;
        let mut watched: Vec<Lease> = {
            let leases = leases.lock().unwrap();
            // Those of long ago are all gone.
            let recent = leases.confirmed.iter().rev().take(100);
            recent.cloned().collect()
        };
        if watched.is_empty() {
            continue;
        }
        let mut node = ctx.ids[rng.gen_range(0..ctx.ids.len())];
        let began_ms = wall_ms();
        let found: Vec<bool> = if rng.gen_bool(0.5) {
            let Some(page) = list(ctx, &mut node, "lease-").await else {
                continue;
            };
            let held = |lease: &Lease| page.iter().any(|(key, _)| *key == lease.key);
            watched.iter().map(held).collect()
        } else {
            watched = vec![watched.swap_remove(rng.gen_range(0..watched.len()))];
            let Some(value) = read(ctx, &mut node, &watched[0].key).await else {
                continue;
            };
            vec![value.is_some()]
        };
        let ended_ms = wall_ms();
        let looks = watched.into_iter().zip(found).map(|(lease, found)| Look {
            lease,
            began_ms,
            ended_ms,
            found,
        });
        leases.lock().unwrap().looks.extend(looks);
    }
}

/// Runs the workload, and returns what was seen and, for each node, how many keys it held long
/// after the last had expired.
async fn run_leases(seed: u64, plan: Plan) -> (Leases, Vec<u64>) {
    let ids: Vec<NodeId> = (1..=plan.nodes).collect();
    let cluster: Shared = Arc::new(tokio::sync::Mutex::new(TestCluster::start_simulated(
        &ids,
        plan.read_mode,
        plan.snapshot_every,
    )));
    let end = Instant::now() + plan.duration;
    let leases = Arc::new(Mutex::new(Leases::default()));
    let clients: Vec<_> = (0..plan.clients)
        .map(|id| {
            let leases = leases.clone();
            let ctx = ClientCtx {
                id,
                seed: seed.wrapping_mul(41).wrapping_add(id as u64 + 1),
                cluster: cluster.clone(),
                history: Arc::new(Mutex::new(History::new())),
                ids: ids.clone(),
                plan,
                end,
                with_session: id == 1,
                follower_reads: Arc::new(AtomicUsize::new(0)),
            };
            tokio::spawn(async move {
                if id < 2 {
                    lease_loop(&ctx, &leases).await
                } else {
                    look_loop(&ctx, &leases).await
                }
            })
        })
        .collect();
    nemesis(seed, cluster.clone(), ids.clone(), end).await;
    for client in clients {
        client.await.unwrap();
    }
    // Nodes on the disk count their keys at a checkpoint, once a minute.
    tokio::time::sleep(Duration::from_secs(75)).await;
    let cluster = cluster.lock().await;
    let left = ids.iter().map(|&id| cluster.snapshot(id).keys).collect();
    let leases = std::mem::take(&mut *leases.lock().unwrap());
    (leases, left)
}

/// A confirmed key is there until its time has come, whichever node is asked and whatever breaks;
/// once it is gone it stays gone; and in the end every node has removed every key.
#[test]
fn keys_expire_on_every_node_never_early_and_never_come_back() {
    let plan = Plan {
        read_mode: ReadMode::AnyNode,
        snapshot_every: 25,
        ..Plan::default()
    };
    for seed in seeds(&[1, 2, 3]) {
        let (leases, left) = on_simulated_time(seed, run_leases(seed, plan));
        // When each lease was first known to be gone.
        let mut gone: HashMap<&str, u64> = HashMap::new();
        for look in leases.looks.iter().filter(|look| !look.found) {
            let key = &look.lease.key;
            assert!(
                look.ended_ms >= look.lease.expires_at_ms,
                "seed {seed}: {key} was gone {} ms early",
                look.lease.expires_at_ms - look.ended_ms
            );
            let first = gone.entry(key).or_insert(look.ended_ms);
            *first = look.ended_ms.min(*first);
        }
        let held = leases.looks.iter().filter(|look| look.found);
        for look in held.clone() {
            let key = look.lease.key.as_str();
            assert!(
                gone.get(key).is_none_or(|&at| look.began_ms <= at),
                "seed {seed}: {key} came back"
            );
        }
        assert_eq!(left, vec![0; left.len()], "seed {seed}: keys left per node");
        let (held, gone) = (held.count(), gone.len());
        println!("seed {seed}: {held} looks found a lease, {gone} leases seen to be gone");
        assert!(held >= 100 && gone >= 20, "seed {seed}: {held}, {gone}");
    }
}

#[test]
fn the_same_seed_gives_the_same_fault_schedule() {
    let plan = Plan {
        duration: Duration::from_secs(6),
        ..Plan::default()
    };
    let first = simulate(7, plan).faults;
    let second = simulate(7, plan).faults;
    assert!(!first.is_empty());
    assert_eq!(first, second);
    assert_ne!(first, simulate(8, plan).faults);
}

/// The checker must also catch a real violation produced by a real cluster: a cut-off
/// leader in `local` read mode answers from its own stale state.
#[test]
fn stale_local_reads_from_a_cut_off_leader_are_caught() {
    let run = simulate_stale_read();
    let violation = check(&run.operations()).expect_err("a stale read is not linearizable");
    assert_eq!(violation.key, "k");
}

fn simulate_stale_read() -> History {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .unwrap();
    raft_core::clock::set_thread_clock(|| tokio::time::Instant::now().into_std());
    raft_core::clock::seed_thread_rng(1);
    let history = runtime.block_on(async {
        let cluster = TestCluster::start_simulated(&[1, 2, 3], ReadMode::Local, 0);
        let old = cluster.wait_for_leader(Duration::from_secs(10)).await;
        let mut history = History::new();

        let put = history.invoke(0, "k", Action::Put("old".into()));
        assert!(matches!(
            cluster.put(old, "k", "old").await,
            ClientCommandResult::Applied(_)
        ));
        history.ok(put, None);

        cluster.isolate(old);
        let others: Vec<NodeId> = [1, 2, 3].into_iter().filter(|&n| n != old).collect();
        let new = cluster
            .wait_for_leader_among(&others, Duration::from_secs(10))
            .await;
        let put = history.invoke(1, "k", Action::Put("new".into()));
        assert!(matches!(
            cluster.put(new, "k", "new").await,
            ClientCommandResult::Applied(_)
        ));
        history.ok(put, None);

        // Strictly after "new" was acknowledged, the old leader is asked.
        let get = history.invoke(2, "k", Action::Get(None));
        let QueryResult::Value(v) = cluster.get(old, "k").await else {
            panic!("a local read on the old leader should answer");
        };
        history.ok(get, Some(v.map(|b| String::from_utf8(b).unwrap())));
        history
    });
    raft_core::clock::reset_thread();
    history
}

// ---- the checker on hand-made histories --------------------------------------------------

fn op(
    client: usize,
    action: Action,
    invoked: u64,
    returned: Option<u64>,
) -> common::linearizability::Operation {
    common::linearizability::Operation {
        client,
        key: "k".into(),
        action,
        invoked,
        returned,
    }
}

fn put(v: &str) -> Action {
    Action::Put(v.into())
}

fn get(v: Option<&str>) -> Action {
    Action::Get(v.map(Into::into))
}

#[test]
fn sequential_histories_follow_the_map() {
    assert!(check(&[op(0, get(None), 1, Some(2))]).is_ok());
    assert!(check(&[
        op(0, put("a"), 1, Some(2)),
        op(0, get(Some("a")), 3, Some(4))
    ])
    .is_ok());
    assert!(check(&[op(0, put("a"), 1, Some(2)), op(0, get(None), 3, Some(4))]).is_err());
    assert!(check(&[
        op(0, put("a"), 1, Some(2)),
        op(0, Action::Delete, 3, Some(4)),
        op(0, get(None), 5, Some(6)),
    ])
    .is_ok());
    assert!(
        check(&[op(0, get(Some("a")), 1, Some(2))]).is_err(),
        "a value from nowhere"
    );
}

#[test]
fn a_read_overlapping_a_write_may_see_either_value() {
    for seen in [None, Some("a")] {
        assert!(check(&[op(0, put("a"), 1, Some(4)), op(1, get(seen), 2, Some(3))]).is_ok());
    }
}

#[test]
fn once_a_new_value_is_read_an_older_one_cannot_come_back() {
    // Two reads overlap a write: the first sees the new value, the later one the old.
    assert!(check(&[
        op(0, put("a"), 1, Some(2)),
        op(0, put("b"), 3, Some(10)),
        op(1, get(Some("b")), 4, Some(5)),
        op(2, get(Some("a")), 6, Some(7)),
    ])
    .is_err());
    // The same reads, but overlapping each other: still impossible, the reader of "a"
    // started after the reader of "b" finished.
    assert!(check(&[
        op(0, put("a"), 1, Some(2)),
        op(0, put("b"), 3, Some(10)),
        op(1, get(Some("a")), 4, Some(6)),
        op(2, get(Some("b")), 5, Some(7)),
    ])
    .is_ok());
}

#[test]
fn a_write_with_an_unknown_outcome_may_or_may_not_have_happened() {
    let unknown = op(0, put("b"), 3, None);
    let before = op(0, put("a"), 1, Some(2));
    assert!(check(&[
        before.clone(),
        unknown.clone(),
        op(1, get(Some("a")), 4, Some(5))
    ])
    .is_ok());
    assert!(check(&[
        before.clone(),
        unknown.clone(),
        op(1, get(Some("b")), 4, Some(5))
    ])
    .is_ok());
    // But it happens once: seen, then gone, then seen again is impossible.
    assert!(check(&[
        before,
        unknown,
        op(1, get(Some("b")), 4, Some(5)),
        op(1, put("c"), 6, Some(7)),
        op(1, get(Some("b")), 8, Some(9)),
    ])
    .is_err());
}

fn set_if(expected: Option<&str>, new: &str, applied: bool) -> Action {
    Action::CompareAndSet {
        expected: expected.map(Into::into),
        new: new.into(),
        applied,
    }
}

#[test]
fn a_compare_and_set_must_be_answered_as_the_value_says() {
    let a = op(0, put("a"), 1, Some(2));
    let then = |action, seen| {
        check(&[
            a.clone(),
            op(1, action, 3, Some(4)),
            op(2, get(Some(seen)), 5, Some(6)),
        ])
    };
    assert!(then(set_if(Some("a"), "b", true), "b").is_ok());
    assert!(then(set_if(Some("x"), "b", false), "a").is_ok());
    assert!(then(set_if(Some("x"), "b", true), "b").is_err());
    assert!(then(set_if(Some("a"), "b", false), "a").is_err());
    assert!(
        then(set_if(Some("x"), "b", false), "b").is_err(),
        "refused, and went through all the same"
    );
    // Two that expect the same value cannot both go through.
    assert!(check(&[
        a.clone(),
        op(1, set_if(Some("a"), "b", true), 3, Some(6)),
        op(2, set_if(Some("a"), "c", true), 4, Some(5)),
    ])
    .is_err());
    // Without an answer it may have gone through or not, but not against its check.
    for seen in ["a", "b"] {
        let unknown = op(1, set_if(Some("a"), "b", false), 3, None);
        assert!(check(&[a.clone(), unknown, op(2, get(Some(seen)), 4, Some(5))]).is_ok());
    }
    let unknown = op(1, set_if(Some("x"), "b", false), 3, None);
    assert!(check(&[a, unknown, op(2, get(Some("b")), 4, Some(5))]).is_err());
}

#[test]
fn a_write_cannot_take_effect_before_it_was_invoked() {
    assert!(check(&[
        op(1, get(Some("a")), 1, Some(2)),
        op(0, put("a"), 3, Some(4))
    ])
    .is_err());
}

#[test]
fn keys_are_checked_independently_and_the_bad_one_is_named() {
    let mut other = op(0, put("x"), 1, Some(2));
    other.key = "other".into();
    let violation = check(&[other, op(0, get(Some("ghost")), 3, Some(4))]).unwrap_err();
    assert_eq!(violation.key, "k");
    assert!(violation.to_string().contains("ghost"));
}

#[test]
fn a_long_concurrent_history_is_checked_quickly() {
    // 4 clients, 300 operations, heavy overlap: the memoised search must not blow up.
    let mut ops = Vec::new();
    let mut t = 0;
    let mut current: Option<String> = None;
    for i in 0..300u64 {
        let client = (i % 4) as usize;
        let (invoked, returned) = (t, t + 7);
        t += 2;
        if i % 3 == 0 {
            let v = format!("v{i}");
            ops.push(op(client, put(&v), invoked, Some(returned)));
            current = Some(v);
        } else {
            ops.push(op(client, get(current.as_deref()), invoked, Some(returned)));
        }
    }
    let started = std::time::Instant::now();
    assert!(check(&ops).is_ok());
    assert!(started.elapsed() < Duration::from_secs(10));
}

#[test]
fn the_recorder_orders_events_and_drops_failed_operations() {
    let mut h = History::new();
    let a = h.invoke(0, "k", put("a"));
    let r = h.invoke(1, "k", get(None));
    h.ok(a, None);
    h.ok(r, Some(Some("a".into())));
    let refused = h.invoke(2, "k", put("z"));
    h.failed(refused);
    let maybe = h.invoke(2, "k", put("m"));
    h.unknown(maybe);
    let ops = h.operations();
    assert_eq!(ops.len(), 3);
    assert_eq!((ops[0].invoked, ops[0].returned), (1, Some(3)));
    assert_eq!(ops[1].action, get(Some("a")));
    assert_eq!(ops[2].returned, None);
    assert_eq!(h.counts(), (2, 1));
    assert!(check(&ops).is_ok());
}
