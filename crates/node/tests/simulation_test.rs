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

use common::linearizability::{check, Action, History, Pending};
use common::TestCluster;
use node::cluster::{ClientCommandResult, QueryResult};
use node::config::ReadMode;
use raft_core::NodeId;
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use storage::Command;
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
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .unwrap();
    raft_core::clock::set_thread_clock(|| tokio::time::Instant::now().into_std());
    raft_core::clock::seed_thread_rng(seed);
    let run = runtime.block_on(run_simulation(seed, plan));
    raft_core::clock::reset_thread();
    run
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
        if roll < 50 {
            if ctx.plan.read_mode == ReadMode::AnyNode {
                // Any node will do, and it says nothing about who leads.
                let mut node = ctx.ids[rng.gen_range(0..ctx.ids.len())];
                read(&ctx, &mut node, &key).await;
            } else {
                read(&ctx, &mut leader, &key).await;
            }
            continue;
        }
        let action = if roll < 88 {
            written += 1;
            Action::Put(format!("c{}-{written}", ctx.id))
        } else {
            Action::Delete
        };
        let command = match &action {
            Action::Put(v) => Command::Put {
                key: key.clone(),
                value: v.as_bytes().to_vec(),
            },
            _ => Command::Delete { key: key.clone() },
        };
        let command = match session {
            Some(client_id) => {
                seq += 1;
                Command::Session {
                    client_id,
                    seq,
                    first_unanswered: seq,
                    command: Box::new(command),
                }
            }
            None => command,
        };
        let pending = ctx.history.lock().unwrap().invoke(ctx.id, &key, action);
        write(&ctx, &mut leader, command, pending, session.is_some()).await;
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

async fn write(
    ctx: &ClientCtx,
    leader: &mut NodeId,
    command: Command,
    pending: Pending,
    resend_unknown: bool,
) {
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
                    Attempt::Done(())
                }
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
            Attempt::Done(()) => {
                ctx.history.lock().unwrap().ok(pending, None);
                return;
            }
            Attempt::Elsewhere { hint } => {
                *leader = next_target(ctx, *leader, hint);
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            Attempt::Unknown => {
                maybe_applied = true;
                // A node that did not answer is not worth asking first next time.
                *leader = next_target(ctx, *leader, None);
                if !resend_unknown {
                    ctx.history.lock().unwrap().unknown(pending);
                    return;
                }
            }
        }
    }
    let mut history = ctx.history.lock().unwrap();
    if maybe_applied {
        history.unknown(pending);
    } else {
        history.failed(pending);
    }
}

async fn read(ctx: &ClientCtx, leader: &mut NodeId, key: &str) {
    let pending = ctx
        .history
        .lock()
        .unwrap()
        .invoke(ctx.id, key, Action::Get(None));
    for _ in 0..ctx.ids.len() * 3 {
        let receiver = ctx.cluster.lock().await.try_query(*leader, key);
        let attempt = match receiver {
            None => Attempt::Elsewhere { hint: None },
            Some(rx) => match tokio::time::timeout(ctx.plan.request_timeout, rx).await {
                Ok(Ok(QueryResult::Value(v))) => {
                    Attempt::Done(v.map(|b| String::from_utf8(b).unwrap()))
                }
                Ok(Ok(QueryResult::FollowerValue(v))) => {
                    ctx.follower_reads.fetch_add(1, Ordering::Relaxed);
                    Attempt::Done(v.map(|b| String::from_utf8(b).unwrap()))
                }
                Ok(Ok(QueryResult::NotLeader { leader_hint })) => {
                    Attempt::Elsewhere { hint: leader_hint }
                }
                Ok(Ok(QueryResult::Overloaded)) => Attempt::Elsewhere { hint: None },
                Ok(Err(_)) | Err(_) => Attempt::Elsewhere { hint: None },
            },
        };
        match attempt {
            Attempt::Done(value) => {
                ctx.history.lock().unwrap().ok(pending, Some(value));
                return;
            }
            Attempt::Elsewhere { hint } => {
                *leader = next_target(ctx, *leader, hint);
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            // A read changes nothing, so a lost answer is just "try elsewhere".
            Attempt::Unknown => unreachable!("reads never report an unknown outcome"),
        }
    }
    // A read that never got an answer tells nothing.
    ctx.history.lock().unwrap().failed(pending);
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
                    c.restart(id).await;
                    stamp(&mut log, format!("restart node {id}"));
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
        println!(
            "seed {seed}: linearizable; {reads} reads and {writes} writes answered, \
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
