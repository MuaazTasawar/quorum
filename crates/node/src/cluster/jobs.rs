//! Snapshot work that takes time in proportion to the size of the state (encoding, writing,
//! reading, checking, decoding), done away from the event loop.
//!
//! While the loop is busy the node answers nobody: a leader sends no heartbeats and is replaced,
//! a client waits. So the loop only starts such work and is told when it is finished. The work
//! never touches the node's own state: it is given what it needs, writes at most a temporary
//! file, and returns a result. Whether that result is still wanted, and putting it into effect,
//! is decided by the loop.
//!
//! Jobs run one at a time, in the order they were started, and the next one starts only after
//! the loop has dealt with the result of the one before. So a job that reads the snapshot file
//! never overlaps with the loop replacing it.

use super::*;
use std::collections::VecDeque;
use storage::{PreparedSnapshot, SnapshotMetadata};

pub(super) type Job = Box<dyn FnOnce() -> JobResult + Send>;

/// What a finished job hands back to the event loop.
pub(super) enum JobResult {
    /// This node's own snapshot through `index` is on disk, under a temporary name.
    Written {
        index: u64,
        result: Result<PreparedSnapshot, String>,
        took: std::time::Duration,
    },
    /// The snapshot file was read (and checked) to send it to followers.
    Loaded(Result<(SnapshotMetadata, storage::SnapshotFile), String>),
    /// A snapshot from the leader was checked, decoded and written under a temporary name.
    Received(Result<ReceivedSnapshot, String>),
    /// State that was replaced has been freed.
    Freed,
}

pub(super) struct ReceivedSnapshot {
    pub prepared: PreparedSnapshot,
    pub metadata: SnapshotMetadata,
    pub state: KvStore,
}

/// Runs jobs one at a time.
pub(super) struct Jobs {
    runner: Runner,
    queue: VecDeque<Job>,
    running: bool,
    done_tx: mpsc::UnboundedSender<JobResult>,
    done_rx: mpsc::UnboundedReceiver<JobResult>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Runner {
    /// On tokio's threads for blocking work.
    BlockingThreads,
    /// Nowhere until a test says so ([`Jobs::run_next`]): for tests that drive the cluster by
    /// hand, without a runtime.
    #[cfg(test)]
    ByHand,
}

impl Jobs {
    pub(super) fn new(runner: Runner) -> Self {
        let (done_tx, done_rx) = mpsc::unbounded_channel();
        Self {
            runner,
            queue: VecDeque::new(),
            running: false,
            done_tx,
            done_rx,
        }
    }

    pub(super) fn submit(&mut self, job: Job) {
        self.queue.push_back(job);
        self.start_next();
    }

    /// The next result. Deal with it, then call [`finished`](Self::finished).
    pub(super) async fn done(&mut self) -> JobResult {
        self.done_rx
            .recv()
            .await
            .expect("this struct holds a sender, so the channel stays open")
    }

    /// The result of the last job has been dealt with: the next may start.
    pub(super) fn finished(&mut self) {
        self.running = false;
        self.start_next();
    }

    fn start_next(&mut self) {
        if self.running {
            return;
        }
        match self.runner {
            Runner::BlockingThreads => {
                let Some(job) = self.queue.pop_front() else {
                    return;
                };
                self.running = true;
                let done = self.done_tx.clone();
                tokio::task::spawn_blocking(move || {
                    // Fails only if the node has stopped meanwhile.
                    let _ = done.send(job());
                });
            }
            #[cfg(test)]
            Runner::ByHand => {}
        }
    }

    /// Runs the oldest waiting job now, on this thread.
    #[cfg(test)]
    pub(super) fn run_next(&mut self) -> Option<JobResult> {
        self.queue.pop_front().map(|job| job())
    }
}

/// Runs a job's work and turns a panic into an error, so that the loop always hears back: a job
/// that vanished would block every later one for as long as the node runs.
pub(super) fn guarded<T>(
    work: impl FnOnce() -> Result<T, storage::SnapshotError>,
) -> Result<T, String> {
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(work)) {
        Ok(result) => result.map_err(|e| e.to_string()),
        Err(_) => Err("the snapshot work panicked".to_string()),
    }
}
