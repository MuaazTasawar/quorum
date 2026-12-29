//! Work that takes time in proportion to the size of the state or of the log (encoding, writing,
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
    /// This node's data file holds everything through `index`.
    Checkpointed {
        index: u64,
        result: Result<storage::Saved, String>,
        took: std::time::Duration,
    },
    /// A read could not be answered because of what is on the disk.
    ReadFailed(String),
    /// The snapshot file was read (and checked) to send it to followers.
    Loaded(Result<(SnapshotMetadata, storage::SnapshotFile), String>),
    /// A snapshot from the leader was checked, decoded and written under a temporary name.
    Received(Result<ReceivedSnapshot, String>),
    /// A log file without the entries through `upto` is on disk, under a temporary name.
    LogRewritten {
        upto: u64,
        /// How many times it has been extended by what was appended meanwhile.
        extended: u32,
        result: Result<storage::RewrittenLog, String>,
    },
    /// The log entries from `first` through `last` are in a file.
    LogStored {
        first: u64,
        last: u64,
        result: Result<storage::StoredLog, String>,
    },
    /// A backup for a client is on disk, under a temporary name.
    BackupWritten(Result<BackupFile, String>),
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
    /// For simulations: how long a job takes on their clock, which stands still while it runs.
    pub(super) simulated_time: Option<std::time::Duration>,
    /// The result being dealt with is that of a job in the queue, not of one beside it.
    from_queue: bool,
    done_tx: mpsc::UnboundedSender<Done>,
    done_rx: mpsc::UnboundedReceiver<Done>,
}

struct Done {
    result: JobResult,
    from_queue: bool,
}

/// For work that is not a job to tell the event loop something.
#[derive(Clone)]
pub(super) struct Reporter(mpsc::UnboundedSender<Done>);

impl Reporter {
    pub(super) fn report(&self, result: JobResult) {
        // Fails only if the node has stopped meanwhile.
        let _ = self.0.send(Done {
            result,
            from_queue: false,
        });
    }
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
            simulated_time: None,
            from_queue: false,
            done_tx,
            done_rx,
        }
    }

    pub(super) fn submit(&mut self, job: Job) {
        self.queue.push_back(job);
        self.start_next();
    }

    /// Before any that are waiting: for work that is the continuation of the last job.
    pub(super) fn submit_next(&mut self, job: Job) {
        self.queue.push_front(job);
        self.start_next();
    }

    /// Runs a job beside the queue: for one that reads the data file, which any number may do while
    /// it is written to, and that can take so long that checkpoints must not wait for it.
    pub(super) fn submit_beside(&mut self, job: Job) {
        match self.runner {
            Runner::BlockingThreads => {
                Self::spawn(job, self.simulated_time, self.reporter(), false)
            }
            #[cfg(test)]
            Runner::ByHand => self.queue.push_back(job),
        }
    }

    pub(super) fn is_simulated(&self) -> bool {
        self.simulated_time.is_some()
    }

    pub(super) fn reporter(&self) -> Reporter {
        Reporter(self.done_tx.clone())
    }

    /// The next result. Deal with it, then call [`finished`](Self::finished).
    pub(super) async fn done(&mut self) -> JobResult {
        let done = self.done_rx.recv().await;
        let done = done.expect("this struct holds a sender, so the channel stays open");
        self.from_queue = done.from_queue;
        done.result
    }

    /// The result of the last job has been dealt with: the next may start.
    pub(super) fn finished(&mut self) {
        if !std::mem::take(&mut self.from_queue) {
            return;
        }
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
                Self::spawn(job, self.simulated_time, self.reporter(), true);
            }
            #[cfg(test)]
            Runner::ByHand => {}
        }
    }

    fn spawn(
        job: Job,
        simulated_time: Option<std::time::Duration>,
        done: Reporter,
        from_queue: bool,
    ) {
        // Sending fails only if the node has stopped meanwhile.
        let done = done.0;
        let Some(time) = simulated_time else {
            tokio::task::spawn_blocking(move || {
                let result = job();
                let _ = done.send(Done { result, from_queue });
            });
            return;
        };
        tokio::spawn(async move {
            if let Ok(result) = tokio::task::spawn_blocking(job).await {
                tokio::time::sleep(time).await;
                let _ = done.send(Done { result, from_queue });
            }
        });
    }

    /// Runs the oldest waiting job now, on this thread.
    #[cfg(test)]
    pub(super) fn run_next(&mut self) -> Option<JobResult> {
        self.queue.pop_front().map(|job| job())
    }
}

/// Runs a job's work and turns a panic into an error, so that the loop always hears back: a job
/// that vanished would block every later one for as long as the node runs.
pub(super) fn guarded<T, E: std::fmt::Display>(
    work: impl FnOnce() -> Result<T, E>,
) -> Result<T, String> {
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(work)) {
        Ok(result) => result.map_err(|e| e.to_string()),
        Err(_) => Err("the work panicked".to_string()),
    }
}
