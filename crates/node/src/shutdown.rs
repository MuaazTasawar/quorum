//! Stopping when asked to.
//!
//! `docker stop`, systemd and Kubernetes ask a process to stop with SIGTERM and kill it when it
//! has not ended some seconds later. A process that is a container's first one (PID 1) does not
//! end on SIGTERM by itself, as others do: without this, every stop took the whole grace period
//! and ended in a kill.
//!
//! There is nothing to save on the way out: whatever a node has answered for is already on disk,
//! or it could not survive a crash either. So a node stops at once, after giving the requests it
//! was working on their answer.

use std::time::Duration;

/// How long requests in progress get to receive their answer once the node stops.
pub const ANSWER_TIME: Duration = Duration::from_secs(1);

/// Listens for requests to stop, from the moment it is made.
pub struct StopSignal {
    #[cfg(unix)]
    terminate: tokio::signal::unix::Signal,
    #[cfg(unix)]
    interrupt: tokio::signal::unix::Signal,
    #[cfg(windows)]
    ctrl_c: tokio::signal::windows::CtrlC,
}

impl StopSignal {
    /// Must be called inside a tokio runtime.
    pub fn new() -> std::io::Result<Self> {
        #[cfg(unix)]
        {
            use tokio::signal::unix::{signal, SignalKind};
            Ok(Self {
                terminate: signal(SignalKind::terminate())?,
                interrupt: signal(SignalKind::interrupt())?,
            })
        }
        #[cfg(windows)]
        Ok(Self {
            ctrl_c: tokio::signal::windows::ctrl_c()?,
        })
    }

    /// Returns, with the signal's name, once the node has been asked to stop.
    pub async fn received(&mut self) -> &'static str {
        #[cfg(unix)]
        tokio::select! {
            _ = self.terminate.recv() => "SIGTERM",
            _ = self.interrupt.recv() => "SIGINT",
        }
        #[cfg(windows)]
        {
            self.ctrl_c.recv().await;
            "Ctrl-C"
        }
    }
}
