//! A backup's file as the body of an HTTP response, read a piece at a time as the client takes
//! it: however large it is, only a few pieces are in memory.

use crate::cluster::BackupFile;
use axum::body::{Body, Bytes};
use futures_core::Stream;
use raft_core::SnapshotSource;
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::sync::mpsc;

const PIECE: usize = 256 * 1024;

/// A client that takes nothing at all for this long is given up on. Until then its backup keeps
/// a file on the node's disk and stands in the way of the next backup.
pub const STALLED_AFTER: Duration = Duration::from_secs(60);

struct Pieces(mpsc::Receiver<io::Result<Bytes>>);

impl Stream for Pieces {
    type Item = io::Result<Bytes>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.0.poll_recv(cx)
    }
}

/// The length of the backup's file and a body that sends it. The file is deleted when all of it
/// has been handed over, when the client goes away, or when it takes nothing for `stalled_after`.
///
/// Send the length along: a body that ends early for one of those reasons then breaks the
/// connection off instead of looking complete.
pub fn body(backup: BackupFile, stalled_after: Duration) -> (u64, Body) {
    let length = backup.file.total_len();
    let (pieces, receiver) = mpsc::channel(2);
    tokio::spawn(send(Arc::new(backup), length, pieces, stalled_after));
    (length, Body::from_stream(Pieces(receiver)))
}

async fn send(
    backup: Arc<BackupFile>,
    length: u64,
    pieces: mpsc::Sender<io::Result<Bytes>>,
    stalled_after: Duration,
) {
    let mut offset = 0;
    while offset < length {
        let want = PIECE.min((length - offset) as usize);
        let source = backup.clone();
        let read = tokio::task::spawn_blocking(move || source.file.read_at(offset, want))
            .await
            .unwrap_or_else(|e| Err(io::Error::other(e)));
        let failed = read.is_err();
        if let Err(error) = &read {
            tracing::error!(%error, "a backup could not be read while it was being sent");
        }
        match pieces
            .send_timeout(read.map(Bytes::from), stalled_after)
            .await
        {
            Ok(()) if !failed => offset += want as u64,
            Ok(()) => return,
            Err(mpsc::error::SendTimeoutError::Closed(_)) => {
                tracing::warn!(
                    offset,
                    length,
                    "the client left before it had the whole backup"
                );
                return;
            }
            Err(mpsc::error::SendTimeoutError::Timeout(_)) => {
                tracing::warn!(
                    offset,
                    length,
                    "a backup's client takes no more data - giving up"
                );
                return;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::to_bytes;
    use std::path::PathBuf;
    use std::time::Instant;

    struct TestDir(PathBuf);

    impl TestDir {
        fn new(name: &str) -> Self {
            let dir = std::env::temp_dir().join(format!("quorum-{name}-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&dir);
            std::fs::create_dir_all(&dir).unwrap();
            Self(dir)
        }
        /// A backup of a few megabytes, so that its body is many pieces.
        fn backup(&self) -> BackupFile {
            let mut state = storage::KvStore::new();
            for n in 0..40u8 {
                let command = storage::Command::Put {
                    key: n.to_string(),
                    value: vec![n; 100_000],
                };
                state.apply_entry(u64::from(n) + 1, &command);
            }
            BackupFile::for_tests(&self.0, state)
        }
        fn is_empty(&self) -> bool {
            std::fs::read_dir(&self.0).unwrap().next().is_none()
        }
        async fn empties(&self) {
            let end = Instant::now() + Duration::from_secs(20);
            while !self.is_empty() {
                assert!(Instant::now() < end, "the backup's file was not deleted");
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
    }

    impl Drop for TestDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    #[tokio::test]
    async fn the_body_is_the_file_and_the_file_goes_when_it_is_sent() {
        let dir = TestDir::new("stream-whole");
        let backup = dir.backup();
        let expected = backup
            .file
            .read_at(0, backup.file.total_len() as usize)
            .unwrap();
        let (length, body) = body(backup, STALLED_AFTER);
        let sent = to_bytes(body, usize::MAX).await.unwrap();
        assert_eq!(length, expected.len() as u64);
        assert!(sent == expected, "the bytes differ");
        dir.empties().await;
    }

    #[tokio::test]
    async fn a_client_that_takes_nothing_is_given_up_on_and_does_not_see_a_whole_backup() {
        let dir = TestDir::new("stream-stalled");
        let (length, body) = body(dir.backup(), Duration::from_millis(50));
        dir.empties().await;
        let sent = to_bytes(body, usize::MAX).await.unwrap();
        assert!((sent.len() as u64) < length);
    }

    #[tokio::test]
    async fn a_client_that_leaves_ends_it_at_once() {
        let dir = TestDir::new("stream-left");
        let (_, body) = body(dir.backup(), Duration::from_secs(3600));
        assert!(!dir.is_empty());
        drop(body);
        dir.empties().await;
    }
}
