use raft_core::RpcMessage;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

#[derive(Debug, thiserror::Error)]
pub enum CodecError {
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("encode/decode error: {0}")]
    Encoding(#[from] encoding::Error),
    #[error("frame exceeds max size ({0} bytes) - possible corrupt stream or malicious peer")]
    FrameTooLarge(u32),
}

/// Hard ceiling on a single frame's size. Without this, a corrupt length prefix
/// (or a malicious/buggy peer) could claim a multi-gigabyte frame and cause an
/// unbounded allocation - this turns that into a clean error instead of an OOM.
const MAX_FRAME_BYTES: u32 = 64 * 1024 * 1024; // 64 MiB, generous for log-entry batches

/// Writes one `RpcMessage` to the stream as [4-byte LE length][encoded message],
/// the same framing scheme as the WAL on-disk format (storage::wal) - same
/// reasoning applies: a fixed-width length prefix lets the reader know exactly
/// how many bytes to pull for one message without needing a delimiter.
pub async fn write_frame<W: AsyncWrite + Unpin>(
    writer: &mut W,
    msg: &RpcMessage,
) -> Result<(), CodecError> {
    let encoded = encoding::to_vec(msg)?;
    let len = encoded.len() as u32;
    writer.write_all(&len.to_le_bytes()).await?;
    writer.write_all(&encoded).await?;
    writer.flush().await?;
    Ok(())
}

/// Reads exactly one `RpcMessage` from the stream, blocking (asynchronously)
/// until a full frame has arrived. Returns `Ok(None)` on clean EOF (peer closed
/// the connection between frames, not mid-frame), so callers can distinguish
/// "peer hung up" from "the stream is actually broken".
pub async fn read_frame<R: AsyncRead + Unpin>(
    reader: &mut R,
) -> Result<Option<RpcMessage>, CodecError> {
    let mut len_buf = [0u8; 4];
    match reader.read_exact(&mut len_buf).await {
        Ok(_) => {}
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(CodecError::Io(e)),
    }

    let len = u32::from_le_bytes(len_buf);
    if len > MAX_FRAME_BYTES {
        return Err(CodecError::FrameTooLarge(len));
    }

    let mut payload = vec![0u8; len as usize];
    reader.read_exact(&mut payload).await?;
    // What an older build did not say yet is 0.
    let is_hello = payload.starts_with(&[0; 4]) && payload.len() >= OLDEST_HELLO_LEN;
    if is_hello && payload.len() < HELLO_LEN {
        payload.resize(HELLO_LEN, 0);
    }
    let msg = encoding::from_slice(&payload)?;
    Ok(Some(msg))
}

/// The number of the message, and the sender's node id.
const OLDEST_HELLO_LEN: usize = 4 + 4;
/// And the cluster versions it supports and allows.
const HELLO_LEN: usize = OLDEST_HELLO_LEN + 4 + 4;

#[cfg(test)]
mod tests {
    use super::*;
    use raft_core::{RequestVoteRequest, RpcMessage};
    use std::io::Cursor;

    /// Whatever arrives, the answer is a message or an error, never a crash.
    #[tokio::test]
    async fn damaged_frames_are_errors_or_messages_but_never_a_crash() {
        let entries = (1..=5)
            .map(|index| raft_core::LogEntry {
                term: 3,
                index,
                command: vec![index as u8; 40],
            })
            .collect();
        let message = RpcMessage::AppendEntries(raft_core::AppendEntriesRequest {
            term: 3,
            leader_id: 1,
            prev_log_index: 0,
            prev_log_term: 0,
            entries,
            leader_commit: 2,
            seq: 9,
        });
        let mut sound = Vec::new();
        write_frame(&mut sound, &message).await.unwrap();
        for at in 0..sound.len() {
            for value in [0x00, 0x7F, 0xFF, sound[at] ^ 1, sound[at] ^ 0x80] {
                let mut damaged = sound.clone();
                damaged[at] = value;
                let _ = read_frame(&mut Cursor::new(damaged)).await;
            }
            let _ = read_frame(&mut Cursor::new(&sound[..at])).await;
        }
    }

    #[tokio::test]
    async fn timeout_now_round_trips_through_the_codec() {
        use raft_core::TimeoutNowRequest;
        let mut buf = Vec::new();
        let msg = RpcMessage::TimeoutNow(TimeoutNowRequest {
            term: 7,
            leader_id: 3,
        });
        write_frame(&mut buf, &msg).await.unwrap();
        match read_frame(&mut Cursor::new(buf)).await.unwrap() {
            Some(RpcMessage::TimeoutNow(req)) => assert_eq!((req.term, req.leader_id), (7, 3)),
            other => panic!("{other:?}"),
        }
    }

    #[tokio::test]
    async fn a_snapshot_chunk_and_its_answer_round_trip_through_the_codec() {
        use raft_core::{InstallSnapshotRequest, InstallSnapshotResponse};
        let data: Vec<u8> = (0..=255u8).cycle().take(100_000).collect();
        let request = RpcMessage::InstallSnapshot(InstallSnapshotRequest {
            term: 4,
            leader_id: 2,
            last_included_index: 900,
            last_included_term: 3,
            offset: 65_536,
            total_len: 165_536,
            data: data.clone(),
            done: false,
            seq: 12,
        });
        let response = RpcMessage::InstallSnapshotResponse(InstallSnapshotResponse {
            term: 4,
            next_offset: 165_536,
            installed: true,
            last_included_index: 900,
            seq: 12,
        });

        let mut buf = Vec::new();
        write_frame(&mut buf, &request).await.unwrap();
        write_frame(&mut buf, &response).await.unwrap();
        let mut cursor = Cursor::new(buf);

        match read_frame(&mut cursor).await.unwrap().unwrap() {
            RpcMessage::InstallSnapshot(req) => {
                assert_eq!(
                    (req.last_included_index, req.offset, req.seq),
                    (900, 65_536, 12)
                );
                assert_eq!(req.data, data, "the chunk's bytes arrive untouched");
                assert!(!req.done);
            }
            other => panic!("decoded wrong variant: {other:?}"),
        }
        match read_frame(&mut cursor).await.unwrap().unwrap() {
            RpcMessage::InstallSnapshotResponse(resp) => {
                assert!(resp.installed);
                assert_eq!(resp.next_offset, 165_536);
            }
            other => panic!("decoded wrong variant: {other:?}"),
        }
    }

    #[tokio::test]
    async fn round_trips_a_message_through_the_codec() {
        let msg = RpcMessage::RequestVote(RequestVoteRequest {
            term: 7,
            candidate_id: 3,
            last_log_index: 42,
            last_log_term: 6,
        });

        let mut buf = Vec::new();
        write_frame(&mut buf, &msg).await.unwrap();

        let mut cursor = Cursor::new(buf);
        let decoded = read_frame(&mut cursor).await.unwrap().unwrap();

        match decoded {
            RpcMessage::RequestVote(req) => {
                assert_eq!(req.term, 7);
                assert_eq!(req.candidate_id, 3);
                assert_eq!(req.last_log_index, 42);
            }
            _ => panic!("decoded wrong variant"),
        }
    }

    #[tokio::test]
    async fn read_frame_returns_none_on_clean_eof() {
        let mut cursor = Cursor::new(Vec::<u8>::new());
        let result = read_frame(&mut cursor).await.unwrap();
        assert!(result.is_none());
    }

    #[tokio::test]
    async fn rejects_frame_claiming_size_over_the_limit() {
        let mut buf = Vec::new();
        buf.extend_from_slice(&(MAX_FRAME_BYTES + 1).to_le_bytes());
        let mut cursor = Cursor::new(buf);
        let result = read_frame(&mut cursor).await;
        assert!(matches!(result, Err(CodecError::FrameTooLarge(_))));
    }

    /// One message of every kind that Phase 60 had, in the order of their numbers, but for `Hello`.
    fn messages() -> Vec<RpcMessage> {
        use raft_core::*;
        let entry = LogEntry {
            term: 2,
            index: 6,
            command: vec![2, 0, 0, 0],
        };
        vec![
            RpcMessage::RequestVote(RequestVoteRequest {
                term: 7,
                candidate_id: 3,
                last_log_index: 42,
                last_log_term: 6,
            }),
            RpcMessage::RequestVoteResponse(RequestVoteResponse {
                term: 7,
                vote_granted: true,
            }),
            RpcMessage::AppendEntries(AppendEntriesRequest {
                term: 7,
                leader_id: 3,
                prev_log_index: 5,
                prev_log_term: 1,
                entries: vec![entry],
                leader_commit: 4,
                seq: 99,
            }),
            RpcMessage::AppendEntriesResponse(AppendEntriesResponse {
                term: 7,
                success: false,
                conflict_index: Some(3),
                match_index: 0,
                seq: 99,
            }),
            RpcMessage::PreVote(PreVoteRequest {
                term: 8,
                candidate_id: 3,
                last_log_index: 42,
                last_log_term: 6,
            }),
            RpcMessage::PreVoteResponse(PreVoteResponse {
                term: 7,
                vote_granted: false,
                request_term: 8,
            }),
            RpcMessage::InstallSnapshot(InstallSnapshotRequest {
                term: 7,
                leader_id: 3,
                last_included_index: 40,
                last_included_term: 6,
                offset: 100,
                total_len: 103,
                data: vec![1, 2, 3],
                done: true,
                seq: 99,
            }),
            RpcMessage::InstallSnapshotResponse(InstallSnapshotResponse {
                term: 7,
                next_offset: 103,
                installed: true,
                last_included_index: 40,
                seq: 99,
            }),
            RpcMessage::TimeoutNow(TimeoutNowRequest {
                term: 7,
                leader_id: 3,
            }),
            RpcMessage::ReadIndex(ReadIndexRequest { id: 5 }),
            RpcMessage::ReadIndexResponse(ReadIndexResponse {
                id: 5,
                read_index: Some(41),
            }),
        ]
    }

    /// Byte for byte what Phase 60 sent, so that a cluster can be upgraded from it one node at a
    /// time.
    #[tokio::test]
    async fn messages_are_sent_as_before() {
        let before = [
            "20000000010000000700000000000000030000002a000000000000000600000000000000",
            "0d00000002000000070000000000000001",
            "54000000030000000700000000000000030000000500000000000000010000000000000001000000000000000200000000000000060000000000000004000000000000000200000004000000000000006300000000000000",
            "260000000400000007000000000000000001030000000000000000000000000000006300000000000000",
            "20000000050000000800000000000000030000002a000000000000000600000000000000",
            "15000000060000000700000000000000000800000000000000",
            "440000000700000007000000000000000300000028000000000000000600000000000000640000000000000067000000000000000300000000000000010203016300000000000000",
            "2500000008000000070000000000000067000000000000000128000000000000006300000000000000",
            "1000000009000000070000000000000003000000",
            "0c0000000a0000000500000000000000",
            "150000000b0000000500000000000000012900000000000000",
        ];
        for (number, (msg, before)) in (1u32..).zip(messages().iter().zip(before)) {
            let mut sent = Vec::new();
            write_frame(&mut sent, msg).await.unwrap();
            let hex: String = sent.iter().map(|b| format!("{b:02x}")).collect();
            assert_eq!(hex, before, "{msg:?}");
            assert_eq!(sent[4..8], number.to_le_bytes());
            let read = read_frame(&mut Cursor::new(sent)).await.unwrap().unwrap();
            assert_eq!(format!("{read:?}"), format!("{msg:?}"));
        }
    }

    #[tokio::test]
    async fn an_older_node_says_hello_without_a_version_and_a_newer_one_may_say_more() {
        // As Phase 60 sends it: length, message 0, node 3.
        let old = [8, 0, 0, 0, 0, 0, 0, 0, 3, 0, 0, 0];
        let read = read_frame(&mut Cursor::new(old)).await.unwrap().unwrap();
        assert!(matches!(
            read,
            RpcMessage::Hello {
                node_id: 3,
                supports: 0,
                allows: 0
            }
        ));

        let hello = RpcMessage::Hello {
            node_id: 3,
            supports: 7,
            allows: 6,
        };
        let mut sent = Vec::new();
        write_frame(&mut sent, &hello).await.unwrap();
        // It starts the same: that is all an older node reads.
        assert_eq!(sent[4..12], old[4..]);
        assert_eq!(sent.len(), 4 + HELLO_LEN);
        // From a build after this one, with something more to say.
        sent[0] += 4;
        sent.extend_from_slice(&[9; 4]);
        let read = read_frame(&mut Cursor::new(sent)).await.unwrap().unwrap();
        assert_eq!(format!("{read:?}"), format!("{hello:?}"));

        // Too short even for a node id: damaged, not node 0.
        let cut = [6, 0, 0, 0, 0, 0, 0, 0, 3, 0];
        assert!(read_frame(&mut Cursor::new(cut)).await.is_err());
    }
}
