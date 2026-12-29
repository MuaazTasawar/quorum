pub mod backup;
pub mod base64;
mod checksum;
#[cfg(test)]
mod damage_tests;
pub mod hard_state;
pub mod keys;
pub mod kv_store;
pub mod listing;
pub mod lock;
pub mod log_rewrite;
pub mod persistence;
pub mod snapshot;
pub mod snapshot_file;
pub mod transaction;
pub mod wal;

pub use backup::{inspect_backup, restore_backup, BackupContents, RestoreError};
pub use hard_state::{load_hard_state, save_hard_state, HardStateError};
pub use keys::{validate_key, KeyError, MAX_KEY_BYTES};
pub use kv_store::{
    ApplyOutcome, ClientSession, Command, CommandError, FrozenState, KvStore,
    MAX_EXPIRED_PER_ENTRY, MAX_SESSIONS, MAX_UNACKNOWLEDGED_PER_SESSION,
};
pub use listing::{ListedKey, Listing, Page};
pub use lock::{DirLock, LockError, LOCK_FILE};
pub use log_rewrite::{LogRewrite, RewrittenLog};
pub use persistence::{
    Persistence, PersistenceError, Recovered, RecoveredSnapshot, HARD_STATE_FILE, WAL_FILE,
};
pub use snapshot::{
    decode_snapshot, encode_snapshot, load_snapshot, peek_snapshot_metadata, save_snapshot,
    write_snapshot_bytes, PreparedSnapshot, SnapshotError, SnapshotMetadata, SNAPSHOT_FILE,
    SNAPSHOT_FORMAT_VERSION,
};
pub use snapshot_file::{
    decode_snapshot_file, remove_partials_through, PartialSnapshot, SnapshotFile,
};
pub use transaction::{
    validate_ttl_ms, Check, Expected, Transaction, TransactionError, TtlError, Write,
    MAX_TRANSACTION_OPERATIONS, MAX_TTL_MS, MIN_TTL_MS,
};
pub use wal::{Wal, WalError, WalFormat, WalRecovery, WAL_FORMAT_VERSION};
