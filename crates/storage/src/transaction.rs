//! Several checks and writes that take effect together or not at all.
//!
//! A transaction is one log entry. Every node applies it in one step, between two reads, so no
//! reader sees some of its writes without the others, and whether its checks hold is decided
//! at its place in the log: alike on every node, with nothing in between the checks and the
//! writes. Compare-and-set is the transaction with one check and one write of the same key.

use crate::keys::{validate_key, KeyError};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;

/// The most checks and writes, counted together, one transaction may hold. Applying it is one
/// step during which the node does nothing else.
pub const MAX_TRANSACTION_OPERATIONS: usize = 128;

/// The shortest time after which a key may expire, in milliseconds. Keys that expire are removed
/// through the log, once per heartbeat at most, so less than this would promise too much.
pub const MIN_TTL_MS: u64 = 1000;
/// The longest: ten years.
pub const MAX_TTL_MS: u64 = 10 * 366 * 24 * 60 * 60 * 1000;

/// What a key must hold for a transaction to go through. APPEND-ONLY, like `Command`: the
/// variant's position is part of the on-disk and on-wire encoding.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Expected {
    /// The key does not exist.
    Absent,
    /// The key exists, whatever it holds.
    Present,
    /// The key holds exactly these bytes.
    Value(Vec<u8>),
}

impl Expected {
    /// Whether a key holding `current` (`None`: it does not exist) is as expected.
    pub fn holds(&self, current: Option<&[u8]>) -> bool {
        match self {
            Expected::Absent => current.is_none(),
            Expected::Present => current.is_some(),
            Expected::Value(value) => current == Some(value.as_slice()),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Check {
    pub key: String,
    pub expected: Expected,
}

/// Sets a key to `value`, or deletes it (`None`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Write {
    pub key: String,
    pub value: Option<Vec<u8>>,
}

/// If every check holds, all the writes are made; otherwise none is.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Transaction {
    pub checks: Vec<Check>,
    pub writes: Vec<Write>,
}

/// Why a transaction can never be accepted.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum TransactionError {
    #[error("a transaction needs at least one write")]
    NoWrites,
    #[error("a transaction may hold at most {max} checks and writes together, this one has {len}")]
    TooManyOperations { len: usize, max: usize },
    #[error("invalid key: {0}")]
    Key(#[from] KeyError),
    /// Which of the two would win is anyone's guess, so neither does.
    #[error("the key {0:?} is written more than once")]
    WrittenTwice(String),
}

/// A key may not expire after this many milliseconds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("a key may expire after {MIN_TTL_MS} ms (one second) to {MAX_TTL_MS} ms (ten years), not after {0} ms")]
pub struct TtlError(pub u64);

/// Checks how long a key is to live. The server does so for every request, and the client before
/// sending one.
pub fn validate_ttl_ms(ttl_ms: u64) -> Result<(), TtlError> {
    if (MIN_TTL_MS..=MAX_TTL_MS).contains(&ttl_ms) {
        Ok(())
    } else {
        Err(TtlError(ttl_ms))
    }
}

impl Transaction {
    /// Checks everything that does not depend on a server's settings. The server does so for
    /// every request, and the client before sending one.
    pub fn validate(&self) -> Result<(), TransactionError> {
        if self.writes.is_empty() {
            return Err(TransactionError::NoWrites);
        }
        let len = self.checks.len() + self.writes.len();
        if len > MAX_TRANSACTION_OPERATIONS {
            return Err(TransactionError::TooManyOperations {
                len,
                max: MAX_TRANSACTION_OPERATIONS,
            });
        }
        for check in &self.checks {
            validate_key(&check.key)?;
        }
        let mut written = HashSet::new();
        for write in &self.writes {
            validate_key(&write.key)?;
            if !written.insert(write.key.as_str()) {
                return Err(TransactionError::WrittenTwice(write.key.clone()));
            }
        }
        Ok(())
    }

    /// The bytes of all its keys and values, compared ones included: what it adds to the log.
    pub fn size(&self) -> usize {
        let checks = self.checks.iter().map(|c| {
            c.key.len()
                + match &c.expected {
                    Expected::Value(value) => value.len(),
                    Expected::Absent | Expected::Present => 0,
                }
        });
        let writes = self
            .writes
            .iter()
            .map(|w| w.key.len() + w.value.as_ref().map_or(0, Vec::len));
        checks.chain(writes).sum()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn write(key: &str) -> Write {
        Write {
            key: key.into(),
            value: Some(b"v".to_vec()),
        }
    }

    fn check(key: &str) -> Check {
        Check {
            key: key.into(),
            expected: Expected::Absent,
        }
    }

    #[test]
    fn a_value_is_compared_byte_for_byte_and_empty_is_not_absent() {
        let (some, empty) = (b"a".to_vec(), Vec::new());
        assert!(Expected::Absent.holds(None));
        assert!(!Expected::Absent.holds(Some(&empty)));
        assert!(Expected::Present.holds(Some(&empty)));
        assert!(!Expected::Present.holds(None));
        assert!(Expected::Value(some.clone()).holds(Some(&some)));
        assert!(!Expected::Value(some).holds(Some(&empty)));
        assert!(!Expected::Value(empty).holds(None));
    }

    #[test]
    fn what_can_never_be_accepted_is_refused() {
        let refused = |checks: Vec<Check>, writes: Vec<Write>| {
            Transaction { checks, writes }.validate().unwrap_err()
        };
        assert_eq!(
            refused(vec![check("a")], vec![]),
            TransactionError::NoWrites
        );
        assert_eq!(
            refused(vec![], vec![write("a"), write("b"), write("a")]),
            TransactionError::WrittenTwice("a".into())
        );
        assert!(matches!(
            refused(vec![], vec![write("")]),
            TransactionError::Key(KeyError::Empty)
        ));
        assert!(matches!(
            refused(vec![check("a\n")], vec![write("a")]),
            TransactionError::Key(KeyError::ControlCharacter { .. })
        ));
    }

    #[test]
    fn checks_and_writes_count_together_toward_the_limit() {
        let with = |checks: usize| Transaction {
            checks: vec![check("a"); checks],
            writes: vec![write("a")],
        };
        assert_eq!(with(MAX_TRANSACTION_OPERATIONS - 1).validate(), Ok(()));
        assert_eq!(
            with(MAX_TRANSACTION_OPERATIONS).validate(),
            Err(TransactionError::TooManyOperations {
                len: MAX_TRANSACTION_OPERATIONS + 1,
                max: MAX_TRANSACTION_OPERATIONS
            })
        );
    }

    #[test]
    fn the_size_counts_every_key_and_value() {
        let transaction = Transaction {
            checks: vec![
                check("ab"),
                Check {
                    key: "c".into(),
                    expected: Expected::Value(vec![0; 10]),
                },
            ],
            writes: vec![
                write("def"),
                Write {
                    key: "g".into(),
                    value: None,
                },
            ],
        };
        assert_eq!(transaction.size(), 2 + (1 + 10) + (3 + 1) + 1);
    }
}
