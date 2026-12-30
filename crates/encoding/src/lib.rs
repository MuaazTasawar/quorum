//! How values become bytes: in the log, in snapshots, and in messages between nodes.
//!
//! Every byte here is written down on the disks of existing clusters, so the format is fixed. It
//! is the one the `bincode` library, version 1, had by default, which Quorum used before:
//!
//! - numbers: little-endian, in as many bytes as their type has; `bool`: one byte, 0 or 1;
//! - text, byte strings, lists and maps: their length as a `u64`, then what is in them;
//! - `Option`: one byte, 0 or 1, then the value if there is one;
//! - structs and tuples: their fields in order, with nothing between them;
//! - enums: the position of the variant as a `u32`, then its fields.
//!
//! Nothing says what a value is, so it can only be read by who knows. Hence two rules for every
//! type that is stored or sent: fields are never added, removed or moved without a new version of
//! what they are part of, and new enum variants go at the end.
//!
//! Types this format could hold but Quorum does not use (`char`, floating point and 128-bit
//! numbers) are refused.

mod de;
mod ser;

pub use de::{from_reader, from_slice};
pub use ser::{encoded_size, to_vec, to_writer};

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("it ends in the middle of a value")]
    TooShort,
    #[error("{found} is not a valid {what}")]
    Invalid { what: &'static str, found: u64 },
    #[error("a text is not valid UTF-8")]
    NotUtf8,
    #[error("a list or map of unknown length cannot be encoded")]
    UnknownLength,
    #[error("{0} cannot be encoded or decoded")]
    Unsupported(&'static str),
    #[error("{0}")]
    Other(String),
}

impl serde::ser::Error for Error {
    fn custom<T: std::fmt::Display>(message: T) -> Self {
        Self::Other(message.to_string())
    }
}

impl serde::de::Error for Error {
    fn custom<T: std::fmt::Display>(message: T) -> Self {
        Self::Other(message.to_string())
    }
}

#[cfg(test)]
mod tests;
