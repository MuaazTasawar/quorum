//! The version of what the nodes of a cluster write for each other to read.
//!
//! While a cluster is upgraded, one node at a time, some of its nodes run an older build. So
//! whatever a build adds to the log, to snapshots or to messages that an older one cannot read may
//! only be used once no node of the older kind is left. The **cluster version** says when that is:
//! a number in the replicated state, raised by an entry in the log
//! ([`Command::RaiseVersion`](crate::Command::RaiseVersion)) that a leader writes once every
//! member supports the higher one. It never goes down.
//!
//! | version | since | what may be used |
//! |---|---|---|
//! | 0 | Phase 60 and before | everything there was then |
//! | 1 | Phase 61 | the cluster version itself: snapshot format 6 and data file format 2 hold it |
//!
//! To add something: raise [`CLUSTER_VERSION`], add a line here, and use it only while
//! [`KvStore::cluster_version`](crate::KvStore::cluster_version) is at least that.

/// The newest version this build supports. It supports all the ones before it too.
pub const CLUSTER_VERSION: u32 = 1;
