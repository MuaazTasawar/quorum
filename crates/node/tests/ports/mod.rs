//! Ports for nodes started as separate programs, which have to be told their port beforehand.
//!
//! Asking the system for a free port and letting go of it is not enough: until the node binds
//! it, the system may give the same one to the next caller, or to any outgoing connection. One
//! test then talked to the wrong node. These come from below the range the systems hand out by
//! themselves (it starts at 32768 on Linux, 49152 on Windows and macOS), and none is given twice.

use std::sync::atomic::{AtomicU32, Ordering};

const FIRST: u32 = 20_000;
const COUNT: u32 = 12_000;

/// A port on 127.0.0.1 that nothing uses, and that no other test in this program is given.
pub fn free_port() -> u16 {
    static GIVEN: AtomicU32 = AtomicU32::new(0);
    // Another run of the tests at the same time most likely starts somewhere else.
    let start = std::process::id().wrapping_mul(97) % COUNT;
    loop {
        let n = GIVEN.fetch_add(1, Ordering::Relaxed);
        assert!(
            n < COUNT,
            "no free port between {FIRST} and {}",
            FIRST + COUNT
        );
        let port = (FIRST + (start + n) % COUNT) as u16;
        if std::net::TcpListener::bind(("127.0.0.1", port)).is_ok() {
            return port;
        }
    }
}
