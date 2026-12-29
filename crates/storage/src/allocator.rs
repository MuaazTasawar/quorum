//! Memory that was freed goes back to the system, for nodes that are to need little of it.
//!
//! With its data on the disk a node keeps filling and emptying large buffers: the newest writes, the
//! log, what a checkpoint writes. The allocator of glibc keeps most of what is freed for later, up to
//! 32 MiB in one piece, and between pieces still in use it can keep it for good. The node then
//! occupies twice what it needs. Nothing here does anything with another allocator.

/// Once, at the start of the process: large pieces always come from the system and go back to it.
pub fn prefer_little_memory() {
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    // SAFETY: sets a number; may be called at any time.
    unsafe {
        // Setting it also stops it from growing whenever a larger piece is freed.
        libc::mallopt(libc::M_MMAP_THRESHOLD, 128 * 1024);
    }
}

/// Gives back what is free. Takes a while if that is a lot: not for the event loop.
pub fn give_back() {
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    // SAFETY: only touches memory that is not in use; may be called from any thread.
    unsafe {
        libc::malloc_trim(0);
    }
}
