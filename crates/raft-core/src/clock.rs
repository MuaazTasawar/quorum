//! Where the algorithm gets the time and its randomness from.
//!
//! In a running node these are simply the system clock and the thread's random number
//! generator. A test that runs a whole cluster on simulated time can, for its own thread,
//! swap in a different clock (one that follows the simulated time) and a seeded random
//! number generator, so that the times the algorithm measures and the election timeouts it
//! draws follow the simulation instead of the wall clock. The override is per thread, so
//! nothing outside that test is affected.

use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use std::cell::{Cell, RefCell};
use std::time::Instant;

thread_local! {
    static CLOCK: Cell<Option<fn() -> Instant>> = const { Cell::new(None) };
    static RNG: RefCell<Option<StdRng>> = const { RefCell::new(None) };
}

/// The current time: the system clock, unless this thread has a clock set.
///
/// Measure time since an instant as `now().saturating_duration_since(then)`, never with
/// `Instant::elapsed`, which always reads the system clock.
pub fn now() -> Instant {
    match CLOCK.with(Cell::get) {
        Some(clock) => clock(),
        None => Instant::now(),
    }
}

/// Makes `now` on this thread read `clock` instead of the system clock.
pub fn set_thread_clock(clock: fn() -> Instant) {
    CLOCK.with(|c| c.set(Some(clock)));
}

/// Makes random draws on this thread come from a generator seeded with `seed`, so the same
/// seed gives the same sequence of draws.
pub fn seed_thread_rng(seed: u64) {
    RNG.with(|r| *r.borrow_mut() = Some(StdRng::seed_from_u64(seed)));
}

/// Undoes `set_thread_clock` and `seed_thread_rng` on this thread.
pub fn reset_thread() {
    CLOCK.with(|c| c.set(None));
    RNG.with(|r| *r.borrow_mut() = None);
}

/// A number in `min..=max`, from the seeded generator if this thread has one.
pub fn random_between(min: u64, max: u64) -> u64 {
    RNG.with(|r| match r.borrow_mut().as_mut() {
        Some(rng) => rng.gen_range(min..=max),
        None => rand::thread_rng().gen_range(min..=max),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn the_same_seed_gives_the_same_draws() {
        seed_thread_rng(7);
        let first: Vec<u64> = (0..20).map(|_| random_between(150, 300)).collect();
        seed_thread_rng(7);
        let second: Vec<u64> = (0..20).map(|_| random_between(150, 300)).collect();
        reset_thread();
        assert_eq!(first, second);
        assert!(first.iter().all(|n| (150..=300).contains(n)));
    }

    #[test]
    fn a_thread_clock_replaces_the_system_clock_until_reset() {
        thread_local! { static BASE: Instant = Instant::now() - Duration::from_secs(3600); }
        fn an_hour_ago() -> Instant {
            BASE.with(|b| *b)
        }
        set_thread_clock(an_hour_ago);
        assert_eq!(now(), an_hour_ago());
        reset_thread();
        assert!(now() > an_hour_ago() + Duration::from_secs(3000));
    }

    #[test]
    fn other_threads_keep_the_system_clock() {
        fn frozen() -> Instant {
            thread_local! { static AT: Instant = Instant::now() - Duration::from_secs(3600); }
            AT.with(|a| *a)
        }
        set_thread_clock(frozen);
        let elsewhere = std::thread::spawn(|| now().elapsed()).join().unwrap();
        reset_thread();
        assert!(elsewhere < Duration::from_secs(60));
    }
}
