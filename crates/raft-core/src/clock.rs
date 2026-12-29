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
use std::time::{Instant, SystemTime, UNIX_EPOCH};

/// A clock, and what it read when it was set.
type ThreadClock = (fn() -> Instant, Instant);

thread_local! {
    static CLOCK: Cell<Option<ThreadClock>> = const { Cell::new(None) };
    static RNG: RefCell<Option<StdRng>> = const { RefCell::new(None) };
}

/// The current time: the system clock, unless this thread has a clock set.
///
/// Measure time since an instant as `now().saturating_duration_since(then)`, never with
/// `Instant::elapsed`, which always reads the system clock.
pub fn now() -> Instant {
    match CLOCK.with(Cell::get) {
        Some((clock, _)) => clock(),
        None => Instant::now(),
    }
}

/// What the wall clock says when a thread's own clock is set: a date in 2023.
const SIMULATED_START_MS: u64 = 1_700_000_000_000;

/// The date and time, in milliseconds since the Unix epoch: the system's, or on a thread that has
/// its own clock one that starts at a fixed date and runs with that clock.
///
/// Nodes' clocks differ, and a clock can be set back. Use it only for what is a date to the user,
/// never to measure how long something took.
pub fn wall_ms() -> u64 {
    let since = match CLOCK.with(Cell::get) {
        Some((clock, start)) => {
            return SIMULATED_START_MS
                + clock().saturating_duration_since(start).as_millis() as u64;
        }
        None => SystemTime::now().duration_since(UNIX_EPOCH),
    };
    since.map_or(0, |d| d.as_millis() as u64)
}

/// Makes `now` on this thread read `clock` instead of the system clock.
pub fn set_thread_clock(clock: fn() -> Instant) {
    let start = clock();
    CLOCK.with(|c| c.set(Some((clock, start))));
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
    fn the_wall_clock_runs_with_the_clock_of_the_thread() {
        thread_local! { static AT: Cell<Instant> = Cell::new(Instant::now()); }
        set_thread_clock(|| AT.with(Cell::get));
        assert_eq!(wall_ms(), SIMULATED_START_MS);
        AT.with(|at| at.set(at.get() + Duration::from_millis(1500)));
        assert_eq!(wall_ms(), SIMULATED_START_MS + 1500);
        reset_thread();
        assert!(wall_ms() > SIMULATED_START_MS + 1500);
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
