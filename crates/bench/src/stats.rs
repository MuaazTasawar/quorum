//! Latency percentiles and the gaps in a stream of successes. Pure, so every number the
//! benchmark prints is tested.

use std::time::Duration;

/// A summary of many latencies.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Summary {
    pub count: usize,
    pub mean: Duration,
    pub p50: Duration,
    pub p90: Duration,
    pub p99: Duration,
    pub p999: Duration,
    pub max: Duration,
}

/// Summarises `samples` (sorted in place). Percentiles use the nearest-rank method: the
/// p-th percentile is the smallest sample at least p% of samples are less than or equal to,
/// so it is always a latency that really happened.
pub fn summarize(samples: &mut [Duration]) -> Summary {
    if samples.is_empty() {
        return Summary::default();
    }
    samples.sort_unstable();
    let n = samples.len();
    // Ranks in whole tenths of a percent, in integers: in floating point 99.9% of 1000 is
    // 999.0000000000001, whose ceiling would pick the wrong sample.
    let rank = |per_mille: usize| {
        let index = (per_mille * n).div_ceil(1000);
        samples[index.clamp(1, n) - 1]
    };
    let total: Duration = samples.iter().sum();
    Summary {
        count: n,
        mean: total / n as u32,
        p50: rank(500),
        p90: rank(900),
        p99: rank(990),
        p999: rank(999),
        max: samples[n - 1],
    }
}

/// What a leader kill did to a stream of successful writes, given when each one finished
/// (time since the run started) and when the leader was killed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Failover {
    /// From the kill to the first write that finished after it. This includes the
    /// election, and the client noticing and finding the new leader.
    pub first_success_after: Option<Duration>,
    /// The longest stretch without any successful write, from the kill to the end of the
    /// run. A write already waiting when the leader died counts from the kill.
    pub longest_gap: Duration,
}

pub fn failover(successes: &mut [Duration], killed_at: Duration, run_end: Duration) -> Failover {
    successes.sort_unstable();
    let after: Vec<Duration> = successes
        .iter()
        .copied()
        .filter(|&t| t >= killed_at)
        .collect();
    let first_success_after = after.first().map(|&t| t - killed_at);
    let mut longest_gap = Duration::ZERO;
    let mut previous = killed_at;
    for &t in after.iter().chain(std::iter::once(&run_end.max(killed_at))) {
        longest_gap = longest_gap.max(t.saturating_sub(previous));
        previous = t;
    }
    Failover {
        first_success_after,
        longest_gap,
    }
}

/// Operations per second.
pub fn rate(count: usize, over: Duration) -> f64 {
    if over.is_zero() {
        0.0
    } else {
        count as f64 / over.as_secs_f64()
    }
}

/// A duration as milliseconds with two decimals.
pub fn ms(d: Duration) -> String {
    format!("{:.2} ms", d.as_secs_f64() * 1000.0)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn millis(values: &[u64]) -> Vec<Duration> {
        values.iter().map(|&v| Duration::from_millis(v)).collect()
    }

    #[test]
    fn percentiles_use_the_nearest_rank() {
        let mut samples = millis(&(1..=100).rev().collect::<Vec<_>>());
        let s = summarize(&mut samples);
        assert_eq!(s.count, 100);
        assert_eq!(s.p50, Duration::from_millis(50));
        assert_eq!(s.p90, Duration::from_millis(90));
        assert_eq!(s.p99, Duration::from_millis(99));
        assert_eq!(s.p999, Duration::from_millis(100));
        assert_eq!(s.max, Duration::from_millis(100));
        assert_eq!(s.mean, Duration::from_micros(50_500));
    }

    #[test]
    fn a_single_slow_request_shows_in_the_tail_not_the_median() {
        let mut samples = millis(&[1; 999]);
        samples.push(Duration::from_millis(900));
        let s = summarize(&mut samples);
        assert_eq!(s.p50, Duration::from_millis(1));
        assert_eq!(s.p99, Duration::from_millis(1));
        assert_eq!(s.p999, Duration::from_millis(1));
        assert_eq!(s.max, Duration::from_millis(900));
    }

    #[test]
    fn tiny_and_empty_sample_sets_are_safe() {
        assert_eq!(summarize(&mut []), Summary::default());
        let one = summarize(&mut millis(&[7]));
        assert_eq!(
            (one.p50, one.p999, one.max),
            (
                Duration::from_millis(7),
                Duration::from_millis(7),
                Duration::from_millis(7)
            )
        );
    }

    #[test]
    fn failover_measures_the_stall_after_the_kill() {
        // Writes every 10 ms, the leader dies at 1000 ms, writes resume at 1600 ms.
        let mut successes: Vec<Duration> = (0..100u64)
            .map(|i| i * 10)
            .chain((0..40).map(|i| 1600 + i * 10))
            .map(Duration::from_millis)
            .collect();
        let f = failover(
            &mut successes,
            Duration::from_millis(1000),
            Duration::from_millis(2000),
        );
        assert_eq!(f.first_success_after, Some(Duration::from_millis(600)));
        assert_eq!(f.longest_gap, Duration::from_millis(600));
    }

    #[test]
    fn a_cluster_that_never_recovers_stalls_until_the_end() {
        let mut successes = millis(&[100, 200, 300]);
        let f = failover(
            &mut successes,
            Duration::from_millis(500),
            Duration::from_millis(5000),
        );
        assert_eq!(f.first_success_after, None);
        assert_eq!(f.longest_gap, Duration::from_millis(4500));
    }

    #[test]
    fn the_longest_gap_can_come_later_than_the_first_success() {
        // One write sneaks through 50 ms after the kill, then a long stall.
        let mut successes = millis(&[1050, 2000, 2010]);
        let f = failover(
            &mut successes,
            Duration::from_millis(1000),
            Duration::from_millis(2020),
        );
        assert_eq!(f.first_success_after, Some(Duration::from_millis(50)));
        assert_eq!(f.longest_gap, Duration::from_millis(950));
    }

    #[test]
    fn rates_and_formatting() {
        assert_eq!(rate(500, Duration::from_secs(2)), 250.0);
        assert_eq!(rate(5, Duration::ZERO), 0.0);
        assert_eq!(ms(Duration::from_micros(1234)), "1.23 ms");
    }
}
