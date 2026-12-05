//! The clock of an environment with a broker: virtual time that runs at a speed against real time, and steps.

use std::sync::Arc;

use gaslightmq_clock::{Clock, Duration, Instant, Speed};
use gaslightmq_clock_waitable::WaitableClock;
use tokio::sync::watch;

/// The clock of an environment with a broker, which the proxy, its rules, its journal and the broker read.
///
/// It starts at [`Instant::ZERO`] when the environment starts, and runs at the speed that the environment starts
/// with from then on. The task of the broker owns it: it sets its speed, and steps it forward at once.
/// The clock never goes back.
///
/// A clone is a handle to the same clock: the engine of the proxy holds one, and the task of the broker another.
/// A wait on it ends when the clock reaches its instant, by running or by a step, however fast it runs:
/// a delay of a lie ends without the task, and a step ends every wait it moves the clock past.
#[derive(Debug, Clone)]
pub(crate) struct PacedClock {
    /// Where the clock stood at a moment of real time, and how fast it runs from there.
    /// Every wait hears when it changes.
    pace: Arc<watch::Sender<Pace>>,
}

/// Where a clock stood at a moment of real time, and how fast it runs from there.
#[derive(Debug, Clone, Copy)]
struct Pace {
    at: Instant,
    since: tokio::time::Instant,
    speed: Speed,
}

impl Pace {
    /// The instant of the clock at the moment `real` of real time.
    fn at(&self, real: tokio::time::Instant) -> Instant {
        let passed = real.saturating_duration_since(self.since);
        let nanos = passed.as_nanos().saturating_mul(u128::from(self.speed.factor()));
        let nanos = u64::try_from(nanos).unwrap_or(u64::MAX);
        Instant::from_nanos(self.at.as_nanos().saturating_add(nanos))
    }

    /// The real time until the clock reaches `at`, or `None` while it stands still.
    fn real_time_until(&self, now: Instant, at: Instant) -> Option<Duration> {
        let remaining = at.as_nanos().saturating_sub(now.as_nanos());
        let factor = u64::from(self.speed.factor());
        (factor > 0).then(|| Duration::from_nanos(remaining.div_ceil(factor)))
    }
}

impl PacedClock {
    /// A clock at [`Instant::ZERO`] that runs `speed` times real time from now on.
    pub(crate) fn new(speed: Speed) -> Self {
        let pace = Pace {
            at: Instant::ZERO,
            since: tokio::time::Instant::now(),
            speed,
        };
        Self {
            pace: Arc::new(watch::Sender::new(pace)),
        }
    }

    /// How fast the clock runs.
    pub(crate) fn speed(&self) -> Speed {
        self.pace.borrow().speed
    }

    /// The clock runs `speed` times real time from now on. [`Speed::PAUSED`] stands it still.
    pub(crate) fn set_speed(&self, speed: Speed) {
        self.pace.send_modify(|pace| {
            let real = tokio::time::Instant::now();
            *pace = Pace {
                at: pace.at(real),
                since: real,
                speed,
            };
        });
    }

    /// Moves the clock to `at`, at once, and returns where it stands. It stays where it is when `at` has passed.
    pub(crate) fn advance_to(&self, at: Instant) -> Instant {
        self.pace.send_modify(|pace| {
            let real = tokio::time::Instant::now();
            *pace = Pace {
                at: pace.at(real).max(at),
                since: real,
                speed: pace.speed,
            };
        });
        self.now()
    }
}

impl Clock for PacedClock {
    fn now(&self) -> Instant {
        self.pace.borrow().at(tokio::time::Instant::now())
    }
}

impl WaitableClock for PacedClock {
    async fn until(&self, at: Instant) {
        let mut moved = self.pace.subscribe();
        loop {
            let pace = *moved.borrow_and_update();
            let now = pace.at(tokio::time::Instant::now());
            if now >= at {
                return;
            }
            match pace.real_time_until(now, at) {
                Some(real) => {
                    tokio::select! {
                        () = tokio::time::sleep(real) => {}
                        // A step or another speed: the wait takes the new pace.
                        _ = moved.changed() => {}
                    }
                }
                // The clock lives as long as this handle, so it only moves by a step or another speed.
                None => {
                    let _ = moved.changed().await;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::task::Poll;

    use super::*;

    #[tokio::test(start_paused = true)]
    async fn the_clock_runs_at_its_speed_against_real_time() {
        let clock = PacedClock::new(Speed::REAL_TIME);
        tokio::time::advance(Duration::from_secs(2)).await;
        assert_eq!(clock.now(), Instant::ZERO + Duration::from_secs(2));

        clock.set_speed(Speed::times(60));
        tokio::time::advance(Duration::from_secs(1)).await;
        assert_eq!(clock.now(), Instant::ZERO + Duration::from_secs(62));

        clock.set_speed(Speed::PAUSED);
        tokio::time::advance(Duration::from_secs(10)).await;
        assert_eq!(clock.now(), Instant::ZERO + Duration::from_secs(62));
    }

    #[tokio::test(start_paused = true)]
    async fn a_step_moves_a_clock_that_stands_still_and_ends_the_waits_it_passes() {
        let clock = PacedClock::new(Speed::PAUSED);
        let timeout = Instant::ZERO + Duration::from_secs(45);
        let mut wait = Box::pin(clock.until(timeout));
        assert_eq!(futures::poll!(wait.as_mut()), Poll::Pending);

        assert_eq!(clock.advance_to(timeout), timeout);

        assert_eq!(futures::poll!(wait.as_mut()), Poll::Ready(()));
        // The clock never goes back.
        assert_eq!(clock.advance_to(Instant::ZERO), timeout);
    }

    #[tokio::test(start_paused = true)]
    async fn a_wait_ends_when_the_running_clock_reaches_its_instant() {
        let clock = PacedClock::new(Speed::REAL_TIME);
        clock.set_speed(Speed::times(10));
        let delayed = Instant::ZERO + Duration::from_secs(5);

        clock.until(delayed).await;

        assert!(clock.now() >= delayed);
        assert!(clock.now() < delayed + Duration::from_secs(1));
    }
}
