//! The instants that calls wait for, on the clock of the broker.

use std::collections::BTreeMap;

use gaslightmq_call::CallId;
use gaslightmq_clock::Instant;
use gaslightmq_field::ConnectionNumber;

/// The waits of the calls, in the order of their instants.
///
/// Two waits that end at the same instant end in the order in which they began, so the same inputs end them in the
/// same order in every run.
#[derive(Debug)]
pub(crate) struct Timers<T> {
    /// Each wait under its instant and its place in the order of the waits that began.
    waits: BTreeMap<(Instant, u64), Timer<T>>,
    began: u64,
}

/// One wait: the call that waits, on its connection, and what it waits for.
#[derive(Debug)]
pub(crate) struct Timer<T> {
    call: CallId,
    connection: ConnectionNumber,
    wait: T,
}

impl<T> Timer<T> {
    /// What the call waits for.
    pub(crate) fn into_wait(self) -> T {
        self.wait
    }
}

impl<T> Timers<T> {
    pub(crate) const fn new() -> Self {
        Self {
            waits: BTreeMap::new(),
            began: 0,
        }
    }

    /// The call of `connection` waits for `wait` until `until`.
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "the log and the groups make calls wait, with their routing")
    )]
    pub(crate) fn wait(&mut self, until: Instant, call: CallId, connection: ConnectionNumber, wait: T) {
        self.waits.insert((until, self.began), Timer { call, connection, wait });
        self.began = self.began.wrapping_add(1);
    }

    /// The first instant at which a wait ends.
    pub(crate) fn next_at(&self) -> Option<Instant> {
        self.waits.keys().next().map(|(at, _)| *at)
    }

    /// The first wait that ends at `at` or before, with its instant, taken out of the waits.
    pub(crate) fn next_until(&mut self, at: Instant) -> Option<(Instant, Timer<T>)> {
        let first = self.waits.first_entry()?;
        if first.key().0 > at {
            return None;
        }
        let ((when, _), timer) = first.remove_entry();
        Some((when, timer))
    }

    /// Forget what `call` waits for.
    pub(crate) fn forget_call(&mut self, call: CallId) {
        self.waits.retain(|_, timer| timer.call != call);
    }

    /// Forget what every call of `connection` waits for.
    pub(crate) fn forget_connection(&mut self, connection: ConnectionNumber) {
        self.waits.retain(|_, timer| timer.connection != connection);
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use gaslightmq_clock::{Clock, VirtualClock};

    use super::*;

    const ONE: ConnectionNumber = ConnectionNumber::new(1);
    const TWO: ConnectionNumber = ConnectionNumber::new(2);

    fn at(secs: u64) -> Instant {
        Instant::ZERO + Duration::from_secs(secs)
    }

    fn call(id: u64) -> CallId {
        CallId::new(id).expect("a call ID is at least one")
    }

    /// Move `clock` to `until` as the broker does, and say which waits ended at which instant.
    fn step(
        timers: &mut Timers<&'static str>,
        clock: &mut VirtualClock,
        until: Instant,
    ) -> Vec<(Instant, &'static str)> {
        let mut ended = Vec::new();
        while let Some((when, timer)) = timers.next_until(until) {
            clock.advance_to(when);
            ended.push((clock.now(), timer.into_wait()));
        }
        clock.advance_to(until);
        ended
    }

    #[test]
    fn waits_end_in_the_order_of_their_instants() {
        let mut timers = Timers::new();
        timers.wait(at(30), call(1), ONE, "session timeout");
        timers.wait(at(5), call(2), ONE, "fetch max wait");
        timers.wait(at(3), call(3), TWO, "initial rebalance delay");

        assert_eq!(timers.next_at(), Some(at(3)));
        let mut clock = VirtualClock::new();
        assert_eq!(
            step(&mut timers, &mut clock, at(60)),
            [
                (at(3), "initial rebalance delay"),
                (at(5), "fetch max wait"),
                (at(30), "session timeout")
            ]
        );
        assert_eq!(clock.now(), at(60));
        assert_eq!(timers.next_at(), None);
    }

    #[test]
    fn a_step_ends_every_wait_it_passes_and_no_later_one() {
        let mut timers = Timers::new();
        timers.wait(at(2), call(1), ONE, "two");
        timers.wait(at(4), call(2), ONE, "four");
        timers.wait(at(4), call(3), TWO, "four, later");
        timers.wait(at(9), call(4), TWO, "nine");
        let mut clock = VirtualClock::new();

        assert_eq!(
            step(&mut timers, &mut clock, at(4)),
            [(at(2), "two"), (at(4), "four"), (at(4), "four, later")]
        );
        assert_eq!(timers.next_at(), Some(at(9)));
        assert_eq!(step(&mut timers, &mut clock, at(8)), []);
        assert_eq!(step(&mut timers, &mut clock, at(9)), [(at(9), "nine")]);
    }

    #[test]
    fn a_dropped_call_and_a_closed_connection_wait_for_nothing() {
        let mut timers = Timers::new();
        timers.wait(at(1), call(1), ONE, "dropped");
        timers.wait(at(2), call(2), ONE, "of a closed connection");
        timers.wait(at(3), call(3), TWO, "stays");
        timers.wait(at(4), call(4), ONE, "of a closed connection too");

        timers.forget_call(call(1));
        timers.forget_connection(ONE);

        let mut clock = VirtualClock::new();
        assert_eq!(step(&mut timers, &mut clock, at(10)), [(at(3), "stays")]);
    }
}
