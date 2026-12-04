//! The log of a simulated cluster, driven by hand: requests in, responses out, on a clock that the test sets.
//!
//! [`support`] holds the requests that the tests send, as Kafka's clients send them, about one partition.

mod support;

mod idempotent_producers;
mod leaders;
mod offsets;
mod produce_and_fetch;
mod produce_checks;
mod same_inputs;
mod virtual_records;
