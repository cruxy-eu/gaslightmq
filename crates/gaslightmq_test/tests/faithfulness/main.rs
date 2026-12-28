//! The broker of GaslightMQ is held against a real cluster: the same requests go to both, and the answers match.
//!
//! A broker is only useful when a client cannot tell it from a cluster of Kafka. Every test here starts a real
//! cluster and a broker of GaslightMQ, a proxy with nothing armed in front of it, and asks [`Both`] the same, one
//! request at a time, at every version that Kafka advertises and the codec writes. What the broker answers
//! differently is a deviation, apart from what two real clusters would answer differently too: addresses, IDs that a
//! cluster makes up, and times. A test asks everything first and fails with every deviation, so one run tells all.
//!
//! | Module | Holds the broker to Kafka in |
//! |---|---|
//! | [`versions`] | What it advertises, and what it does with a version that it does not know. |
//! | [`cluster`] | What it says about the cluster and its topics, and how it creates, grows and deletes a topic. |
//! | [`log`] | Writing records, reading them, the offsets of a log, and the IDs of producers. |
//! | [`nodes`] | What each node of several answers for a partition that it does not lead, and for a group that another node coordinates. |
//! | [`classic_groups`] | The classic group protocol, and the offsets that a group commits. |
//! | [`consumer_groups`] | The consumer group protocol. |
//! | [`proxied`] | A proxy in front of a real cluster, for a client that names a topic by its ID alone. |
//! | [`verdicts`] | The verdicts of a proxy: in front of a real cluster and in front of a broker, and over TCP. |
//!
//! The requests come from [`requests`]: one type for each API, which writes a request as a client of one version
//! does. Both sides share the codec, so a fault that the codec makes the same way in both directions hides here:
//! `cargo xtask kafka-parity` holds the codec to the definitions of Kafka.
//!
//! The tests need Docker, for the real cluster.

mod both;
mod requests;

mod classic_groups;
mod cluster;
mod consumer_groups;
mod log;
mod nodes;
mod proxied;
mod verdicts;
mod versions;
