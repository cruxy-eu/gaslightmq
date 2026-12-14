//! Third-party clients against a fake cluster: Kafka's own Java clients and librdkafka, each in a container on one
//! network with the image of GaslightMQ.
//!
//! A client of this workspace shares its codec with the broker, so a mistake that the codec makes in both
//! directions stays hidden from it. These clients share nothing with the broker, and they are what its users run:
//! they pick the version of every request themselves, refresh their metadata, follow leaders, join groups, commit
//! and number their batches. Each test asserts on what the client itself prints, and on what the World holds
//! afterwards.
//!
//! The tests need Docker and the image of GaslightMQ: `just test-clients` builds it, and names it in
//! `GASLIGHTMQ_IMAGE`.

mod java;
mod kcat;
