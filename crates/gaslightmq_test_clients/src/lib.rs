//! Real third-party clients for a test, in containers next to GaslightMQ, and the examples of the repository as
//! their readers run them.
//!
//! | Type | Is |
//! |---|---|
//! | [`Example`] | An example of the repository, as its reader runs it: the lines of its README, on a machine of the reader's own. |
//! | [`Gmq`] | The `gmq` of an example, which runs. |
//! | [`Kcat`] | kcat on a network of containers. |
//! | [`VerifiableConsumer`], [`VerifiableProducer`] | Kafka's verifiable consumer and producer: the Java clients, which print what they did as events. |
//! | [`ConsumerEvents`], [`ProducerEvents`] | The events that a tool printed, with what a test asks of them: an assignment, the commits, the acknowledged records. |
//! | [`Printed`], [`Following`] | What a program printed until it ended, and a program that runs on. |
//! | [`WorkflowStep`], [`StartedByAStep`] | A step of the CI file of an example, as its runner runs it, and the container that it started. |
//! | [`ContainerImage`] | The image of a program, pinned to its content. |
//! | [`ProgramError`], [`ExampleError`], [`WorkflowStepError`] | Why a program did not do what the test asked of it, why an example did not open or run a line, and why a step was not read or did not run. |
//!
//! GaslightMQ holds itself to one promise: a client cannot tell its broker from a real Kafka cluster.
//! The clients of this workspace share its codec, so a bug that the codec makes the same way in both directions
//! stays hidden from them. The clients of this crate share nothing with it: kcat is librdkafka, and the verifiable
//! tools are the Java clients of Kafka. A test runs them against GaslightMQ, and asserts on what they print.
//!
//! ```no_run
//! use gaslightmq_clock::TimeSpan;
//! use gaslightmq_test_clients::{VerifiableConsumer, VerifiableProducer};
//!
//! /// How long the clients of the test get for each thing it waits for.
//! const WITHIN: TimeSpan = TimeSpan::from_secs(60);
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() -> Result<(), gaslightmq_test_clients::ProgramError> {
//! // GaslightMQ runs on the network `orders-test`, where its proxy is `gaslight:9092`.
//! let producer = VerifiableProducer::to("orders")
//!     .at("gaslight:9092")
//!     .on_network("orders-test")
//!     .with_max_messages(300)
//!     .start()
//!     .await?;
//! let produced = producer.ended(WITHIN).await?;
//! assert_eq!(produced.acknowledged().len(), 300);
//!
//! let consumer = VerifiableConsumer::in_group("analytics-etl")
//!     .reading("orders")
//!     .at("gaslight:9092")
//!     .on_network("orders-test")
//!     .start()
//!     .await?;
//! let events = consumer.until("300 records", |events| events.consumed() == 300, WITHIN).await?;
//! assert!(events.failed_commits().is_empty());
//! consumer.stop().await?;
//! # Ok(())
//! # }
//! ```
//!
//! # What the machine needs
//!
//! A container runtime, such as Docker: the crate starts its containers with `testcontainers`, as
//! `gaslightmq_testcontainers` starts the image of GaslightMQ. Without one, every start returns an error that says
//! so. A [`WorkflowStep`] runs the script of its file, which names the tools that it needs.
//! The tests of this crate need the image of GaslightMQ too: `just test-clients` builds it, and names it in
//! [`GASLIGHTMQ_IMAGE`](ContainerImage::GASLIGHTMQ_VARIABLE).
//!
//! # The images
//!
//! Each program runs from an image that the crate pins by the digest of its content: [`ContainerImage::kcat`] and
//! [`ContainerImage::kafka`]. The machine pulls an image that it does not hold. The tools of Kafka are those of
//! the version that the brokers of `gaslightmq_test_kafka` run, so they are the clients of the Kafka that the broker
//! imitates. A configuration names another image for one program.
//!
//! # IO
//!
//! This crate is part of the IO edge: it is async, and it runs on Tokio.
//! The configurations, the images, the events and the errors are plain values that never wait.

mod client;
mod configuration;
mod error;
mod events;
mod example;
mod image;
mod readme;
mod runtime;
mod verifiable;
mod workflow;

pub use client::{Following, Printed};
pub use configuration::{
    ExampleConfiguration, GroupProtocol, Kcat, VerifiableConsumerConfiguration, VerifiableProducerConfiguration,
};
pub use error::{ExampleError, ProgramError};
pub use events::{
    AcknowledgedRecord, CommittedOffset, ConsumedRecords, ConsumerEvent, ConsumerEvents, FailedRecord, ProducerEvent,
    ProducerEvents, TopicPartition,
};
pub use example::{Example, Gmq};
pub use image::{ContainerImage, ContainerImageError};
pub use verifiable::{VerifiableConsumer, VerifiableProducer};
pub use workflow::{StartedByAStep, WorkflowStep, WorkflowStepError};
