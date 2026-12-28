//! What an example and each client of a test is configured with, and the command line that a tool of Kafka runs with.

use std::collections::BTreeMap;
use std::fmt;
use std::path::PathBuf;

use gaslightmq_clock::TimeSpan;

use crate::image::ContainerImage;

/// How long a program gets to start by default: `gmq` until it says that it is ready, and a tool of Kafka until it
/// says that it started, on a machine that pulls no image.
const START_TIMEOUT: TimeSpan = TimeSpan::from_secs(60);

/// How long a program that ends by itself gets by default.
const RUN_TIMEOUT: TimeSpan = TimeSpan::from_secs(60);

/// How long a program gets to end by default, once it is asked to.
const STOP_TIMEOUT: TimeSpan = TimeSpan::from_secs(10);

/// How many of the first lines that a program writes are kept by default.
const LINES_KEPT: usize = 10_000;

/// How many of the last lines that a program wrote an error shows by default.
const LOG_LINES_IN_ERRORS: usize = 40;

/// The verifiable consumer and the verifiable producer, in the image of Kafka.
const VERIFIABLE_CONSUMER: &str = "/opt/kafka/bin/kafka-verifiable-consumer.sh";
const VERIFIABLE_PRODUCER: &str = "/opt/kafka/bin/kafka-verifiable-producer.sh";

/// The file that a tool of Kafka reads the properties of its client from, in its container.
const PROPERTIES_FILE: &str = "/tmp/client.properties";

/// `retries` at the default of the Java producer, which the properties of a verifiable producer start with.
///
/// The tool sets `retries` to 0 before it reads its properties. A Java producer that never tries again is not
/// idempotent, and it gives up on each record whose connection ended before the answer came.
const RETRIES: (&str, &str) = ("retries", "2147483647");

/// What an [`Example`](crate::Example) opens with: its directory, the network that its reader's machine is on, the
/// images of the programs that its README names, and how long they get.
///
/// ```
/// use gaslightmq_clock::TimeSpan;
/// use gaslightmq_test_clients::Example;
///
/// let mut configuration = Example::in_directory("examples/01-fixed-records");
/// configuration.start_timeout = TimeSpan::from_secs(20);
/// assert_eq!(configuration.network, None);
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExampleConfiguration {
    /// The directory of the example: its README, and the files of its workspace.
    pub directory: PathBuf,
    /// The network of containers that the machine of the reader is on. Default: none, and the machine reaches
    /// nothing but itself.
    ///
    /// An example that names a real cluster reaches it there, under the name that its files give it.
    pub network: Option<String>,
    /// The image that `gmq` runs from. Default: none, and it is the image that the environment variable
    /// [`GASLIGHTMQ_IMAGE`](ContainerImage::GASLIGHTMQ_VARIABLE) names, or the
    /// [release](ContainerImage::gaslightmq) that this crate belongs to.
    pub gaslightmq: Option<ContainerImage>,
    /// The image of every other program that a README names: `kcat`, `curl`, and the shell that runs their lines.
    /// Default: [`ContainerImage::kcat`].
    pub tools: ContainerImage,
    /// How long `gmq` gets until it says that it is ready. Default: 60 s.
    pub start_timeout: TimeSpan,
    /// How long a line that ends by itself gets. Default: 60 s.
    pub run_timeout: TimeSpan,
    /// How long a program gets to end once the test stops it. Default: 10 s.
    pub stop_timeout: TimeSpan,
    /// How many of the first lines that a program writes are kept. Every line counts, kept or not. Default: 10 000.
    pub lines_kept: usize,
    /// How many of the last lines that a program wrote an error shows. Default: 40.
    pub log_lines_in_errors: usize,
}

impl ExampleConfiguration {
    /// The example in `directory`, with every default.
    pub fn in_directory(directory: impl Into<PathBuf>) -> Self {
        Self {
            directory: directory.into(),
            network: None,
            gaslightmq: None,
            tools: ContainerImage::kcat(),
            start_timeout: START_TIMEOUT,
            run_timeout: RUN_TIMEOUT,
            stop_timeout: STOP_TIMEOUT,
            lines_kept: LINES_KEPT,
            log_lines_in_errors: LOG_LINES_IN_ERRORS,
        }
    }

    /// The same configuration, with the machine of the reader on the network of containers `network`.
    #[must_use]
    pub fn on_network(mut self, network: impl Into<String>) -> Self {
        self.network = Some(network.into());
        self
    }

    /// The same configuration, with `gmq` from `image`.
    #[must_use]
    pub fn with_image(mut self, image: ContainerImage) -> Self {
        self.gaslightmq = Some(image);
        self
    }
}

/// kcat on a network of containers: its image, the network, and how long a run gets.
///
/// ```
/// use gaslightmq_test_clients::{ContainerImage, Kcat};
///
/// let kcat = Kcat::on_network("orders-test");
/// assert_eq!(kcat.network, "orders-test");
/// assert_eq!(kcat.image, ContainerImage::kcat());
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Kcat {
    /// The image that kcat runs from. Default: [`ContainerImage::kcat`].
    pub image: ContainerImage,
    /// The network of containers that kcat reaches its cluster on.
    pub network: String,
    /// How long a run that ends by itself gets. Default: 60 s.
    pub run_timeout: TimeSpan,
    /// How long kcat gets to end once the test stops it. Default: 10 s.
    pub stop_timeout: TimeSpan,
    /// How many of the first lines that kcat writes are kept. Every line counts, kept or not. Default: 10 000.
    pub lines_kept: usize,
    /// How many of the last lines that kcat wrote an error shows. Default: 40.
    pub log_lines_in_errors: usize,
}

impl Kcat {
    /// kcat on the network of containers `network`, with every default.
    pub fn on_network(network: impl Into<String>) -> Self {
        Self {
            image: ContainerImage::kcat(),
            network: network.into(),
            run_timeout: RUN_TIMEOUT,
            stop_timeout: STOP_TIMEOUT,
            lines_kept: LINES_KEPT,
            log_lines_in_errors: LOG_LINES_IN_ERRORS,
        }
    }
}

/// The protocol that a consumer of Kafka joins its group with: `group.protocol` of the Java consumer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum GroupProtocol {
    /// The members assign the partitions: `JoinGroup`, `SyncGroup` and `Heartbeat`.
    Classic,
    /// The coordinator assigns the partitions: `ConsumerGroupHeartbeat`.
    Consumer,
}

impl fmt::Display for GroupProtocol {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Classic => "classic",
            Self::Consumer => "consumer",
        })
    }
}

/// What a [`VerifiableConsumer`](crate::VerifiableConsumer) starts with: the flags of Kafka's
/// `kafka-verifiable-consumer.sh`, the properties of its consumer, and where and how long it runs.
///
/// ```
/// use gaslightmq_test_clients::{GroupProtocol, VerifiableConsumer};
///
/// let configuration = VerifiableConsumer::in_group("analytics-etl")
///     .reading("orders")
///     .at("gaslight:9092")
///     .on_network("orders-test")
///     .with_property("metadata.max.age.ms", "1000");
/// assert_eq!(configuration.group_protocol, GroupProtocol::Classic);
/// assert_eq!(configuration.properties["metadata.max.age.ms"], "1000");
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifiableConsumerConfiguration {
    /// The image that the tool runs from. Default: [`ContainerImage::kafka`].
    pub image: ContainerImage,
    /// The network of containers that the consumer reaches its cluster on. Default: none, and it reaches what every
    /// container of the machine reaches.
    pub network: Option<String>,
    /// `--bootstrap-server`: where the consumer connects first.
    pub bootstrap_servers: String,
    /// `--group-id`: the group that the consumer joins.
    pub group: String,
    /// `--topic`: the topic that the consumer subscribes to.
    pub topic: String,
    /// `--group-protocol`. Default: the classic protocol, as the tool has it.
    pub group_protocol: GroupProtocol,
    /// `--max-messages`: the consumer ends once it read this many records. Default: none, and it reads until the
    /// test stops it.
    pub max_messages: Option<u64>,
    /// `--session-timeout`, which the consumer protocol does not take. Default: none, and the consumer has the
    /// default of the tool.
    pub session_timeout: Option<TimeSpan>,
    /// `--enable-autocommit`. Default: `false`, as the tool has it: the consumer commits what it read after every
    /// poll, and says so.
    pub enable_autocommit: bool,
    /// `--assignment-strategy`, which the classic protocol alone takes. Default: none, and the consumer has the
    /// assignor of the tool, `RangeAssignor`.
    pub assignment_strategy: Option<String>,
    /// The properties of the consumer that no flag names, as `--command-config` hands them over. Default: none.
    pub properties: BTreeMap<String, String>,
    /// How long the tool gets until it says that it started. Default: 60 s.
    pub start_timeout: TimeSpan,
    /// How long the tool gets to leave its group and end once the test stops it. Default: 10 s.
    pub stop_timeout: TimeSpan,
    /// How many of the first events that the tool prints are kept. Default: 10 000.
    pub events_kept: usize,
    /// How many of the last lines that the tool wrote an error shows. Default: 40.
    pub log_lines_in_errors: usize,
}

impl VerifiableConsumerConfiguration {
    /// A consumer of the group `group`, with every default. It needs a [topic](Self::reading) and a
    /// [bootstrap server](Self::at) before it starts.
    pub fn in_group(group: impl Into<String>) -> Self {
        Self {
            image: ContainerImage::kafka(),
            network: None,
            bootstrap_servers: String::new(),
            group: group.into(),
            topic: String::new(),
            group_protocol: GroupProtocol::Classic,
            max_messages: None,
            session_timeout: None,
            enable_autocommit: false,
            assignment_strategy: None,
            properties: BTreeMap::new(),
            start_timeout: START_TIMEOUT,
            stop_timeout: STOP_TIMEOUT,
            events_kept: LINES_KEPT,
            log_lines_in_errors: LOG_LINES_IN_ERRORS,
        }
    }

    /// The same configuration, subscribed to `topic`.
    #[must_use]
    pub fn reading(mut self, topic: impl Into<String>) -> Self {
        self.topic = topic.into();
        self
    }

    /// The same configuration, which connects to `bootstrap_servers` first.
    #[must_use]
    pub fn at(mut self, bootstrap_servers: impl Into<String>) -> Self {
        self.bootstrap_servers = bootstrap_servers.into();
        self
    }

    /// The same configuration, on the network of containers `network`.
    #[must_use]
    pub fn on_network(mut self, network: impl Into<String>) -> Self {
        self.network = Some(network.into());
        self
    }

    /// The same configuration, which joins its group with `protocol`.
    #[must_use]
    pub fn with_group_protocol(mut self, protocol: GroupProtocol) -> Self {
        self.group_protocol = protocol;
        self
    }

    /// The same configuration, which ends once it read `records` records.
    #[must_use]
    pub fn with_max_messages(mut self, records: u64) -> Self {
        self.max_messages = Some(records);
        self
    }

    /// The same configuration, with the session timeout `timeout`.
    #[must_use]
    pub fn with_session_timeout(mut self, timeout: TimeSpan) -> Self {
        self.session_timeout = Some(timeout);
        self
    }

    /// The same configuration, with the property `name` of the Java consumer set to `value`.
    #[must_use]
    pub fn with_property(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.properties.insert(name.into(), value.into());
        self
    }

    /// The line of shell that the container of the tool runs: it writes the properties to their file, and becomes
    /// the tool.
    pub(crate) fn command(&self) -> String {
        let mut flags = vec![
            ("--bootstrap-server", Some(self.bootstrap_servers.clone())),
            ("--topic", Some(self.topic.clone())),
            ("--group-id", Some(self.group.clone())),
            ("--group-protocol", Some(self.group_protocol.to_string())),
        ];
        if let Some(records) = self.max_messages {
            flags.push(("--max-messages", Some(records.to_string())));
        }
        if let Some(timeout) = self.session_timeout {
            flags.push(("--session-timeout", Some(timeout.as_millis().to_string())));
        }
        if self.enable_autocommit {
            flags.push(("--enable-autocommit", None));
        }
        if let Some(strategy) = &self.assignment_strategy {
            flags.push(("--assignment-strategy", Some(strategy.clone())));
        }
        command_of_a_tool(VERIFIABLE_CONSUMER, &flags, &self.properties)
    }
}

/// What a [`VerifiableProducer`](crate::VerifiableProducer) starts with: the flags of Kafka's
/// `kafka-verifiable-producer.sh`, the properties of its producer, and where and how long it runs.
///
/// The producer is the Java producer with its defaults, so it is idempotent: it asks for a producer ID, numbers its
/// batches, and sends again what got no answer. The tool by itself sets `retries` to 0, which makes a producer that
/// is not idempotent and never tries again, so the [properties](Self::properties) start with the `retries` of the
/// Java producer. A test that wants the producer of the tool sets `retries` to 0.
///
/// ```
/// use gaslightmq_test_clients::VerifiableProducer;
///
/// let configuration = VerifiableProducer::to("orders")
///     .at("gaslight:9092")
///     .on_network("orders-test")
///     .with_max_messages(300);
/// assert_eq!(configuration.max_messages, Some(300));
/// assert_eq!(configuration.throughput, None);
/// assert_eq!(configuration.properties["retries"], "2147483647");
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifiableProducerConfiguration {
    /// The image that the tool runs from. Default: [`ContainerImage::kafka`].
    pub image: ContainerImage,
    /// The network of containers that the producer reaches its cluster on. Default: none, and it reaches what every
    /// container of the machine reaches.
    pub network: Option<String>,
    /// `--bootstrap-server`: where the producer connects first.
    pub bootstrap_servers: String,
    /// `--topic`: the topic that the producer writes to.
    pub topic: String,
    /// `--max-messages`: the producer ends once it sent this many records. Default: none, and it writes until the
    /// test stops it.
    pub max_messages: Option<u64>,
    /// `--throughput`: about how many records the producer sends in a second. Default: none, and it sends as fast
    /// as it can.
    pub throughput: Option<u32>,
    /// `--repeating-keys`: each record has a key, which counts from 0 up to this number and starts again. Default:
    /// none, and no record has a key, so the producer picks the partition of each batch.
    pub repeating_keys: Option<u32>,
    /// The properties of the producer that no flag names, as `--command-config` hands them over. Default: `retries`
    /// at 2147483647, the default of the Java producer, which the tool sets to 0 otherwise.
    pub properties: BTreeMap<String, String>,
    /// How long the tool gets until it says that it started. Default: 60 s.
    pub start_timeout: TimeSpan,
    /// How long the tool gets to end once the test stops it. Default: 10 s.
    pub stop_timeout: TimeSpan,
    /// How many of the first events that the tool prints are kept. Default: 10 000.
    pub events_kept: usize,
    /// How many of the last lines that the tool wrote an error shows. Default: 40.
    pub log_lines_in_errors: usize,
}

impl VerifiableProducerConfiguration {
    /// A producer that writes to `topic`, with every default. It needs a [bootstrap server](Self::at) before it
    /// starts.
    pub fn to(topic: impl Into<String>) -> Self {
        Self {
            image: ContainerImage::kafka(),
            network: None,
            bootstrap_servers: String::new(),
            topic: topic.into(),
            max_messages: None,
            throughput: None,
            repeating_keys: None,
            properties: BTreeMap::from([(RETRIES.0.to_owned(), RETRIES.1.to_owned())]),
            start_timeout: START_TIMEOUT,
            stop_timeout: STOP_TIMEOUT,
            events_kept: LINES_KEPT,
            log_lines_in_errors: LOG_LINES_IN_ERRORS,
        }
    }

    /// The same configuration, which connects to `bootstrap_servers` first.
    #[must_use]
    pub fn at(mut self, bootstrap_servers: impl Into<String>) -> Self {
        self.bootstrap_servers = bootstrap_servers.into();
        self
    }

    /// The same configuration, on the network of containers `network`.
    #[must_use]
    pub fn on_network(mut self, network: impl Into<String>) -> Self {
        self.network = Some(network.into());
        self
    }

    /// The same configuration, which ends once it sent `records` records.
    #[must_use]
    pub fn with_max_messages(mut self, records: u64) -> Self {
        self.max_messages = Some(records);
        self
    }

    /// The same configuration, which sends about `records` records in a second.
    #[must_use]
    pub fn with_throughput(mut self, records: u32) -> Self {
        self.throughput = Some(records);
        self
    }

    /// The same configuration, whose records have a key that counts from 0 up to `keys` and starts again.
    #[must_use]
    pub fn with_repeating_keys(mut self, keys: u32) -> Self {
        self.repeating_keys = Some(keys);
        self
    }

    /// The same configuration, with the property `name` of the Java producer set to `value`.
    #[must_use]
    pub fn with_property(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.properties.insert(name.into(), value.into());
        self
    }

    /// The line of shell that the container of the tool runs: it writes the properties to their file, and becomes
    /// the tool.
    pub(crate) fn command(&self) -> String {
        let mut flags = vec![
            ("--bootstrap-server", Some(self.bootstrap_servers.clone())),
            ("--topic", Some(self.topic.clone())),
        ];
        if let Some(records) = self.max_messages {
            flags.push(("--max-messages", Some(records.to_string())));
        }
        if let Some(records) = self.throughput {
            flags.push(("--throughput", Some(records.to_string())));
        }
        if let Some(keys) = self.repeating_keys {
            flags.push(("--repeating-keys", Some(keys.to_string())));
        }
        command_of_a_tool(VERIFIABLE_PRODUCER, &flags, &self.properties)
    }
}

/// The line of shell that writes `properties` to their file, one `name=value` per line, and then becomes `tool`
/// with `flags` and that file.
///
/// The shell becomes the tool, so the signal that stops the container reaches the client, which then leaves its
/// group and says what it did.
fn command_of_a_tool(tool: &str, flags: &[(&str, Option<String>)], properties: &BTreeMap<String, String>) -> String {
    let mut words = vec!["printf".to_owned(), quoted("%s\\n")];
    words.extend(
        properties
            .iter()
            .map(|(name, value)| quoted(&format!("{name}={value}"))),
    );
    words.extend([">", PROPERTIES_FILE, "&&", "exec", tool].map(str::to_owned));
    for (flag, value) in flags {
        words.push((*flag).to_owned());
        words.extend(value.as_deref().map(quoted));
    }
    words.extend(["--command-config", PROPERTIES_FILE].map(str::to_owned));
    words.join(" ")
}

/// A word as a shell reads it back unchanged: in single quotes, with each single quote of its own written out.
fn quoted(word: &str) -> String {
    format!("'{}'", word.replace('\'', r"'\''"))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// What the consumer and the producer of these tests connect to and name.
    const BOOTSTRAP_SERVERS: &str = "gaslight:9092";
    const ORDERS: &str = "orders";
    const ANALYTICS_ETL: &str = "analytics-etl";

    #[test]
    fn a_consumer_runs_the_tool_with_its_flags_and_an_empty_file_of_properties() {
        let consumer = VerifiableConsumerConfiguration::in_group(ANALYTICS_ETL)
            .reading(ORDERS)
            .at(BOOTSTRAP_SERVERS);

        assert_eq!(
            consumer.command(),
            "printf '%s\\n' > /tmp/client.properties && exec /opt/kafka/bin/kafka-verifiable-consumer.sh \
             --bootstrap-server 'gaslight:9092' --topic 'orders' --group-id 'analytics-etl' \
             --group-protocol 'classic' --command-config /tmp/client.properties"
        );
    }

    #[test]
    fn a_consumer_names_what_the_test_set() {
        let consumer = VerifiableConsumerConfiguration::in_group(ANALYTICS_ETL)
            .reading(ORDERS)
            .at(BOOTSTRAP_SERVERS)
            .with_group_protocol(GroupProtocol::Consumer)
            .with_max_messages(300)
            .with_property("metadata.max.age.ms", "1000");

        let command = consumer.command();

        assert!(
            command.starts_with("printf '%s\\n' 'metadata.max.age.ms=1000' > "),
            "{command}"
        );
        assert!(
            command.contains(" --group-protocol 'consumer' --max-messages '300' "),
            "{command}"
        );
    }

    #[test]
    fn a_producer_runs_the_tool_with_its_flags_and_its_properties() {
        let producer = VerifiableProducerConfiguration::to(ORDERS)
            .at(BOOTSTRAP_SERVERS)
            .with_max_messages(300)
            .with_throughput(100)
            .with_property("linger.ms", "5")
            .with_property("retries", "3");

        assert_eq!(
            producer.command(),
            "printf '%s\\n' 'linger.ms=5' 'retries=3' > /tmp/client.properties && exec \
             /opt/kafka/bin/kafka-verifiable-producer.sh --bootstrap-server 'gaslight:9092' --topic 'orders' \
             --max-messages '300' --throughput '100' --command-config /tmp/client.properties"
        );
    }

    #[test]
    fn a_producer_tries_again_as_the_java_producer_does_unless_the_test_says_otherwise() {
        let producer = VerifiableProducerConfiguration::to(ORDERS).at(BOOTSTRAP_SERVERS);
        let of_the_tool = producer.clone().with_property("retries", "0");

        let command = producer.command();
        assert!(
            command.starts_with("printf '%s\\n' 'retries=2147483647' > /tmp/client.properties && "),
            "{command}"
        );
        let command = of_the_tool.command();
        assert!(
            command.starts_with("printf '%s\\n' 'retries=0' > /tmp/client.properties && "),
            "{command}"
        );
    }

    #[test]
    fn a_word_with_a_quote_reads_back_unchanged() {
        assert_eq!(quoted("orders"), "'orders'");
        assert_eq!(quoted("it's"), r"'it'\''s'");
    }
}
