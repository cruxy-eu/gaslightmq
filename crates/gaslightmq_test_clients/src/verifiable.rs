//! Kafka's verifiable consumer and verifiable producer, each in a container, with the events that they print.

use std::marker::PhantomData;

use gaslightmq_clock::TimeSpan;

use crate::events::Events;
use crate::runtime::{Joins, Keeps, Program, Start};
use crate::{
    ConsumerEvent, ConsumerEvents, ContainerImage, ProducerEvent, ProducerEvents, ProgramError,
    VerifiableConsumerConfiguration, VerifiableProducerConfiguration,
};

/// What the container of each tool is for, in its name.
const CONSUMER: &str = "verifiable-consumer";
const PRODUCER: &str = "verifiable-producer";

/// The shell that runs the command of a tool, and the flag that hands it the command.
const SHELL: &str = "sh";
const COMMAND: &str = "-c";

/// How an event starts: a JSON object. A tool writes nothing else that a test reads.
const EVENT: char = '{';

/// What a tool waits for before it is started.
const ITS_START: &str = "it said that it started";

/// A tool of Kafka that runs, and prints its events.
#[derive(Debug)]
struct Tool<E> {
    program: Program,
    stop_timeout: TimeSpan,
    events: PhantomData<E>,
}

/// What a tool starts with.
struct ToolToStart<'a> {
    image: &'a ContainerImage,
    role: &'a str,
    network: Option<&'a str>,
    command: String,
    events_kept: usize,
    log_lines_in_errors: usize,
    stop_timeout: TimeSpan,
}

impl<E: Events> Tool<E> {
    fn start(tool: &ToolToStart<'_>) -> Result<Self, ProgramError> {
        let arguments = [COMMAND.to_owned(), tool.command.clone()];
        let program = Program::start(Start {
            image: tool.image,
            role: tool.role,
            program: &tool.command,
            joins: tool.network.map_or(Joins::Nothing, Joins::Network),
            user: None,
            directory: None,
            entrypoint: Some(SHELL),
            arguments: &arguments,
            keeps: Keeps {
                lines: tool.events_kept,
                log_lines: tool.log_lines_in_errors,
            },
        })?;
        Ok(Self {
            program,
            stop_timeout: tool.stop_timeout,
            events: PhantomData,
        })
    }

    /// The events that the tool printed so far.
    fn events(&self) -> Result<E, ProgramError> {
        let mut events = E::default();
        for line in self.program.lines().iter().filter(|line| line.starts_with(EVENT)) {
            events.take(line).map_err(|reason| self.unreadable(line, reason))?;
        }
        Ok(events)
    }

    /// Wait until the events of the tool are what `reached` says, for at most `within`. `what` names it.
    async fn until(&self, what: &str, reached: impl Fn(&E) -> bool, within: TimeSpan) -> Result<E, ProgramError> {
        let mut events = E::default();
        let mut read = 0;
        let mut unreadable = None;
        let waited = self
            .program
            .writes(
                |lines, _| {
                    for line in &lines[read..] {
                        if line.starts_with(EVENT)
                            && let Err(reason) = events.take(line)
                        {
                            unreadable = Some(self.unreadable(line, reason));
                            return true;
                        }
                    }
                    read = lines.len();
                    reached(&events)
                },
                within,
            )
            .await;
        if let Some(error) = unreadable {
            return Err(error);
        }
        match waited {
            Ok(()) => Ok(events),
            Err(stalled) => Err(self.program.stalled(stalled, what, within)),
        }
    }

    /// Wait until the tool ended by itself, for at most `within`, and return every event it printed.
    async fn ended(mut self, within: TimeSpan) -> Result<E, ProgramError> {
        let status = self.program.ends(within).await?;
        if status.success() {
            self.events()
        } else {
            Err(self.program.failed(status))
        }
    }

    /// Ask the tool to end, wait until it did, and return every event it printed.
    async fn stop(mut self) -> Result<E, ProgramError> {
        // A tool that a signal ends says so in its status, which is no failure of it.
        self.program.stop(self.stop_timeout).await?;
        self.events()
    }

    fn unreadable(&self, line: &str, reason: String) -> ProgramError {
        ProgramError::Unreadable {
            program: self.program.line().to_owned(),
            line: line.to_owned(),
            reason,
        }
    }
}

/// Kafka's verifiable consumer: the Java consumer of the Kafka that the workspace tests against, which joins a group,
/// reads a topic, commits what it read, and prints each of these as an event.
///
/// It is the client that the tests of Kafka itself hold a broker to. It runs in a container, from
/// [`start`](VerifiableConsumerConfiguration::start) until the test [stops](Self::stop) it or lets go of it.
#[derive(Debug)]
pub struct VerifiableConsumer {
    tool: Tool<ConsumerEvents>,
}

impl VerifiableConsumer {
    /// A consumer of the group `group`, with every default. The test names its topic and its bootstrap server, and
    /// then [starts](VerifiableConsumerConfiguration::start) it.
    pub fn in_group(group: impl Into<String>) -> VerifiableConsumerConfiguration {
        VerifiableConsumerConfiguration::in_group(group)
    }

    /// The events that the consumer printed so far.
    ///
    /// # Errors
    ///
    /// [`ProgramError::Unreadable`] when the consumer printed an event that does not read.
    pub fn events(&self) -> Result<ConsumerEvents, ProgramError> {
        self.tool.events()
    }

    /// Wait until the events of the consumer are what `reached` says, for at most `within`, and return them.
    /// `what` names what the test waits for, for the error.
    ///
    /// # Errors
    ///
    /// [`ProgramError::EndedEarly`] when the consumer ended first, and [`ProgramError::TimedOut`] when the time ran
    /// out first: both hold the last lines that the consumer wrote.
    pub async fn until(
        &self,
        what: &str,
        reached: impl Fn(&ConsumerEvents) -> bool,
        within: TimeSpan,
    ) -> Result<ConsumerEvents, ProgramError> {
        self.tool.until(what, reached, within).await
    }

    /// Wait until the consumer ended by itself, as one with [`max_messages`](VerifiableConsumerConfiguration::max_messages)
    /// does, for at most `within`, and return every event it printed.
    ///
    /// # Errors
    ///
    /// [`ProgramError`] when the consumer did not end in time, or ended with a failure.
    pub async fn ended(self, within: TimeSpan) -> Result<ConsumerEvents, ProgramError> {
        self.tool.ended(within).await
    }

    /// Ask the consumer to end, as a signal asks a process, wait until it left its group and closed, and return
    /// every event it printed.
    ///
    /// # Errors
    ///
    /// [`ProgramError::TimedOut`] when the consumer did not end within its
    /// [stop timeout](VerifiableConsumerConfiguration::stop_timeout).
    pub async fn stop(self) -> Result<ConsumerEvents, ProgramError> {
        self.tool.stop().await
    }
}

impl VerifiableConsumerConfiguration {
    /// Start the consumer, and return once it said that it started.
    ///
    /// # Errors
    ///
    /// [`ProgramError`] when the consumer did not start within its [start timeout](Self::start_timeout).
    pub async fn start(self) -> Result<VerifiableConsumer, ProgramError> {
        let tool = Tool::start(&ToolToStart {
            image: &self.image,
            role: CONSUMER,
            network: self.network.as_deref(),
            command: self.command(),
            events_kept: self.events_kept,
            log_lines_in_errors: self.log_lines_in_errors,
            stop_timeout: self.stop_timeout,
        })?;
        let started = |events: &ConsumerEvents| events.all().contains(&ConsumerEvent::StartupComplete);
        tool.until(ITS_START, started, self.start_timeout).await?;
        Ok(VerifiableConsumer { tool })
    }
}

/// Kafka's verifiable producer: the Java producer of the Kafka that the workspace tests against, which writes the
/// numbers from 0 on to a topic, and prints the acknowledgement of each record as an event.
///
/// The Java producer is idempotent unless its properties say otherwise. It runs in a container, from
/// [`start`](VerifiableProducerConfiguration::start) until it sent what it was asked to, or the test
/// [stops](Self::stop) it or lets go of it.
#[derive(Debug)]
pub struct VerifiableProducer {
    tool: Tool<ProducerEvents>,
}

impl VerifiableProducer {
    /// A producer that writes to `topic`, with every default. The test names its bootstrap server, and then
    /// [starts](VerifiableProducerConfiguration::start) it.
    pub fn to(topic: impl Into<String>) -> VerifiableProducerConfiguration {
        VerifiableProducerConfiguration::to(topic)
    }

    /// The events that the producer printed so far.
    ///
    /// # Errors
    ///
    /// [`ProgramError::Unreadable`] when the producer printed an event that does not read.
    pub fn events(&self) -> Result<ProducerEvents, ProgramError> {
        self.tool.events()
    }

    /// Wait until the events of the producer are what `reached` says, for at most `within`, and return them.
    /// `what` names what the test waits for, for the error.
    ///
    /// # Errors
    ///
    /// [`ProgramError::EndedEarly`] when the producer ended first, and [`ProgramError::TimedOut`] when the time ran
    /// out first: both hold the last lines that the producer wrote.
    pub async fn until(
        &self,
        what: &str,
        reached: impl Fn(&ProducerEvents) -> bool,
        within: TimeSpan,
    ) -> Result<ProducerEvents, ProgramError> {
        self.tool.until(what, reached, within).await
    }

    /// Wait until the producer ended by itself, as one with [`max_messages`](VerifiableProducerConfiguration::max_messages)
    /// does, for at most `within`, and return every event it printed.
    ///
    /// # Errors
    ///
    /// [`ProgramError`] when the producer did not end in time, or ended with a failure.
    pub async fn ended(self, within: TimeSpan) -> Result<ProducerEvents, ProgramError> {
        self.tool.ended(within).await
    }

    /// Ask the producer to end, as a signal asks a process, wait until it flushed and closed, and return every
    /// event it printed.
    ///
    /// # Errors
    ///
    /// [`ProgramError::TimedOut`] when the producer did not end within its
    /// [stop timeout](VerifiableProducerConfiguration::stop_timeout).
    pub async fn stop(self) -> Result<ProducerEvents, ProgramError> {
        self.tool.stop().await
    }
}

impl VerifiableProducerConfiguration {
    /// Start the producer, and return once it said that it started.
    ///
    /// # Errors
    ///
    /// [`ProgramError`] when the producer did not start within its [start timeout](Self::start_timeout).
    pub async fn start(self) -> Result<VerifiableProducer, ProgramError> {
        let tool = Tool::start(&ToolToStart {
            image: &self.image,
            role: PRODUCER,
            network: self.network.as_deref(),
            command: self.command(),
            events_kept: self.events_kept,
            log_lines_in_errors: self.log_lines_in_errors,
            stop_timeout: self.stop_timeout,
        })?;
        let started = |events: &ProducerEvents| events.all().contains(&ProducerEvent::StartupComplete);
        tool.until(ITS_START, started, self.start_timeout).await?;
        Ok(VerifiableProducer { tool })
    }
}
