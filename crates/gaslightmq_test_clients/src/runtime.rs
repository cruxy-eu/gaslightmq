//! The containers of the programs of a test, started with `testcontainers`, as the image of GaslightMQ is started
//! by `gaslightmq_testcontainers`.
//!
//! A [`Machine`] idles, and stands for a machine: other containers join its network, so they share its `localhost`,
//! and a line runs inside it. A [`Program`] is one program that runs, in a container of its own or inside a machine,
//! with what it wrote so far. Both are gone once the test lets go of them.
//!
//! A line inside a machine starts through the client of the container runtime that `testcontainers` builds on:
//! `testcontainers` hands out what such a program writes and what it logs one after the other, and a test that waits
//! for a program reads both while it runs, so an error says what the program logged up to then.

use std::collections::VecDeque;
use std::net::{IpAddr, SocketAddr};
use std::path::Path;
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use futures::StreamExt;
use gaslightmq_clock::TimeSpan;
use testcontainers::bollard::Docker;
use testcontainers::bollard::container::LogOutput;
use testcontainers::bollard::errors::Error as RuntimeError;
use testcontainers::bollard::exec::{CreateExecOptions, StartExecResults};
use testcontainers::core::IntoContainerPort;
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, ContainerRequest, GenericImage, ImageExt, TestcontainersError};
use tokio::io::{AsyncBufRead, AsyncBufReadExt};
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::{ContainerImage, ProgramError};

/// The label of every container this crate starts, so the containers of the tests of a machine are found by it.
const LABEL: &str = "gaslightmq.test_clients";

/// What a container that stands for a machine runs: nothing, until the test lets go of it.
const IDLE: [&str; 2] = ["sleep", "infinity"];

/// The shell that runs a line inside a container, and the flag that hands it the line.
const SHELL: [&str; 2] = ["sh", "-c"];

/// A host port of 0: the container runtime publishes the port on a free port of the machine of the test.
const ANY_HOST_PORT: u16 = 0;

/// The two outputs of a program: what it writes, and what it logs.
const OUTPUTS: u8 = 2;

/// A program whose outputs closed says how it ended a moment later: how many times the container runtime is asked
/// for it, and how long apart.
const ASKS_FOR_THE_END: u32 = 50;
const ASKS_AGAIN_AFTER: Duration = Duration::from_millis(100);

/// The status that the container runtime answers with when it does not hold an image.
const NOT_FOUND: u16 = 404;

/// A time span as the standard library counts it.
fn duration(span: TimeSpan) -> Duration {
    Duration::from_millis(span.as_millis())
}

/// The client of the container runtime of the machine.
fn runtime() -> Result<Docker, ProgramError> {
    Docker::connect_with_defaults().map_err(|error| ProgramError::NoContainerRuntime {
        reason: error.to_string(),
    })
}

/// The image of a container, as `testcontainers` takes it: a name, and a tag with the digest that pins it.
fn image_of(image: &ContainerImage) -> GenericImage {
    let tag = match image.digest() {
        Some(digest) => format!("{}@{digest}", image.tag()),
        None => image.tag().to_owned(),
    };
    GenericImage::new(image.repository().to_owned(), tag)
}

/// The error of a container of `program` that did not start, for what the machine said.
fn not_started(program: &str, error: &TestcontainersError) -> ProgramError {
    ProgramError::NotStarted {
        program: program.to_owned(),
        reason: error.to_string(),
    }
}

/// The value of the variable `name` in the environment that `image` gives its process, or `None` when the image
/// does not set it. The machine pulls an image that it does not hold.
pub(crate) async fn variable_of(image: &ContainerImage, name: &str) -> Result<Option<String>, ProgramError> {
    let reference = image.to_string();
    let unknown = |reason: String| ProgramError::NotStarted {
        program: format!("the image {reference}"),
        reason,
    };
    let docker = runtime()?;
    let inspected = match docker.inspect_image(&reference).await {
        Err(RuntimeError::DockerResponseServerError {
            status_code: NOT_FOUND, ..
        }) => {
            // The request that comes back is for a container, and nobody starts one here.
            let _pulled = image_of(image)
                .pull_image()
                .await
                .map_err(|error| unknown(error.to_string()))?;
            docker.inspect_image(&reference).await
        }
        inspected => inspected,
    };
    let inspected = inspected.map_err(|error| unknown(error.to_string()))?;
    let assignment = format!("{name}=");
    let variables = inspected.config.and_then(|configuration| configuration.env);
    Ok(variables
        .into_iter()
        .flatten()
        .find_map(|variable| variable.strip_prefix(&assignment).map(str::to_owned)))
}

/// A container that idles, and stands for a machine. It is removed once the test lets go of it.
pub(crate) struct Machine {
    container: ContainerAsync<GenericImage>,
    docker: Docker,
}

impl Machine {
    /// Start a container of `image` that idles, on `network` when there is one. The container runtime publishes each
    /// of `published` on a free port of the machine of the test.
    pub async fn start(image: &ContainerImage, network: Option<&str>, published: &[u16]) -> Result<Self, ProgramError> {
        let docker = runtime()?;
        let mut request = image_of(image)
            .with_entrypoint(IDLE[0])
            .with_cmd(IDLE[1..].iter().copied())
            .with_label(LABEL, "");
        for port in published {
            request = request.with_mapped_port(ANY_HOST_PORT, port.tcp());
        }
        if let Some(network) = network {
            request = request.with_network(network);
        }
        let container = request
            .start()
            .await
            .map_err(|error| not_started("the machine of the reader", &error))?;
        Ok(Self { container, docker })
    }

    /// The address on the machine of the test that the container runtime published `port` of the container on.
    pub async fn published(&self, port: u16) -> Result<SocketAddr, ProgramError> {
        let unknown = |reason: String| ProgramError::NotStarted {
            program: "the machine of the reader".to_owned(),
            reason: format!("the container runtime did not say where port {port} is published: {reason}"),
        };
        let host = self
            .container
            .get_host()
            .await
            .map_err(|error| unknown(error.to_string()))?
            .to_string();
        let outside = self
            .container
            .get_host_port_ipv4(port.tcp())
            .await
            .map_err(|error| unknown(error.to_string()))?;
        // The port is published on IPv4, so the test dials an IPv4 address of the host, whatever comes first.
        let addresses = tokio::net::lookup_host((host.as_str(), outside))
            .await
            .map_err(|error| unknown(format!("the host {host} does not resolve: {error}")))?;
        addresses
            .map(|address| SocketAddr::new(address.ip().to_canonical(), address.port()))
            .find(|address| matches!(address.ip(), IpAddr::V4(_)))
            .ok_or_else(|| unknown(format!("the host {host} has no IPv4 address")))
    }

    /// Run `line` in a shell inside the container. The program is the line, and it ends with it.
    ///
    /// A program that the test lets go of before it ended runs on inside the container, until the container is gone:
    /// the container runtime ends no program inside a container.
    pub async fn execute(&self, line: &str, keeps: Keeps) -> Result<Program, ProgramError> {
        let not_started = |error: RuntimeError| ProgramError::NotStarted {
            program: line.to_owned(),
            reason: error.to_string(),
        };
        let options = CreateExecOptions {
            cmd: Some(vec![SHELL[0], SHELL[1], line]),
            attach_stdout: Some(true),
            attach_stderr: Some(true),
            ..CreateExecOptions::default()
        };
        let created = self
            .docker
            .create_exec(self.container.id(), options)
            .await
            .map_err(not_started)?;
        let started = self.docker.start_exec(&created.id, None).await.map_err(not_started)?;
        let StartExecResults::Attached { mut output, .. } = started else {
            return Err(ProgramError::NotStarted {
                program: line.to_owned(),
                reason: "the container runtime did not stay attached to it".to_owned(),
            });
        };
        let written = Arc::new(Written::keeping(keeps));
        let following = Arc::clone(&written);
        let follower = tokio::spawn(async move {
            let (mut lines, mut log) = (Lines::default(), Lines::default());
            // An output that cannot be read any further is the end of the program too.
            while let Some(Ok(chunk)) = output.next().await {
                match chunk {
                    LogOutput::StdOut { message } | LogOutput::Console { message } => {
                        lines.take(&message, |line| following.line(line));
                    }
                    LogOutput::StdErr { message } => log.take(&message, |line| following.logged(line)),
                    LogOutput::StdIn { .. } => {}
                }
            }
            lines.end(|line| following.line(line));
            log.end(|line| following.logged(line));
            for _ in 0..OUTPUTS {
                following.closed();
            }
        });
        Ok(Program {
            line: line.to_owned(),
            runs: Runs::Inside {
                docker: self.docker.clone(),
                execution: created.id,
            },
            written,
            followers: vec![follower],
        })
    }
}

/// What a new container joins.
#[derive(Clone, Copy)]
pub(crate) enum Joins<'a> {
    /// The network of the container runtime that every container joins unless it names another.
    Nothing,
    /// The network of containers of this name.
    Network(&'a str),
    /// The network of a machine, so that both have one `localhost`.
    Machine(&'a Machine),
}

/// What a program in a container of its own starts with.
#[derive(Clone, Copy)]
pub(crate) struct Start<'a> {
    pub image: &'a ContainerImage,
    /// The command line as the test gave it, for the errors.
    pub program: &'a str,
    pub joins: Joins<'a>,
    /// The user that the program runs as, or `None` for the user of the image.
    pub user: Option<&'a str>,
    /// A directory of the machine of the test whose files the container gets a copy of, and where: the program runs
    /// in that directory of the container.
    pub directory: Option<(&'a Path, &'a str)>,
    /// What the container runs in place of the entry point of its image.
    pub entrypoint: Option<&'a str>,
    pub arguments: &'a [String],
    pub keeps: Keeps,
}

/// How much of what a program writes is kept.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Keeps {
    /// The first lines of what it writes, up to this many. Every line counts, kept or not.
    pub lines: usize,
    /// The last lines of what it logs, up to this many, for the errors.
    pub log_lines: usize,
}

/// How far a program is.
#[derive(Debug, Clone, Copy, Default)]
struct Progress {
    /// How many lines it wrote.
    lines: u64,
    /// How many of its outputs reached their end. The program ended once both did.
    closed: u8,
}

impl Progress {
    fn ended(self) -> bool {
        self.closed >= OUTPUTS
    }
}

/// What a program wrote, and what it logged.
#[derive(Debug, Default)]
struct Kept {
    lines: Vec<String>,
    log: VecDeque<String>,
}

/// What a program wrote so far, and how far it is.
#[derive(Debug)]
struct Written {
    kept: Mutex<Kept>,
    keeps: Keeps,
    progress: watch::Sender<Progress>,
}

impl Written {
    fn keeping(keeps: Keeps) -> Self {
        Self {
            kept: Mutex::default(),
            keeps,
            progress: watch::Sender::new(Progress::default()),
        }
    }

    fn line(&self, line: &str) {
        {
            let mut kept = self.kept.lock().unwrap_or_else(PoisonError::into_inner);
            if kept.lines.len() < self.keeps.lines {
                kept.lines.push(line.to_owned());
            }
        }
        self.progress.send_modify(|progress| progress.lines += 1);
    }

    fn logged(&self, line: &str) {
        let mut kept = self.kept.lock().unwrap_or_else(PoisonError::into_inner);
        if kept.log.len() >= self.keeps.log_lines {
            kept.log.pop_front();
        }
        if self.keeps.log_lines > 0 {
            kept.log.push_back(line.to_owned());
        }
    }

    fn closed(&self) {
        self.progress.send_modify(|progress| progress.closed += 1);
    }
}

/// The lines of an output that arrives in pieces of any size.
#[derive(Debug, Default)]
struct Lines {
    /// The start of a line whose end has not arrived yet.
    unfinished: Vec<u8>,
}

impl Lines {
    /// Take the next piece of the output, and hand every line that it ends to `line`.
    fn take(&mut self, piece: &[u8], mut line: impl FnMut(&str)) {
        self.unfinished.extend_from_slice(piece);
        while let Some(end) = self.unfinished.iter().position(|byte| *byte == b'\n') {
            let rest = self.unfinished.split_off(end + 1);
            line(String::from_utf8_lossy(&self.unfinished).trim_end());
            self.unfinished = rest;
        }
    }

    /// The output ended: hand what is left of it to `line`, when it ended without the end of a line.
    fn end(&mut self, mut line: impl FnMut(&str)) {
        if !self.unfinished.is_empty() {
            line(String::from_utf8_lossy(&self.unfinished).trim_end());
            self.unfinished.clear();
        }
    }
}

/// Read `output` to its end in a task of its own, so the program never waits for someone to take what it writes.
fn follow(
    mut output: Pin<Box<dyn AsyncBufRead + Send>>,
    written: Arc<Written>,
    take: fn(&Written, &str),
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut line = Vec::new();
        // An output that cannot be read any further is the end of the program too.
        while output.read_until(b'\n', &mut line).await.is_ok_and(|read| read > 0) {
            take(&written, String::from_utf8_lossy(&line).trim_end());
            line.clear();
        }
        written.closed();
    })
}

/// Why a program did not get as far as someone waited for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Stalled {
    /// The program ended first.
    Ended,
    /// The time ran out first.
    TimedOut,
}

/// Where a program runs.
enum Runs {
    /// In a container of its own, which is gone once the test lets go of the program.
    Container(Box<ContainerAsync<GenericImage>>),
    /// Inside a machine, by the ID that the container runtime gave the execution.
    Inside { docker: Docker, execution: String },
}

/// One program that runs, in a container of its own or inside a machine, with what it wrote so far.
///
/// A program in a container of its own is gone once the test lets go of it. Inside a machine, it is gone with the
/// machine.
pub(crate) struct Program {
    /// The command line as the test gave it.
    line: String,
    runs: Runs,
    written: Arc<Written>,
    /// The tasks that read what the program writes.
    followers: Vec<JoinHandle<()>>,
}

impl Program {
    /// Start a program in a container of its own, and follow what it writes.
    pub async fn start(start: Start<'_>) -> Result<Self, ProgramError> {
        let mut image = image_of(start.image);
        if let Some(entrypoint) = start.entrypoint {
            image = image.with_entrypoint(entrypoint);
        }
        let mut request: ContainerRequest<GenericImage> = image.with_cmd(start.arguments).with_label(LABEL, "");
        if let Some(user) = start.user {
            request = request.with_user(user);
        }
        if let Some((directory, inside)) = start.directory {
            request = request
                .with_working_dir(inside)
                .with_copy_to(inside, directory.to_path_buf());
        }
        request = match start.joins {
            Joins::Nothing => request,
            Joins::Network(network) => request.with_network(network),
            Joins::Machine(machine) => {
                // The container has the network of the machine, and no port of its own to publish.
                let network = format!("container:{}", machine.container.id());
                request.with_host_config_modifier(move |host| {
                    host.network_mode = Some(network.clone());
                    host.publish_all_ports = Some(false);
                    host.port_bindings = None;
                })
            }
        };
        let container = request
            .start()
            .await
            .map_err(|error| not_started(start.program, &error))?;
        let written = Arc::new(Written::keeping(start.keeps));
        let followers = vec![
            follow(container.stdout(true), Arc::clone(&written), Written::line),
            follow(container.stderr(true), Arc::clone(&written), Written::logged),
        ];
        Ok(Self {
            line: start.program.to_owned(),
            runs: Runs::Container(Box::new(container)),
            written,
            followers,
        })
    }

    /// The command line as the test gave it.
    pub fn line(&self) -> &str {
        &self.line
    }

    /// The first lines that the program wrote, as many as it keeps.
    pub fn lines(&self) -> Vec<String> {
        let kept = self.written.kept.lock().unwrap_or_else(PoisonError::into_inner);
        kept.lines.clone()
    }

    /// How many lines the program wrote so far, kept or not.
    pub fn count(&self) -> u64 {
        self.written.progress.borrow().lines
    }

    /// The last lines that the program logged, and after them the last ones that it wrote, of those it keeps.
    pub fn said(&self) -> String {
        let kept = self.written.kept.lock().unwrap_or_else(PoisonError::into_inner);
        let from = kept.lines.len().saturating_sub(self.written.keeps.log_lines);
        let said: Vec<&str> = kept.log.iter().chain(&kept.lines[from..]).map(String::as_str).collect();
        said.join("\n")
    }

    /// Wait until the program wrote what `reached` says, for at most `within`. `reached` gets the lines that the
    /// program keeps, and how many it wrote.
    pub async fn writes(
        &self,
        mut reached: impl FnMut(&[String], u64) -> bool,
        within: TimeSpan,
    ) -> Result<(), Stalled> {
        let mut progress = self.written.progress.subscribe();
        let deadline = tokio::time::Instant::now() + duration(within);
        loop {
            let now = *progress.borrow_and_update();
            let is_there = {
                let kept = self.written.kept.lock().unwrap_or_else(PoisonError::into_inner);
                reached(&kept.lines, now.lines)
            };
            if is_there {
                return Ok(());
            }
            if now.ended() {
                return Err(Stalled::Ended);
            }
            match tokio::time::timeout_at(deadline, progress.changed()).await {
                Ok(Ok(())) => {}
                Ok(Err(_)) => return Err(Stalled::Ended),
                Err(_) => return Err(Stalled::TimedOut),
            }
        }
    }

    /// Wait until the program ended, for at most `within`, and return the status that it ended with.
    pub async fn ends(&self, within: TimeSpan) -> Result<i64, ProgramError> {
        match self.writes(|_, _| false, within).await {
            Err(Stalled::Ended) => {}
            Ok(()) | Err(Stalled::TimedOut) => return Err(self.timed_out("its end", within)),
        }
        // The outputs of the program closed, and the container runtime knows how it ended a moment later.
        for _ in 0..ASKS_FOR_THE_END {
            let status = match &self.runs {
                Runs::Container(container) => container.exit_code().await.ok().flatten(),
                Runs::Inside { docker, execution } => docker
                    .inspect_exec(execution)
                    .await
                    .ok()
                    .and_then(|inspected| inspected.exit_code),
            };
            if let Some(status) = status {
                return Ok(status);
            }
            tokio::time::sleep(ASKS_AGAIN_AFTER).await;
        }
        Err(ProgramError::Failed {
            program: self.line.clone(),
            status: "an end that the container runtime does not tell".to_owned(),
            said: self.said(),
        })
    }

    /// Ask the program to end, as a container that stops asks it, and wait for its end for at most `within`: the
    /// container runtime ends it by force after that.
    ///
    /// A program inside a machine has no container of its own, and the container runtime ends no program inside a
    /// container: the test stops following it, and it runs on until the machine is gone.
    pub async fn stop(&mut self, within: TimeSpan) -> Result<(), ProgramError> {
        match &self.runs {
            Runs::Container(container) => {
                let seconds = i32::try_from(within.as_millis().div_ceil(1000)).unwrap_or(i32::MAX);
                // A container that is gone already leaves nothing to stop.
                let _ = container.stop_with_timeout(Some(seconds)).await;
                // The outputs close once the container stopped, and hold everything that the program wrote.
                match self.writes(|_, _| false, within).await {
                    Err(Stalled::Ended) => Ok(()),
                    Ok(()) | Err(Stalled::TimedOut) => Err(self.timed_out("its end", within)),
                }
            }
            Runs::Inside { .. } => {
                for follower in self.followers.drain(..) {
                    follower.abort();
                }
                Ok(())
            }
        }
    }

    /// The program ended before `before`.
    pub fn ended_early(&self, before: &str) -> ProgramError {
        ProgramError::EndedEarly {
            program: self.line.clone(),
            before: before.to_owned(),
            said: self.said(),
        }
    }

    /// The program did not get to `before` within `waited`.
    pub fn timed_out(&self, before: &str, waited: TimeSpan) -> ProgramError {
        ProgramError::TimedOut {
            program: self.line.clone(),
            before: before.to_owned(),
            waited,
            said: self.said(),
        }
    }

    /// The error of a wait for `before` that `stalled`.
    pub fn stalled(&self, stalled: Stalled, before: &str, waited: TimeSpan) -> ProgramError {
        match stalled {
            Stalled::Ended => self.ended_early(before),
            Stalled::TimedOut => self.timed_out(before, waited),
        }
    }

    /// The program ended with `status`, which is a failure.
    pub fn failed(&self, status: i64) -> ProgramError {
        ProgramError::Failed {
            program: self.line.clone(),
            status: format!("exit status {status}"),
            said: self.said(),
        }
    }
}

/// Nobody reads what the program writes any more, and the container of a program that has one is removed with it.
impl Drop for Program {
    fn drop(&mut self) {
        for follower in &self.followers {
            follower.abort();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// How much of what a program of these tests writes is kept.
    const KEEPS: Keeps = Keeps { lines: 2, log_lines: 2 };

    #[test]
    fn the_first_lines_are_kept_and_every_line_counts() {
        let written = Written::keeping(KEEPS);

        for line in ["order-0", "order-1", "order-2"] {
            written.line(line);
        }

        assert_eq!(written.kept.lock().unwrap().lines, ["order-0", "order-1"]);
        assert_eq!(written.progress.borrow().lines, 3);
    }

    #[test]
    fn the_last_lines_of_the_log_are_kept() {
        let written = Written::keeping(KEEPS);

        for line in ["connecting", "connected", "reached the end"] {
            written.logged(line);
        }

        assert_eq!(written.kept.lock().unwrap().log, ["connected", "reached the end"]);
    }

    #[test]
    fn a_program_ended_once_both_of_its_outputs_closed() {
        let written = Written::keeping(KEEPS);

        written.closed();
        assert!(!written.progress.borrow().ended());
        written.closed();

        assert!(written.progress.borrow().ended());
    }

    #[test]
    fn an_output_that_arrives_in_pieces_is_cut_at_the_ends_of_its_lines() {
        let mut lines = Lines::default();
        let mut cut = Vec::new();

        for piece in ["order-0\nord", "er-1\n", "order-2\r\norder", "-3"] {
            lines.take(piece.as_bytes(), |line| cut.push(line.to_owned()));
        }
        assert_eq!(cut, ["order-0", "order-1", "order-2"]);
        lines.end(|line| cut.push(line.to_owned()));

        // An output that ends without the end of a line still holds its last line.
        assert_eq!(cut, ["order-0", "order-1", "order-2", "order-3"]);
    }

    #[test]
    fn an_image_that_is_pinned_keeps_its_digest_in_the_tag_that_the_runtime_gets() {
        let pinned: ContainerImage = "apache/kafka:4.4.0@sha256:833b867a".parse().unwrap();

        let request: ContainerRequest<GenericImage> = image_of(&pinned).into();

        assert_eq!(request.descriptor(), "apache/kafka:4.4.0@sha256:833b867a");
    }
}
