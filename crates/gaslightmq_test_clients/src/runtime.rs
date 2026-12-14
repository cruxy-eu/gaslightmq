//! The containers of the programs of a test, through the container runtime of the machine: the `docker` command.
//!
//! A [`Container`] idles, and stands for a machine: other containers join its network, so they share its `localhost`,
//! and a line runs inside it. A [`Program`] is one program that runs, in a container of its own or inside a machine,
//! with what it wrote so far. Both are gone once the test lets go of them.

use std::collections::VecDeque;
use std::io::{self, BufRead, BufReader, Read};
use std::net::SocketAddr;
use std::path::Path;
use std::process::{Child, Command, ExitStatus, Output, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread;
use std::time::Duration;

use gaslightmq_clock::TimeSpan;
use tokio::sync::watch;

use crate::{ContainerImage, ProgramError};

/// The command of the container runtime.
const DOCKER: &str = "docker";

/// The label of every container this crate starts, so `docker ps --filter label=gaslightmq.test_clients` finds them.
const LABEL: &str = "gaslightmq.test_clients";

/// What a container that stands for a machine runs: nothing, until the test lets go of it.
const IDLE: [&str; 2] = ["sleep", "infinity"];

/// The shell that runs a line inside a container, and the flag that hands it the line.
const SHELL: [&str; 2] = ["sh", "-c"];

/// The two pipes of a program: what it writes, and what it logs.
const PIPES: u8 = 2;

/// The containers this process started, so each one gets a name of its own.
static STARTED: AtomicU64 = AtomicU64::new(0);

/// A name that starts with `gaslightmq-test-clients`, says what the container is for, and that no other container of
/// the machine has while this process runs.
fn unique_name(role: &str) -> String {
    let number = STARTED.fetch_add(1, Ordering::Relaxed) + 1;
    format!("gaslightmq-test-clients-{}-{number}-{role}", std::process::id())
}

/// Run `docker` with `arguments`, and wait for it.
fn docker(arguments: &[&str]) -> Result<Output, ProgramError> {
    Command::new(DOCKER)
        .args(arguments)
        .stdin(Stdio::null())
        .output()
        .map_err(|error| not_there(&error))
}

/// The machine does not have the command of the container runtime.
fn not_there(error: &io::Error) -> ProgramError {
    ProgramError::NoContainerRuntime {
        reason: format!("the `{DOCKER}` command did not run: {error}"),
    }
}

/// What a `docker` command said, for an error.
fn said(output: &Output) -> String {
    let errors = String::from_utf8_lossy(&output.stderr);
    let errors = errors.trim();
    if errors.is_empty() {
        String::from_utf8_lossy(&output.stdout).trim().to_owned()
    } else {
        errors.to_owned()
    }
}

/// A time span as the standard library counts it.
fn duration(span: TimeSpan) -> Duration {
    Duration::from_millis(span.as_millis())
}

/// What a new container joins.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Joins<'a> {
    /// The network of the container runtime that every container joins unless it names another.
    Nothing,
    /// The network of containers of this name.
    Network(&'a str),
    /// The network of a machine, so that both have one `localhost`.
    Machine(&'a Container),
}

/// A container that idles, and stands for a machine. It is removed once the test lets go of it.
#[derive(Debug)]
pub(crate) struct Container {
    name: String,
}

impl Container {
    /// Start a container of `image` that idles, on `network` when there is one. The container runtime publishes each
    /// of `published` on a free port of the machine of the test.
    pub fn idle(
        image: &ContainerImage,
        role: &str,
        network: Option<&str>,
        published: &[u16],
    ) -> Result<Self, ProgramError> {
        let name = unique_name(role);
        let image = image.to_string();
        let publications: Vec<String> = published.iter().map(|port| format!("127.0.0.1::{port}")).collect();
        let mut arguments = vec!["run", "--detach", "--name", &name, "--label", LABEL];
        if let Some(network) = network {
            arguments.extend(["--network", network]);
        }
        for publication in &publications {
            arguments.extend(["--publish", publication]);
        }
        arguments.extend(["--entrypoint", IDLE[0], &image]);
        arguments.extend(&IDLE[1..]);
        let started = docker(&arguments)?;
        // The name is taken from here on, also when the container did not start.
        let container = Self { name: name.clone() };
        if started.status.success() {
            Ok(container)
        } else {
            Err(ProgramError::NotStarted {
                program: format!("the machine {name}"),
                reason: said(&started),
            })
        }
    }

    /// The address on the machine of the test that the container runtime published `port` of the container on.
    pub fn published(&self, port: u16) -> Result<SocketAddr, ProgramError> {
        let listed = docker(&["port", &self.name, &format!("{port}/tcp")])?;
        // One line per address that the port is published on: `127.0.0.1:55001`.
        String::from_utf8_lossy(&listed.stdout)
            .lines()
            .find_map(|line| line.trim().parse().ok())
            .ok_or_else(|| ProgramError::NotStarted {
                program: format!("the machine {}", self.name),
                reason: format!(
                    "the container runtime did not say where port {port} is published: {}",
                    said(&listed)
                ),
            })
    }

    /// Run `line` in a shell inside the container. The program is the line, and it ends with it.
    ///
    /// A program that the test lets go of before it ended runs on inside the container, until the container is gone.
    pub fn execute(&self, line: &str, keeps: Keeps) -> Result<Program, ProgramError> {
        let mut execute = Command::new(DOCKER);
        execute.args(["exec", &self.name]).args(SHELL).arg(line);
        Program::attached(execute, line, None, keeps)
    }
}

impl Drop for Container {
    fn drop(&mut self) {
        let _ = docker(&["rm", "--force", "--volumes", &self.name]);
    }
}

/// What a program in a container of its own starts with.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Start<'a> {
    pub image: &'a ContainerImage,
    /// What the container is for, in its name.
    pub role: &'a str,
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
    /// How many of its pipes reached their end. The program ended once both did.
    closed: u8,
}

impl Progress {
    fn ended(self) -> bool {
        self.closed >= PIPES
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

/// Read `pipe` to its end on a thread of its own, so the program never waits for someone to take what it writes.
fn follow(pipe: impl Read + Send + 'static, written: Arc<Written>, take: fn(&Written, &str)) {
    thread::spawn(move || {
        let mut pipe = BufReader::new(pipe);
        let mut line = Vec::new();
        while pipe.read_until(b'\n', &mut line).is_ok_and(|read| read > 0) {
            take(&written, String::from_utf8_lossy(&line).trim_end());
            line.clear();
        }
        written.closed();
    });
}

/// Why a program did not get as far as someone waited for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Stalled {
    /// The program ended first.
    Ended,
    /// The time ran out first.
    TimedOut,
}

/// One program that runs, in a container of its own or inside a machine, with what it wrote so far.
///
/// A program in a container of its own is gone once the test lets go of it. Inside a machine, it is gone with the
/// machine.
#[derive(Debug)]
pub(crate) struct Program {
    /// The command line as the test gave it.
    line: String,
    /// The `docker` command that stays attached to the program, and ends with it.
    attached: Child,
    /// The container of the program, when it has one of its own.
    container: Option<Container>,
    written: Arc<Written>,
}

impl Program {
    /// Start a program in a container of its own, and stay attached to it.
    pub fn start(start: Start<'_>) -> Result<Self, ProgramError> {
        let name = unique_name(start.role);
        let image = start.image.to_string();
        let network = match start.joins {
            Joins::Nothing => None,
            Joins::Network(network) => Some(network.to_owned()),
            Joins::Machine(machine) => Some(format!("container:{}", machine.name)),
        };
        let mut arguments = vec!["create", "--name", &name, "--label", LABEL];
        if let Some(network) = &network {
            arguments.extend(["--network", network]);
        }
        if let Some(user) = start.user {
            arguments.extend(["--user", user]);
        }
        if let Some((_, inside)) = start.directory {
            arguments.extend(["--workdir", inside]);
        }
        if let Some(entrypoint) = start.entrypoint {
            arguments.extend(["--entrypoint", entrypoint]);
        }
        arguments.push(&image);
        arguments.extend(start.arguments.iter().map(String::as_str));
        let not_started = |reason: String| ProgramError::NotStarted {
            program: start.program.to_owned(),
            reason,
        };

        let created = docker(&arguments)?;
        // The name is taken from here on, also when the container was not created.
        let container = Container { name: name.clone() };
        if !created.status.success() {
            return Err(not_started(said(&created)));
        }
        if let Some((directory, inside)) = start.directory {
            // The files of the directory, and not the directory itself, go where the program runs.
            let files = format!("{}/.", directory.display());
            let copied = docker(&["cp", &files, &format!("{name}:{inside}")])?;
            if !copied.status.success() {
                return Err(not_started(format!(
                    "the files of {} did not reach its container: {}",
                    directory.display(),
                    said(&copied)
                )));
            }
        }
        let mut attach = Command::new(DOCKER);
        attach.args(["start", "--attach", &name]);
        Self::attached(attach, start.program, Some(container), start.keeps)
    }

    /// Run `command`, which stays attached to the program `line`, and follow what the program writes.
    fn attached(
        mut command: Command,
        line: &str,
        container: Option<Container>,
        keeps: Keeps,
    ) -> Result<Self, ProgramError> {
        let mut attached = command
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|error| not_there(&error))?;
        let written = Arc::new(Written {
            kept: Mutex::default(),
            keeps,
            progress: watch::Sender::new(Progress::default()),
        });
        match attached.stdout.take() {
            Some(output) => follow(output, Arc::clone(&written), Written::line),
            None => written.closed(),
        }
        match attached.stderr.take() {
            Some(log) => follow(log, Arc::clone(&written), Written::logged),
            None => written.closed(),
        }
        Ok(Self {
            line: line.to_owned(),
            attached,
            container,
            written,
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

    /// Wait until the program ended, for at most `within`, and return how it ended.
    pub async fn ends(&mut self, within: TimeSpan) -> Result<ExitStatus, ProgramError> {
        match self.writes(|_, _| false, within).await {
            Err(Stalled::Ended) => {}
            Ok(()) | Err(Stalled::TimedOut) => return Err(self.timed_out("its end", within)),
        }
        // The program closed its pipes, so the command that is attached to it ends now.
        self.attached.wait().map_err(|error| ProgramError::Failed {
            program: self.line.clone(),
            status: format!("an end that nobody saw: {error}"),
            said: self.said(),
        })
    }

    /// Ask the program to end, as a container that stops asks it, and wait for its end for at most `within`.
    ///
    /// A program inside a machine has no container of its own: the test lets go of it, and it runs on until the
    /// machine is gone.
    pub async fn stop(&mut self, within: TimeSpan) -> Result<ExitStatus, ProgramError> {
        let Some(container) = &self.container else {
            let _ = self.attached.kill();
            return self.ends(within).await;
        };
        // The container runtime ends the program by force once `within` is over, so the wait gets a moment more.
        let seconds = within.as_millis().div_ceil(1000);
        let mut stopping = Command::new(DOCKER)
            .args(["stop", "--time", &seconds.to_string(), &container.name])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .map_err(|error| not_there(&error))?;
        let ended = self
            .ends(TimeSpan::from_millis(within.as_millis().saturating_mul(2)))
            .await;
        let _ = stopping.wait();
        ended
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
    pub fn failed(&self, status: ExitStatus) -> ProgramError {
        ProgramError::Failed {
            program: self.line.clone(),
            status: status.to_string(),
            said: self.said(),
        }
    }
}

/// The command that is attached to the program ends with it, and the container of the program is removed after it.
impl Drop for Program {
    fn drop(&mut self) {
        let _ = self.attached.kill();
        drop(self.container.take());
        let _ = self.attached.wait();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// How much of what a program of these tests writes is kept.
    const KEEPS: Keeps = Keeps { lines: 2, log_lines: 2 };

    fn written() -> Written {
        Written {
            kept: Mutex::default(),
            keeps: KEEPS,
            progress: watch::Sender::new(Progress::default()),
        }
    }

    #[test]
    fn the_first_lines_are_kept_and_every_line_counts() {
        let written = written();

        for line in ["order-0", "order-1", "order-2"] {
            written.line(line);
        }

        assert_eq!(written.kept.lock().unwrap().lines, ["order-0", "order-1"]);
        assert_eq!(written.progress.borrow().lines, 3);
    }

    #[test]
    fn the_last_lines_of_the_log_are_kept() {
        let written = written();

        for line in ["connecting", "connected", "reached the end"] {
            written.logged(line);
        }

        assert_eq!(written.kept.lock().unwrap().log, ["connected", "reached the end"]);
    }

    #[test]
    fn a_program_ended_once_both_of_its_pipes_closed() {
        let written = written();

        written.closed();
        assert!(!written.progress.borrow().ended());
        written.closed();

        assert!(written.progress.borrow().ended());
    }

    #[test]
    fn every_container_gets_a_name_of_its_own_that_says_what_it_is_for() {
        let (first, second) = (unique_name("kcat"), unique_name("kcat"));

        assert_ne!(first, second);
        assert!(first.starts_with("gaslightmq-test-clients-"), "{first}");
        assert!(first.ends_with("-kcat"), "{first}");
    }
}
