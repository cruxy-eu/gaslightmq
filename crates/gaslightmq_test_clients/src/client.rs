//! kcat in a container on a network, what a program printed, and a program that runs on.

use std::collections::BTreeMap;

use gaslightmq_clock::TimeSpan;

use crate::runtime::{Joins, Keeps, Program, Start};
use crate::{Kcat, ProgramError};

/// How kcat lists a broker: `broker 1 at gaslight:19092`.
const BROKER_LISTED: &str = "broker ";
const AT: &str = " at ";

/// The program of a container of kcat, for the errors.
const KCAT: &str = "kcat";

/// The status of a program that ended with success.
pub(crate) const SUCCESS: i64 = 0;

/// What a program printed until it ended: its lines, in their order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Printed {
    lines: Vec<String>,
}

/// The lines that a program printed, for a test of what reads them.
impl<'a> FromIterator<&'a str> for Printed {
    fn from_iter<I: IntoIterator<Item = &'a str>>(lines: I) -> Self {
        Self {
            lines: lines.into_iter().map(str::to_owned).collect(),
        }
    }
}

impl Printed {
    /// What `program` printed, once it ended with success within `within`.
    pub(crate) async fn by(program: Program, within: TimeSpan) -> Result<Self, ProgramError> {
        let status = program.ends(within).await?;
        if status == SUCCESS {
            Ok(Self { lines: program.lines() })
        } else {
            Err(program.failed(status))
        }
    }

    /// The lines that the program printed, without what it logged.
    pub fn lines(&self) -> &[String] {
        &self.lines
    }

    /// The brokers that a metadata listing of kcat names, each by its ID with the address that it is at: the lines
    /// `broker 1 at gaslight:19092` of `kcat -L`.
    ///
    /// ```
    /// use gaslightmq_test_clients::Printed;
    ///
    /// let listed: Printed = [" 2 brokers:", "  broker 1 at gaslight:19092 (controller)", "  broker 3 at gaslight:19094"]
    ///     .into_iter()
    ///     .collect();
    /// let brokers = listed.listed_brokers();
    /// assert_eq!(brokers[&1], "gaslight:19092");
    /// assert_eq!(brokers[&3], "gaslight:19094");
    /// ```
    pub fn listed_brokers(&self) -> BTreeMap<u16, String> {
        let listed = |line: &String| {
            let (id, address) = line.trim().strip_prefix(BROKER_LISTED)?.split_once(AT)?;
            // The broker that is the controller has a note after its address.
            Some((id.parse().ok()?, address.split_whitespace().next()?.to_owned()))
        };
        self.lines.iter().filter_map(listed).collect()
    }
}

/// A program that runs on while the test does something else, such as a consumer that waits for more records.
///
/// It runs until the test [stops](Self::stop) it or lets go of it.
pub struct Following {
    program: Program,
    stop_timeout: TimeSpan,
}

impl Following {
    pub(crate) fn of(program: Program, stop_timeout: TimeSpan) -> Self {
        Self { program, stop_timeout }
    }

    /// The first `count` lines that the program printed, once it printed that many.
    ///
    /// # Errors
    ///
    /// [`ProgramError::EndedEarly`] when the program ended before it printed them, and [`ProgramError::TimedOut`]
    /// when it did not print them within `within`. A program keeps as many lines as its configuration says, and
    /// a `count` above that never comes.
    pub async fn lines(&self, count: usize, within: TimeSpan) -> Result<Vec<String>, ProgramError> {
        let printed = self.program.writes(|lines, _| lines.len() >= count, within).await;
        match printed {
            Ok(()) => Ok(self.program.lines().into_iter().take(count).collect()),
            Err(stalled) => Err(self.program.stalled(stalled, &format!("its line {count}"), within)),
        }
    }

    /// Wait until the lines that the program keeps are what `reached` says, for at most `within`, and return them.
    /// `what` names what the test waits for, for the error.
    ///
    /// # Errors
    ///
    /// [`ProgramError::EndedEarly`] when the program ended first, and [`ProgramError::TimedOut`] when the time ran
    /// out first.
    pub async fn until(
        &self,
        what: &str,
        reached: impl Fn(&[String]) -> bool,
        within: TimeSpan,
    ) -> Result<Vec<String>, ProgramError> {
        match self.program.writes(|lines, _| reached(lines), within).await {
            Ok(()) => Ok(self.program.lines()),
            Err(stalled) => Err(self.program.stalled(stalled, what, within)),
        }
    }

    /// How many lines the program printed so far, kept or not.
    pub fn count(&self) -> u64 {
        self.program.count()
    }

    /// Wait until the program printed more than `count` lines: it still runs, and still gets something to print.
    ///
    /// # Errors
    ///
    /// [`ProgramError::EndedEarly`] when the program ended first, and [`ProgramError::TimedOut`] when it printed no
    /// more within `within`.
    pub async fn prints_past(&self, count: u64, within: TimeSpan) -> Result<(), ProgramError> {
        let printed = self.program.writes(|_, printed| printed > count, within).await;
        printed.map_err(|stalled| {
            self.program
                .stalled(stalled, &format!("a line after its line {count}"), within)
        })
    }

    /// Stop the program, and wait until it is gone.
    pub async fn stop(mut self) {
        // The test is done with the program, so how it ends is nothing that the test asked about.
        let _ = self.program.stop(self.stop_timeout).await;
    }
}

impl Kcat {
    /// Run kcat with `arguments` until it ends, and return what it printed.
    ///
    /// # Errors
    ///
    /// [`ProgramError`] when kcat did not start, failed, or did not end within the
    /// [run timeout](Self::run_timeout).
    pub async fn run<I, S>(&self, arguments: I) -> Result<Printed, ProgramError>
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        Printed::by(self.program(arguments).await?, self.run_timeout).await
    }

    /// Start kcat with `arguments`, for a run that does not end by itself, such as a consumer of a group.
    ///
    /// # Errors
    ///
    /// [`ProgramError`] when kcat did not start.
    pub async fn start<I, S>(&self, arguments: I) -> Result<Following, ProgramError>
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        Ok(Following::of(self.program(arguments).await?, self.stop_timeout))
    }

    async fn program<I, S>(&self, arguments: I) -> Result<Program, ProgramError>
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let arguments: Vec<String> = arguments.into_iter().map(Into::into).collect();
        Program::start(Start {
            image: &self.image,
            program: &format!("{KCAT} {}", arguments.join(" ")),
            joins: Joins::Network(&self.network),
            user: None,
            directory: None,
            entrypoint: None,
            arguments: &arguments,
            keeps: Keeps {
                lines: self.lines_kept,
                log_lines: self.log_lines_in_errors,
            },
        })
        .await
    }
}
