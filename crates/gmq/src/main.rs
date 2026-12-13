//! `gmq`, the binary of GaslightMQ.
//!
//! | Command | Does |
//! |---|---|
//! | `gmq start [<environment>…]` | Runs the saved environments of the workspace, or those that `environments` of `gaslight.yaml` names, with the control plane and the UI in front of them. |
//! | `gmq start --upstream <bootstrap>` | Runs a proxy in front of a real cluster that no file describes, with the control plane and the UI in front of it. |
//! | `gmq start --simulated [--world <world>]` | Runs a proxy in front of a broker that no file describes: a fake cluster, which starts from a world of the workspace or from the empty World. |
//! | `gmq run [<environment>] --scenario <scenario>` | Runs one environment with a scenario, and ends once a Sequence ran its last step. |
//! | `gmq init [<directory>]` | Creates the layout of a workspace: `gaslight.yaml`, the directories of the definitions, and a `.gitignore`. |
//! | `gmq reload` | Asks a process that runs to read the files of its workspace again, and prints what changed. |
//! | `gmq health` | Asks a process that runs whether every environment that it was started with runs. The health check of a container. |
//!
//! `gmq --help` and `gmq <command> --help` name every flag, its environment variable and its default.
//!
//! # What it puts together
//!
//! `gmq` reads the flags, the variables, `gaslight.yaml` and the environments once, when it starts.
//! A flag wins over its variable, both over the environment and `gaslight.yaml`, and those over the default.
//! It hands the host and the control server their configuration, and neither reads a flag, a variable or a file of
//! its own.
//! It picks the stores of the workspace: the files of the directory that `--workspace` names, or of the directory
//! that it runs in when the start names a saved environment, the world of a broker or a scenario, or memory when it
//! names nothing of a workspace.
//! It hands the host the scratch files of a workspace that it may write, which keep the live rules of every
//! environment: without a workspace, and with a read-only one, they live in memory alone.
//! It makes the ID of the run from the randomness of the system, and hands it to the host.
//!
//! # Output
//!
//! What a command did goes to the standard output, one thing per line.
//! Why it failed goes to the standard error, and the command exits with a failure.
//! What GaslightMQ logs goes to the standard error too, from the level that `--log` or `GMQ_LOG` names and up:
//! `warn` until someone names another.
//! A workspace whose files do not read prints every file that does not, one per line.
//!
//! # Features
//!
//! | Feature | Adds |
//! |---|---|
//! | `refusal`, on by default | The refusal: a rule answers a call with an error code. |
//! | `rustls-aws-lc-rs`, on by default | The client of `gmq health` and `gmq reload` encrypts with `aws-lc-rs`. |
//! | `ring` | It encrypts with `ring`. A build needs this one or the one before, and with both it takes `aws-lc-rs`. |
//!
//! The lies that every build tells come without a feature: timing, silence and hang-up.
//!
//! `gmq health` and `gmq reload` reach an `http` or an `https` address. For an `https` address they trust the
//! certificate authorities of the machine, or those of the file that `--control-ca` names in their place.

#![expect(
    clippy::print_stdout,
    clippy::print_stderr,
    reason = "a command of the command line tells whoever runs it what it did, and why it failed"
)]

mod advertised;
mod brokers;
mod cli;
mod clock;
mod configuration;
mod control;
mod error;
mod health;
mod init;
mod log;
mod reload;
mod report;
mod scratch;
mod start;
mod stop;

use std::process::ExitCode;

use clap::Parser;

use crate::cli::{Command, Gmq};
use crate::error::{HealthError, StartError};
use crate::report::{HealthReport, ReloadReport};

#[tokio::main]
async fn main() -> ExitCode {
    let gmq = Gmq::parse();
    log::install(gmq.log);
    match gmq.command {
        Command::Start(flags) => started(start::start(flags).await),
        Command::Run(flags) => started(start::run(flags).await),
        Command::Init(flags) => match init::init(&flags).await {
            Ok(made) => {
                for path in made {
                    println!("created {}", path.display());
                }
                ExitCode::SUCCESS
            }
            Err(error) => {
                eprintln!("{error}");
                ExitCode::FAILURE
            }
        },
        Command::Health(flags) => match health::health(&flags).await {
            Ok(health) => {
                println!("{}", HealthReport(&health));
                ExitCode::SUCCESS
            }
            Err(HealthError::Unhealthy { error }) => {
                println!("{}", HealthReport(&error.health));
                eprintln!("{error}");
                ExitCode::FAILURE
            }
            Err(error) => {
                eprintln!("{error}");
                ExitCode::FAILURE
            }
        },
        Command::Reload(flags) => match reload::reload(&flags).await {
            Ok(reloaded) => {
                println!("{}", ReloadReport(&reloaded));
                ExitCode::SUCCESS
            }
            Err(error) => {
                eprintln!("{error}");
                ExitCode::FAILURE
            }
        },
    }
}

/// How a start or a run ended: with success, or with why it did not start.
fn started(result: Result<(), StartError>) -> ExitCode {
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(StartError::WorkspaceUnreadable { directory, error }) => {
            eprintln!("the files of the workspace in {} do not read:", directory.display());
            for file in &error.errors {
                eprintln!("{file}");
            }
            ExitCode::FAILURE
        }
        Err(error) => {
            eprintln!("{error}");
            ExitCode::FAILURE
        }
    }
}
