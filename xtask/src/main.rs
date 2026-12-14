//! The workspace's own checks: rules of `crates.md` and `CLAUDE.md` that the compiler and clippy cannot see.
//!
//! `cargo xtask [check ...]` runs the named checks, or every check without a name.
//! It prints one line per violation, and fails when it finds one.
//!
//! `cargo xtask --wasm-packages` runs no check.
//! It prints the crates that compile to WebAssembly, as the `--package` arguments of a cargo command.
//!
//! `cargo xtask --refresh-kafka 4.4.0` runs no check: it fetches Kafka's definitions of its protocol at that tag into
//! `xtask/kafka/`, which the `kafka-parity` check reads.
//!
//! `cargo xtask --list` runs no check either.
//! It prints every check as a JSON array of `{"name": …, "title": …}`, from which CI makes a job per check.

mod ci_parity;
mod crate_layout;
mod crate_names;
mod crypto_provider;
mod dyn_errors;
mod error_conversions;
mod error_fields;
mod error_messages;
mod error_types;
mod exhaustive_errors;
mod internal_crates;
mod kafka_definitions;
mod kafka_parity;
mod kafka_refresh;
mod kafka_sample;
mod manifest;
mod no_c;
mod sans_io;
mod source;
mod table;
mod test_support;
mod ui_theme;
mod ui_tokens;
mod wasm_crates;
mod workspace;
mod workspace_rules;
mod wrapped_errors;

use std::process::ExitCode;

use crate::crate_layout::CrateLayout;
use crate::wasm_crates::WasmCrates;
use crate::workspace::Workspace;

/// The argument that asks for the crates that compile to WebAssembly, instead of a check.
const WASM_PACKAGES: &str = "--wasm-packages";

/// The argument that asks for the list of checks, instead of a check.
const LIST: &str = "--list";

/// The argument that asks to fetch Kafka's definitions of its protocol at the tag that follows it, instead of a check.
const REFRESH_KAFKA: &str = "--refresh-kafka";

/// One check, by the name it has on the command line.
#[derive(Clone, Copy)]
enum Check {
    /// Every crate depends on what its row in `crates.md` lists.
    Dependencies,
    /// Every crate name starts with `gaslightmq_`, and its directory carries it.
    CrateNames,
    /// No crate that compiles to WebAssembly reaches the Kafka codec.
    WasmBoundary,
    /// Every crate builds with edition 2024, takes its dependencies from the workspace, and leaves `async-trait` out.
    WorkspaceRules,
    /// Sans-IO code is not async, and reaches no runtime, socket, file or system clock.
    SansIo,
    /// An error type keeps an error it holds in a field `error`, and its `source()` returns `None`.
    WrappedErrors,
    /// No crate shows a type of an internal crate, in what it offers or in what it documents.
    InternalCrates,
    /// Nothing names `dyn Error`: no code, no test and no doc example.
    DynErrors,
    /// No error type is `#[non_exhaustive]`.
    ExhaustiveErrors,
    /// Every field of an error type has a name, and a field `error` holds an error type of the workspace.
    ErrorFields,
    /// The message of an error writes the `error` and the `reason` it holds, each once.
    ErrorMessages,
    /// No `From` makes an error type from the error of a library or of the system.
    ErrorConversions,
    /// No crate that ships builds with a test-support crate, and every test-support crate declares itself.
    TestSupport,
    /// CI runs every check and every recipe of `just ci`, and each of its jobs blocks a merge.
    CiParity,
    /// Only `gaslightmq_tls` names a crypto provider, and every crate with the features of the providers passes them on.
    CryptoProvider,
    /// What ships compiles no C beyond the lists of `crates.md`.
    NoC,
    /// The UI styles with the tokens of its theme, and with no raw colour, arbitrary value or `dark:` variant.
    UiTokens,
    /// The theme of the UI gives every colour token a dark and a light value, both in OKLCH.
    UiTheme,
    /// The codec and the broker follow Kafka's own definitions of its protocol.
    KafkaParity,
}

impl Check {
    const ALL: [Check; 19] = [
        Check::Dependencies,
        Check::CrateNames,
        Check::WasmBoundary,
        Check::WorkspaceRules,
        Check::SansIo,
        Check::WrappedErrors,
        Check::InternalCrates,
        Check::DynErrors,
        Check::ExhaustiveErrors,
        Check::ErrorFields,
        Check::ErrorMessages,
        Check::ErrorConversions,
        Check::TestSupport,
        Check::CiParity,
        Check::CryptoProvider,
        Check::NoC,
        Check::UiTokens,
        Check::UiTheme,
        Check::KafkaParity,
    ];

    fn name(self) -> &'static str {
        match self {
            Check::Dependencies => "dependencies",
            Check::CrateNames => "crate-names",
            Check::WasmBoundary => "wasm-boundary",
            Check::WorkspaceRules => "workspace-rules",
            Check::SansIo => "sans-io",
            Check::WrappedErrors => "wrapped-errors",
            Check::InternalCrates => "internal-crates",
            Check::DynErrors => "dyn-errors",
            Check::ExhaustiveErrors => "exhaustive-errors",
            Check::ErrorFields => "error-fields",
            Check::ErrorMessages => "error-messages",
            Check::ErrorConversions => "error-conversions",
            Check::TestSupport => "test-support",
            Check::CiParity => "ci-parity",
            Check::CryptoProvider => "crypto-provider",
            Check::NoC => "no-c",
            Check::UiTokens => "ui-tokens",
            Check::UiTheme => "ui-theme",
            Check::KafkaParity => "kafka-parity",
        }
    }

    /// What the check holds the workspace to, short enough for the name of a CI job.
    fn title(self) -> &'static str {
        match self {
            Check::Dependencies => "every crate depends on what its row lists",
            Check::CrateNames => "crate names start with gaslightmq_",
            Check::WasmBoundary => "no WebAssembly crate reaches the Kafka codec",
            Check::WorkspaceRules => "edition 2024 and workspace dependencies",
            Check::SansIo => "sans-IO code does no IO",
            Check::WrappedErrors => "a held error is in a field error",
            Check::InternalCrates => "no crate shows an internal crate",
            Check::DynErrors => "no dyn Error",
            Check::ExhaustiveErrors => "no non_exhaustive error",
            Check::ErrorFields => "error fields have names",
            Check::ErrorMessages => "an error writes its error and reason once",
            Check::ErrorConversions => "no From from the error of a library",
            Check::TestSupport => "nothing that ships builds with test support",
            Check::CiParity => "CI runs every check and recipe of just ci",
            Check::CryptoProvider => "only tls names a crypto provider",
            Check::NoC => "what ships compiles no unlisted C",
            Check::UiTokens => "the UI styles with theme tokens only",
            Check::UiTheme => "every theme token in OKLCH, dark and light",
            Check::KafkaParity => "the codec and the broker follow Kafka's definitions",
        }
    }

    fn named(name: &str) -> Option<Check> {
        Check::ALL.into_iter().find(|check| check.name() == name)
    }

    /// The violations it finds, one line each, or the reason it could not look.
    fn run(self, workspace: &Workspace) -> Result<Vec<String>, String> {
        match self {
            Check::Dependencies => {
                let layout = CrateLayout::load(&workspace.root).map_err(|error| error.to_string())?;
                Ok(lines(&layout.violations(workspace)))
            }
            Check::CrateNames => Ok(lines(&crate_names::violations(workspace))),
            Check::WasmBoundary => {
                let layout = CrateLayout::load(&workspace.root).map_err(|error| error.to_string())?;
                let wasm_crates = WasmCrates::load(&workspace.root).map_err(|error| error.to_string())?;
                Ok(lines(&wasm_crates.violations(&layout, workspace)))
            }
            Check::WorkspaceRules => {
                let violations = workspace_rules::violations(workspace).map_err(|error| error.to_string())?;
                Ok(lines(&violations))
            }
            Check::SansIo => {
                let layout = CrateLayout::load(&workspace.root).map_err(|error| error.to_string())?;
                let violations = sans_io::violations(&layout, workspace).map_err(|error| error.to_string())?;
                Ok(lines(&violations))
            }
            Check::WrappedErrors => {
                let violations = wrapped_errors::violations(workspace).map_err(|error| error.to_string())?;
                Ok(lines(&violations))
            }
            Check::InternalCrates => {
                let violations = internal_crates::violations(workspace).map_err(|error| error.to_string())?;
                Ok(lines(&violations))
            }
            Check::DynErrors => {
                let violations = dyn_errors::violations(workspace).map_err(|error| error.to_string())?;
                Ok(lines(&violations))
            }
            Check::ExhaustiveErrors => {
                let violations = exhaustive_errors::violations(workspace).map_err(|error| error.to_string())?;
                Ok(lines(&violations))
            }
            Check::ErrorFields => {
                let violations = error_fields::violations(workspace).map_err(|error| error.to_string())?;
                Ok(lines(&violations))
            }
            Check::ErrorMessages => {
                let violations = error_messages::violations(workspace).map_err(|error| error.to_string())?;
                Ok(lines(&violations))
            }
            Check::ErrorConversions => {
                let violations = error_conversions::violations(workspace).map_err(|error| error.to_string())?;
                Ok(lines(&violations))
            }
            Check::TestSupport => Ok(lines(&test_support::violations(workspace))),
            Check::CiParity => {
                let checks = Check::ALL.map(Check::name);
                let violations = ci_parity::violations(&workspace.root, &checks).map_err(|error| error.to_string())?;
                Ok(lines(&violations))
            }
            Check::CryptoProvider => {
                let violations = crypto_provider::violations(workspace).map_err(|error| error.to_string())?;
                Ok(lines(&violations))
            }
            Check::NoC => {
                let violations = no_c::violations(workspace).map_err(|error| error.to_string())?;
                Ok(lines(&violations))
            }
            Check::UiTokens => {
                let violations = ui_tokens::violations(workspace).map_err(|error| error.to_string())?;
                Ok(lines(&violations))
            }
            Check::UiTheme => {
                let violations = ui_theme::violations(&workspace.root).map_err(|error| error.to_string())?;
                Ok(lines(&violations))
            }
            Check::KafkaParity => kafka_parity::violations(&workspace.root).map_err(|error| error.to_string()),
        }
    }
}

/// The crates of the WebAssembly table that exist, each as a `--package` argument of a cargo command.
fn wasm_packages() -> Result<Vec<String>, String> {
    let workspace = Workspace::load().map_err(|error| error.to_string())?;
    let wasm_crates = WasmCrates::load(&workspace.root).map_err(|error| error.to_string())?;
    let packages = wasm_crates.existing(&workspace);
    if packages.is_empty() {
        // Without a package, cargo would build the whole workspace.
        return Err(format!(
            "the workspace holds no crate that {} lists as compiling to WebAssembly",
            crate_layout::PATH
        ));
    }
    Ok(packages
        .into_iter()
        .map(|member| format!("--package {}", member.name))
        .collect())
}

/// Every check, as a JSON array of its name and its title.
fn list() -> serde_json::Value {
    Check::ALL
        .iter()
        .map(|check| serde_json::json!({ "name": check.name(), "title": check.title() }))
        .collect()
}

fn lines(violations: &[impl ToString]) -> Vec<String> {
    violations.iter().map(ToString::to_string).collect()
}

#[expect(
    clippy::print_stdout,
    clippy::print_stderr,
    reason = "a check reports on the terminal"
)]
fn main() -> ExitCode {
    let arguments: Vec<String> = std::env::args().skip(1).collect();
    if arguments == [LIST] {
        println!("{}", list());
        return ExitCode::SUCCESS;
    }
    if let [refresh, tag] = arguments.as_slice()
        && refresh == REFRESH_KAFKA
    {
        let refreshed = Workspace::load()
            .map_err(|error| error.to_string())
            .and_then(|workspace| kafka_refresh::refresh(&workspace.root, tag).map_err(|error| error.to_string()));
        return match refreshed {
            Ok(held) => {
                println!("{held}");
                ExitCode::SUCCESS
            }
            Err(reason) => {
                eprintln!("{reason}");
                ExitCode::from(2)
            }
        };
    }
    if arguments == [WASM_PACKAGES] {
        return match wasm_packages() {
            Ok(packages) => {
                println!("{}", packages.join("\n"));
                ExitCode::SUCCESS
            }
            Err(reason) => {
                eprintln!("{reason}");
                ExitCode::from(2)
            }
        };
    }

    let mut checks = Vec::new();
    for name in arguments {
        let Some(check) = Check::named(&name) else {
            let names: Vec<&str> = Check::ALL.iter().map(|check| check.name()).collect();
            eprintln!("there is no check `{name}`; the checks are {}", names.join(", "));
            return ExitCode::from(2);
        };
        checks.push(check);
    }
    if checks.is_empty() {
        checks = Check::ALL.to_vec();
    }

    let workspace = match Workspace::load() {
        Ok(workspace) => workspace,
        Err(error) => {
            eprintln!("{error}");
            return ExitCode::from(2);
        }
    };

    let mut passed = true;
    for check in checks {
        match check.run(&workspace) {
            Ok(violations) if violations.is_empty() => println!("✓ {}", check.name()),
            Ok(violations) => {
                passed = false;
                for violation in violations {
                    println!("✗ {}: {violation}", check.name());
                }
            }
            Err(reason) => {
                passed = false;
                println!("✗ {}: {reason}", check.name());
            }
        }
    }
    if passed { ExitCode::SUCCESS } else { ExitCode::FAILURE }
}
