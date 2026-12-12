//! The check that what ships compiles no C beyond the lists of `crates.md`.
//!
//! `crates.md` says, under "C code", that what ships compiles as little C as it can, and that every piece of it is
//! on a list with its reason. The lists are [`COMPILES_C`] and [`DECLARES_ONLY`] here, with the reasons that
//! `crates.md` gives them.
//!
//! The check asks `cargo tree` for the graph of each crate that ships, in each build and for each target: the
//! dependencies and the build dependencies, with what their build scripts build with, as `Cargo.lock` pins them.
//! It builds nothing. Cargo fetches the sources of a package that the machine does not hold yet.
//!
//! | What ships | Targets | Builds |
//! |---|---|---|
//! | `gmq`, `gaslightmq`, `gaslightmq_test`, `gaslightmq_testcontainers` | the two of the image, `x86_64-unknown-linux-gnu`, `aarch64-apple-darwin` | the default features, and `ring` in place of the default provider |
//! | `gaslightmq_ui` | `wasm32-unknown-unknown` | the default features |
//!
//! A crate compiles C when one of its own build dependencies is a C compiler driver, `cc`, or `cmake`.
//! It binds a library when its name ends in `-sys`. The check fails, with the target, the build, the crate that
//! ships and the path of dependencies from it, when a graph holds:
//!
//! - a crate that compiles C and is not on the first list for that build;
//! - a `-sys` crate on neither list;
//! - a generator of bindings, `bindgen`, or the bindings of OpenSSL, `openssl-sys`;
//! - `cmake` or a probe for a library of the system, `pkg-config` or `vcpkg`, as a build dependency of a crate that
//!   the first list does not allow it for;
//! - the C of the provider that the build did not ask for: `ring` in the default build, `aws-lc-sys` in the other;
//! - for `wasm32`, a crate that compiles C at all.
//!
//! It then reads a graph with one planted violation of each kind, and fails unless it finds every one.
//!
//! What the check does not catch:
//!
//! - C that a build script compiles without `cc` or `cmake`, by calling a compiler itself, or a library that a crate
//!   links without a name in `-sys`. The check reads the graph, and not the build scripts.
//! - Whether a build script that may run `cmake` or a probe runs it: a crate on the first list may have them.
//! - A target or a build other than those of the table above.

use std::collections::BTreeMap;
use std::fmt;
use std::path::Path;
use std::process::Command;

use crate::workspace::Workspace;

/// The targets of the native builds: the two of the image, a Linux with glibc, and a Mac.
const NATIVE_TARGETS: [&str; 4] = [
    "x86_64-unknown-linux-musl",
    "aarch64-unknown-linux-musl",
    "x86_64-unknown-linux-gnu",
    "aarch64-apple-darwin",
];

/// The target of the browser.
const WASM_TARGET: &str = "wasm32-unknown-unknown";

/// The crates that ship for a native target.
const NATIVE_ROOTS: [&str; 4] = ["gmq", "gaslightmq", "gaslightmq_test", "gaslightmq_testcontainers"];

/// The crate that ships for the browser.
const WASM_ROOT: &str = "gaslightmq_ui";

/// The features of the two crypto providers.
const DEFAULT_PROVIDER: &str = "rustls-aws-lc-rs";
const RING_PROVIDER: &str = "ring";

/// The build dependencies that make a crate compile C: a C compiler driver, and `cmake`.
const COMPILERS: [&str; 2] = ["cc", "cmake"];

/// The build dependencies that only a crate of the first list may have, and only where it says so.
const TOOLS: [&str; 3] = ["cmake", "pkg-config", "vcpkg"];

/// The crates that no graph holds: a generator of bindings, and the bindings of OpenSSL.
const FORBIDDEN: [&str; 2] = ["bindgen", "openssl-sys"];

/// The suffix of a crate that binds a library.
const BINDS: &str = "-sys";

/// A crate that compiles C and ships, in the builds and with the tools that the first list of `crates.md` names.
struct Accepted {
    name: &'static str,
    builds: &'static [Build],
    tools: &'static [&'static str],
    #[expect(dead_code, reason = "the reason stands beside the crate, as crates.md writes it")]
    reason: &'static str,
}

/// The first list: the crates that compile C, on the four native targets.
const COMPILES_C: [Accepted; 4] = [
    Accepted {
        name: "aws-lc-sys",
        builds: &[Build::Default],
        tools: &["cmake", "pkg-config"],
        reason: "The crypto provider of the default build. It has CMake and a probe for libraries among its build \
                 dependencies, and runs neither on these targets.",
    },
    Accepted {
        name: "ring",
        builds: &[Build::Ring],
        tools: &[],
        reason: "The crypto provider of that build.",
    },
    Accepted {
        name: "zstd-sys",
        builds: &[Build::Default, Build::Ring],
        tools: &["pkg-config"],
        reason: "Zstandard: the codec of a recording, and one of the codecs of Kafka's records. Its build script has \
                 a probe for the library of the system, and uses it only when someone tells it to.",
    },
    Accepted {
        name: "lz4-sys",
        builds: &[Build::Default, Build::Ring],
        tools: &[],
        reason: "LZ4: one of the codecs of Kafka's records. A proxy and a broker read whatever a client sends.",
    },
];

/// A `-sys` crate that compiles and links nothing of its own, on the targets that the second list names.
struct DeclaresOnly {
    name: &'static str,
    targets: &'static [&'static str],
    #[expect(dead_code, reason = "the reason stands beside the crate, as crates.md writes it")]
    reason: &'static str,
}

/// The second list: the `-sys` crates that compile and link nothing of their own.
const DECLARES_ONLY: [DeclaresOnly; 5] = [
    DeclaresOnly {
        name: "linux-raw-sys",
        targets: &[
            "x86_64-unknown-linux-musl",
            "aarch64-unknown-linux-musl",
            "x86_64-unknown-linux-gnu",
        ],
        reason: "The system calls of Linux, declared in Rust.",
    },
    DeclaresOnly {
        name: "core-foundation-sys",
        targets: &["aarch64-apple-darwin"],
        reason: "Declarations of a framework that every macOS has. It comes with reading the authorities of the \
                 machine.",
    },
    DeclaresOnly {
        name: "security-framework-sys",
        targets: &["aarch64-apple-darwin"],
        reason: "The same, for the framework that holds the authorities of the machine.",
    },
    DeclaresOnly {
        name: "js-sys",
        targets: &[WASM_TARGET],
        reason: "Declarations of what a browser has.",
    },
    DeclaresOnly {
        name: "web-sys",
        targets: &[WASM_TARGET],
        reason: "The same.",
    },
];

/// A build of what ships, by the crypto provider that it picks.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Build {
    /// The default features, with `aws-lc-rs`.
    Default,
    /// `ring` in place of the default provider, with the other default features as they are.
    Ring,
}

impl Build {
    /// The C of the provider that this build did not ask for.
    fn other_provider(self) -> &'static str {
        match self {
            Build::Default => "ring",
            Build::Ring => "aws-lc-sys",
        }
    }
}

impl fmt::Display for Build {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Build::Default => f.write_str("the default build"),
            Build::Ring => f.write_str("the `ring` build"),
        }
    }
}

/// One graph that the check reads: a crate that ships, for a target, in a build.
struct Context<'a> {
    root: &'a str,
    target: &'a str,
    build: Build,
}

impl Context<'_> {
    fn is_wasm(&self) -> bool {
        self.target == WASM_TARGET
    }
}

/// Every piece of C in what ships that no list names, or the reason the check could not look.
pub fn violations(workspace: &Workspace) -> Result<Vec<CViolation>, NoCError> {
    planted_violations_are_found()?;
    let mut violations = Vec::new();
    for root in NATIVE_ROOTS {
        let defaults = workspace
            .members
            .iter()
            .find(|member| member.name == root)
            .ok_or(NoCError::NoSuchCrate { name: root })?
            .features
            .get("default")
            .cloned()
            .unwrap_or_default();
        let ring: Vec<String> = defaults
            .iter()
            .filter(|feature| *feature != DEFAULT_PROVIDER)
            .cloned()
            .chain([RING_PROVIDER.to_owned()])
            .collect();
        for target in NATIVE_TARGETS {
            for (build, features) in [(Build::Default, None), (Build::Ring, Some(ring.join(",")))] {
                let context = Context { root, target, build };
                let graph = Graph::parse(&tree(&workspace.root, &context, features.as_deref())?);
                violations.extend(of(&graph, &context));
            }
        }
    }
    let context = Context {
        root: WASM_ROOT,
        target: WASM_TARGET,
        build: Build::Default,
    };
    let graph = Graph::parse(&tree(&workspace.root, &context, None)?);
    violations.extend(of(&graph, &context));
    Ok(violations)
}

/// What `cargo tree` prints for a context: the crate, its dependencies and its build dependencies, for the target.
/// `features` is `None` for the default features, and the features in their place otherwise.
fn tree(root: &Path, context: &Context<'_>, features: Option<&str>) -> Result<String, NoCError> {
    // `cargo run` names the cargo that started it, which need not be the one on the `PATH`.
    let cargo = std::env::var_os("CARGO").unwrap_or_else(|| "cargo".into());
    let mut command = Command::new(cargo);
    command
        .current_dir(root)
        .args([
            "tree",
            "--locked",
            "--package",
            context.root,
            "--target",
            context.target,
        ])
        .args(["--edges", "normal,build", "--charset", "ascii", "--format", "{p}"]);
    if let Some(features) = features {
        command.args(["--no-default-features", "--features", features]);
    }
    let output = command.output().map_err(|error| NoCError::CargoDidNotStart {
        reason: error.to_string(),
    })?;
    if !output.status.success() {
        return Err(NoCError::CargoFailed {
            context: format!("{}, {} of `{}`", context.target, context.build, context.root),
            stderr: String::from_utf8_lossy(&output.stderr).trim().to_owned(),
        });
    }
    Ok(String::from_utf8_lossy(&output.stdout).into_owned())
}

/// The graph of one crate, as `cargo tree` prints it.
#[derive(Default)]
struct Graph {
    /// Every package, by its name and version, with the name alone.
    names: BTreeMap<String, String>,
    /// The package through which each one first came in. The crate that ships has none.
    parents: BTreeMap<String, String>,
    /// The build dependencies of each package, by their names.
    build_dependencies: BTreeMap<String, Vec<String>>,
}

impl Graph {
    /// Reads the tree that `cargo tree --charset ascii --format {p}` prints.
    ///
    /// A line is a package below the one at the indent before it, four signs to a level: `|-- cc v1.2.62`.
    /// A line `[build-dependencies]` at the indent of a package's name starts its build dependencies.
    /// A package printed before ends in `(*)`, and its dependencies stand where it was printed first.
    fn parse(text: &str) -> Graph {
        let mut graph = Graph::default();
        // The package at each depth on the way down, and whether its dependencies are build dependencies now.
        let mut above: Vec<(String, bool)> = Vec::new();
        for line in text.lines() {
            let Some(start) = line.find(|c: char| c.is_alphanumeric() || c == '[') else {
                continue;
            };
            let depth = start / 4;
            let written = &line[start..];
            if written.starts_with('[') {
                if let Some(parent) = above.get_mut(depth) {
                    parent.1 = written == "[build-dependencies]";
                }
                continue;
            }
            let mut words = written.split_whitespace();
            let (Some(name), Some(version)) = (words.next(), words.next()) else {
                continue;
            };
            let key = format!("{name} {version}");
            above.truncate(depth);
            if let Some((parent, build)) = above.last() {
                graph.parents.entry(key.clone()).or_insert_with(|| parent.clone());
                if *build {
                    graph
                        .build_dependencies
                        .entry(parent.clone())
                        .or_default()
                        .push(name.to_owned());
                }
            }
            graph.names.insert(key.clone(), name.to_owned());
            above.push((key, false));
        }
        graph
    }

    /// The names of the packages from the crate that ships down to `key`.
    fn path(&self, key: &str) -> Vec<String> {
        let mut path = vec![self.names.get(key).cloned().unwrap_or_default()];
        let mut at = key;
        while let Some(parent) = self.parents.get(at) {
            path.push(self.names.get(parent).cloned().unwrap_or_default());
            at = parent;
        }
        path.reverse();
        path
    }
}

/// The violations of one graph.
fn of(graph: &Graph, context: &Context<'_>) -> Vec<CViolation> {
    let mut violations = Vec::new();
    for (key, name) in &graph.names {
        let found = |kind: Kind| CViolation {
            kind,
            package: name.clone(),
            root: context.root.to_owned(),
            target: context.target.to_owned(),
            build: context.build,
            path: graph.path(key),
        };
        let build_dependencies = graph.build_dependencies.get(key).map_or(&[][..], Vec::as_slice);
        let compiles = build_dependencies
            .iter()
            .any(|dependency| COMPILERS.contains(&dependency.as_str()));
        let accepted = COMPILES_C
            .iter()
            .find(|accepted| accepted.name == name && accepted.builds.contains(&context.build) && !context.is_wasm());
        if FORBIDDEN.contains(&name.as_str()) {
            violations.push(found(Kind::Forbidden));
            continue;
        }
        if name == context.build.other_provider() && !context.is_wasm() {
            violations.push(found(Kind::OtherProvider));
            continue;
        }
        if compiles && accepted.is_none() {
            violations.push(found(Kind::CompilesC));
        } else if name.ends_with(BINDS)
            && accepted.is_none()
            && !DECLARES_ONLY
                .iter()
                .any(|declares| declares.name == name && declares.targets.contains(&context.target))
        {
            violations.push(found(Kind::UnlistedBinding));
        }
        for tool in build_dependencies
            .iter()
            .filter(|dependency| TOOLS.contains(&dependency.as_str()))
        {
            if !accepted.is_some_and(|accepted| accepted.tools.contains(&tool.as_str())) {
                violations.push(found(Kind::Tool { tool: tool.clone() }));
            }
        }
    }
    violations
}

/// The graph with one planted violation of each kind, for the default build of a Linux target.
const PLANTED: &str = "\
planted v0.0.0
|-- libgit2-sys v0.17.0
|   [build-dependencies]
|   `-- cc v1.2.0
|-- mystery-sys v0.1.0
|-- openssl-sys v0.9.0
|-- lz4-sys v1.11.0
|   [build-dependencies]
|   |-- cc v1.2.0 (*)
|   `-- pkg-config v0.3.0
|-- ring v0.17.0
|   [build-dependencies]
|   `-- cc v1.2.0 (*)
`-- tool v0.1.0
    [build-dependencies]
    `-- bindgen v0.70.0
";

/// The graph with C in a build for the browser.
const PLANTED_IN_THE_BROWSER: &str = "\
planted v0.0.0
`-- zstd-sys v2.0.0
    [build-dependencies]
    `-- cc v1.2.0
";

/// Runs the check against the planted graphs, and fails unless it finds every kind of violation.
fn planted_violations_are_found() -> Result<(), NoCError> {
    let native = Context {
        root: "planted",
        target: NATIVE_TARGETS[0],
        build: Build::Default,
    };
    let browser = Context {
        root: "planted",
        target: WASM_TARGET,
        build: Build::Default,
    };
    let found = of(&Graph::parse(PLANTED), &native);
    let in_the_browser = of(&Graph::parse(PLANTED_IN_THE_BROWSER), &browser);
    let expected = [
        ("libgit2-sys", Kind::CompilesC),
        ("mystery-sys", Kind::UnlistedBinding),
        ("openssl-sys", Kind::Forbidden),
        ("bindgen", Kind::Forbidden),
        (
            "lz4-sys",
            Kind::Tool {
                tool: "pkg-config".to_owned(),
            },
        ),
        ("ring", Kind::OtherProvider),
    ];
    let mut missed: Vec<String> = expected
        .into_iter()
        .filter(|(package, kind)| {
            !found
                .iter()
                .any(|violation| violation.package == *package && violation.kind == *kind)
        })
        .map(|(package, kind)| format!("{kind} `{package}`"))
        .collect();
    if !in_the_browser
        .iter()
        .any(|violation| violation.package == "zstd-sys" && violation.kind == Kind::CompilesC)
    {
        missed.push("C in the browser".to_owned());
    }
    if missed.is_empty() {
        Ok(())
    } else {
        Err(NoCError::BlindToPlanted {
            missed: missed.join(", "),
        })
    }
}

/// What a piece of C in a graph breaks.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Kind {
    /// It compiles C, and the first list does not name it for that build and target.
    CompilesC,
    /// It binds a library, and neither list names it for that target.
    UnlistedBinding,
    /// It generates bindings, or binds OpenSSL.
    Forbidden,
    /// It has `cmake` or a probe for a library of the system, and the first list does not allow it.
    Tool { tool: String },
    /// It is the C of the provider that the build did not ask for.
    OtherProvider,
}

impl fmt::Display for Kind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Kind::CompilesC => f.write_str("compiles C, and the list of accepted C does not name it for this build"),
            Kind::UnlistedBinding => f.write_str("binds a library, and neither list of accepted C names it"),
            Kind::Forbidden => f.write_str("generates bindings or binds OpenSSL, which nothing that ships does"),
            Kind::Tool { tool } => write!(
                f,
                "builds with `{tool}`, which the list of accepted C does not allow it"
            ),
            Kind::OtherProvider => f.write_str("is the C of the crypto provider that this build did not ask for"),
        }
    }
}

/// A piece of C in what ships that no list names: the crate, the graph that holds it, and the way to it.
#[derive(Debug)]
pub struct CViolation {
    kind: Kind,
    package: String,
    root: String,
    target: String,
    build: Build,
    path: Vec<String>,
}

impl fmt::Display for CViolation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}, {} of `{}`: `{}` {}, through {}",
            self.target,
            self.build,
            self.root,
            self.package,
            self.kind,
            self.path.join(" > ")
        )
    }
}

/// Why the check could not look.
#[derive(Debug, thiserror::Error)]
pub enum NoCError {
    #[error("`cargo tree` did not start: {reason}")]
    CargoDidNotStart { reason: String },
    #[error("`cargo tree` failed for {context}: {stderr}")]
    CargoFailed { context: String, stderr: String },
    #[error("the workspace has no crate `{name}`, which ships")]
    NoSuchCrate { name: &'static str },
    #[error("the check did not find what was planted in its own graph: {missed}")]
    BlindToPlanted { missed: String },
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The default build of `gmq` for the first target of the image.
    const GMQ: Context<'static> = Context {
        root: "gmq",
        target: NATIVE_TARGETS[0],
        build: Build::Default,
    };

    /// The `ring` build of `gmq` for the same target.
    const GMQ_WITH_RING: Context<'static> = Context {
        root: "gmq",
        target: NATIVE_TARGETS[0],
        build: Build::Ring,
    };

    /// A graph of the default build as it is: the provider of the build and a codec, each with its tools.
    const AS_IT_IS: &str = "\
gmq v0.3.0 (/repo/crates/gmq)
|-- gaslightmq_recording_compression v0.3.0 (/repo/crates/gaslightmq_recording_compression)
|   `-- zstd-safe v7.2.4
|       `-- zstd-sys v2.0.16+zstd.1.5.7
|           [build-dependencies]
|           |-- cc v1.2.62
|           |   `-- shlex v1.3.0
|           `-- pkg-config v0.3.33
`-- gaslightmq_control_client v0.3.0 (/repo/crates/gaslightmq_control_client)
    |-- gaslightmq_tls v0.3.0 (/repo/crates/gaslightmq_tls)
    |   `-- aws-lc-rs v1.17.0
    |       `-- aws-lc-sys v0.48.0
    |           [build-dependencies]
    |           |-- cc v1.2.62 (*)
    |           |-- cmake v0.1.58
    |           |   `-- cc v1.2.62 (*)
    |           `-- pkg-config v0.3.33
    `-- rustix v1.1.2
        `-- linux-raw-sys v0.11.0
";

    #[test]
    fn the_graph_of_the_default_build_as_it_is_passes() {
        assert_eq!(of(&Graph::parse(AS_IT_IS), &GMQ).len(), 0);
    }

    #[test]
    fn the_provider_of_the_default_build_in_the_ring_build_fails_with_the_way_to_it() {
        let violations = of(&Graph::parse(AS_IT_IS), &GMQ_WITH_RING);

        let lines: Vec<String> = violations.iter().map(ToString::to_string).collect();
        assert_eq!(
            lines,
            [
                "x86_64-unknown-linux-musl, the `ring` build of `gmq`: `aws-lc-sys` is the C of the crypto provider \
              that this build did not ask for, through gmq > gaslightmq_control_client > gaslightmq_tls > \
              aws-lc-rs > aws-lc-sys"
            ]
        );
    }

    #[test]
    fn a_crate_below_a_line_of_build_dependencies_is_a_build_dependency_of_the_crate_above_it() {
        let graph = Graph::parse(AS_IT_IS);

        assert_eq!(
            graph.build_dependencies.get("zstd-sys v2.0.16+zstd.1.5.7"),
            Some(&vec!["cc".to_owned(), "pkg-config".to_owned()])
        );
        assert_eq!(graph.build_dependencies.get("zstd-safe v7.2.4"), None);
    }

    #[test]
    fn every_planted_violation_is_found() {
        assert!(planted_violations_are_found().is_ok());
    }
}
