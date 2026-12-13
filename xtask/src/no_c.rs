//! The check that what ships compiles and links no C beyond the lists of `crates.md`.
//!
//! `crates.md` says, under "C code", that what ships compiles as little C as it can, and that every piece of it is
//! on a list with its reason. The check reads the two lists from there, so they are the only lists.
//!
//! The check asks `cargo tree` for the graph of each crate that ships, in each build and for each target: the
//! dependencies and the build dependencies, with what their build scripts build with, as the root `Cargo.lock` pins
//! them. It asks `cargo metadata` once for the `links` of every package. It builds nothing. Cargo fetches the sources
//! of a package that the machine does not hold yet.
//!
//! | What ships | Targets | Builds |
//! |---|---|---|
//! | `gmq`, `gaslightmq`, `gaslightmq_test`, `gaslightmq_testcontainers` | the two of the image, `x86_64-unknown-linux-gnu`, `aarch64-apple-darwin` | the default features, and `ring` in place of the default provider |
//! | `gaslightmq_ui` | `wasm32-unknown-unknown` | the default features |
//!
//! A crate compiles C when a C compiler driver, `cc`, or `cmake` is anywhere below its build dependencies, also
//! through a helper of a build. It links a library when its name ends in `-sys` or it has `links`. The check fails,
//! with the target, the build, the crate that ships, the path of dependencies from it, and what to do, when a graph
//! holds:
//!
//! - a crate that compiles C and is not on the first list for that build;
//! - a crate that links a library and is on neither list for that build and target;
//! - a generator of bindings, `bindgen`, or the bindings of OpenSSL, `openssl-sys`;
//! - `cmake` or a probe for a library of the system, `pkg-config` or `vcpkg`, as a build dependency of its own of a
//!   crate that the first list does not allow it for;
//! - the C of the provider that the build did not ask for: `ring` in the default build, `aws-lc-sys` and
//!   `aws-lc-rs` in the other;
//! - for `wasm32`, a crate of the target that compiles C at all.
//!
//! Cargo builds a build dependency, a procedural macro, and everything below either, for the machine that builds,
//! and resolves it for that machine, not for the target: `cargo tree --target T` shows other such crates on a Linux
//! than on a Mac, and prints a package that the target and the machine both use twice, once for each. The check
//! tells them apart by where cargo prints them, and judges a crate of the machine for the native targets of the
//! system of the machine that it runs on, `linux` or `macos`, and stops on a machine of another system: it passes
//! when the first list names it for the build, or the second list names it for one of those targets, in every graph,
//! `wasm32` among them. A violation says that the crate is one of the machine, and names its system.
//!
//! A crate reported in several graphs is reported once, with each target and build and the crates that ship of the
//! graphs that hold it, and the path of dependencies in the first one, as cargo printed it.
//!
//! The lists hold the check to them too. It fails when a crate of the first list is in a graph and compiles no C
//! there, for its row is stale or the check no longer reads the graph that cargo prints. It fails when a row names a
//! target that it does not need, and asks to remove a row that needs none of its targets: a target is stale when no
//! graph for it holds the crate as a crate of that target, and, for a native target of the system of the machine
//! that the check runs on, when no graph holds the crate as a crate of the machine either. A native target of another
//! system is never stale, for only a machine of that system knows what it builds with. A row of the first list names
//! no target: it is stale when no graph holds its crate as a crate of a target, and the machine builds with it
//! nowhere either. One machine therefore never asks to remove a target that a machine of another system asks for,
//! and a row only when it is of the first list and its crate is one that only machines of another system build
//! with. The check stops when a row gives no reason or names a crate that has a row already.
//!
//! Before it reads the graphs of what ships, it reads a graph with one planted violation of each kind, and fails
//! unless it finds every one. The planted crates have made-up names, which no list names, beside the crates that the
//! check names itself: `cc`, `pkg-config`, `bindgen`, `openssl-sys` and `ring`.
//!
//! What the check does not catch:
//!
//! - C that a build script compiles by calling a compiler itself, without `cc` or `cmake` below it, in a crate
//!   without `-sys` in its name and without `links`.
//! - Whether a build script that may run `cmake` or a probe runs it: a crate on the first list may have them.
//! - A probe for a library of the system behind a helper, such as `system-deps`, which is no build dependency of
//!   its own of the crate.
//! - A feature that no build of the table above turns on, and the C that it would bring in.
//! - A crate of the machine that only machines of another system pull in: the check sees what cargo resolves for the
//!   machine that it runs on, which is a Linux in CI. Neither does it tell apart machines of one system with another
//!   architecture or C library, which may pull in other crates.
//! - A target of the second list of another system than the one of the machine that the check runs on, which no
//!   graph for that target holds: a machine of that system may need it.
//! - A crate of the first list that only machines of another system build with: the check on this machine asks to
//!   remove its row.
//! - A crate of the target that a row of the second list allows for the native targets, which the row was written
//!   for as a crate of the machine: the lists do not say for which of the two a row is.
//! - A build or a tool of the first list that its crate no longer has: a machine of another system may resolve the
//!   build dependencies of the crate otherwise, and build with the crate in that build.
//! - A target or a build other than those of the table above, and the lock files of the examples, which are
//!   workspaces of their own.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;
use std::path::Path;
use std::process::Command;

use serde::Deserialize;

use crate::crate_layout::PATH;
use crate::table;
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

/// The build dependencies that make a crate compile C, wherever they are below its build dependencies.
const COMPILERS: [&str; 2] = ["cc", "cmake"];

/// The build dependencies of its own that only a crate of the first list may have, and only where it says so.
const TOOLS: [&str; 3] = ["cmake", "pkg-config", "vcpkg"];

/// The crates that no graph holds: a generator of bindings, and the bindings of OpenSSL.
const FORBIDDEN: [&str; 2] = ["bindgen", "openssl-sys"];

/// The suffix of a crate that binds a library.
const BINDS: &str = "-sys";

/// The header of the first list of `crates.md`: the crates that compile C.
const COMPILES_C_HEADER: &str = "| Crate | Builds | Tools | Reason |";

/// The header of the second list of `crates.md`: the crates that link or declare and compile nothing.
const LINKS_NOTHING_HEADER: &str = "| Crate | Targets | Reason |";

/// A build of what ships, by the crypto provider that it picks.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Build {
    /// The default features, with `aws-lc-rs`.
    Default,
    /// `ring` in place of the default provider, with the other default features as they are.
    Ring,
}

impl Build {
    /// The build that a cell of the first list names: `default` or `ring`.
    fn named(name: &str) -> Option<Build> {
        match name {
            "default" => Some(Build::Default),
            "ring" => Some(Build::Ring),
            _ => None,
        }
    }

    /// The C of the provider that this build did not ask for.
    fn other_provider(self) -> &'static [&'static str] {
        match self {
            Build::Default => &["ring"],
            Build::Ring => &["aws-lc-sys", "aws-lc-rs"],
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

/// A row of the first list: a crate that compiles C.
#[derive(Debug, PartialEq)]
struct CompilesC {
    /// Its line in `crates.md`.
    line: usize,
    /// The builds that may hold it.
    builds: Vec<Build>,
    /// The tools beside the compiler that it may have among its build dependencies.
    tools: Vec<String>,
}

/// A row of the second list: a crate that links or declares and compiles nothing.
#[derive(Debug, PartialEq)]
struct LinksNothing {
    /// Its line in `crates.md`.
    line: usize,
    /// The targets that may hold it.
    targets: Vec<String>,
}

/// The two lists of `crates.md`.
#[derive(Debug, Default, PartialEq)]
struct Lists {
    /// The crates that compile C, by their name.
    compiles_c: BTreeMap<String, CompilesC>,
    /// The crates that link or declare and compile nothing, by their name.
    links_nothing: BTreeMap<String, LinksNothing>,
}

impl Lists {
    fn load(root: &Path) -> Result<Lists, NoCError> {
        let text = std::fs::read_to_string(root.join(PATH)).map_err(|error| NoCError::ListsUnreadable {
            reason: error.to_string(),
        })?;
        Lists::parse(&text)
    }

    fn parse(text: &str) -> Result<Lists, NoCError> {
        let mut lists = Lists::default();
        // The line of the row of each crate, of either list.
        let mut rows: BTreeMap<String, usize> = BTreeMap::new();
        let mut first_row = |name: &str, line: usize| match rows.insert(name.to_owned(), line) {
            Some(first) => Err(NoCError::DuplicateRow {
                line,
                name: name.to_owned(),
                first,
            }),
            None => Ok(()),
        };
        for row in table::rows(text, COMPILES_C_HEADER) {
            let malformed = || NoCError::MalformedRow { line: row.line };
            let [name, builds, tools, reason] = row.cells[..] else {
                return Err(malformed());
            };
            let name = one_name(name).ok_or_else(malformed)?;
            let builds = names(builds)
                .ok_or_else(malformed)?
                .iter()
                .map(|build| Build::named(build))
                .collect::<Option<Vec<Build>>>()
                .ok_or_else(malformed)?;
            let tools = names(tools).ok_or_else(malformed)?;
            has_a_reason(reason, row.line, &name)?;
            first_row(&name, row.line)?;
            lists.compiles_c.insert(
                name,
                CompilesC {
                    line: row.line,
                    builds,
                    tools,
                },
            );
        }
        for row in table::rows(text, LINKS_NOTHING_HEADER) {
            let malformed = || NoCError::MalformedRow { line: row.line };
            let [name, targets, reason] = row.cells[..] else {
                return Err(malformed());
            };
            let name = one_name(name).ok_or_else(malformed)?;
            let targets = names(targets).ok_or_else(malformed)?;
            has_a_reason(reason, row.line, &name)?;
            first_row(&name, row.line)?;
            lists.links_nothing.insert(
                name,
                LinksNothing {
                    line: row.line,
                    targets,
                },
            );
        }
        if lists.compiles_c.is_empty() || lists.links_nothing.is_empty() {
            return Err(NoCError::NoLists);
        }
        Ok(lists)
    }
}

/// The one name in backticks of a cell. `None` when it holds another number of names, or a part not in backticks.
fn one_name(cell: &str) -> Option<String> {
    let [name] = <[String; 1]>::try_from(names(cell)?).ok()?;
    Some(name)
}

/// Whether the reason of the row of `name` on `line` says something: it is neither empty nor `—`.
fn has_a_reason(reason: &str, line: usize, name: &str) -> Result<(), NoCError> {
    if reason.is_empty() || reason == "—" {
        return Err(NoCError::NoReason {
            line,
            name: name.to_owned(),
        });
    }
    Ok(())
}

/// The names in backticks of a cell, separated by commas, or none for `—`. `None` when a part is not in backticks.
fn names(cell: &str) -> Option<Vec<String>> {
    if cell == "—" {
        return Some(Vec::new());
    }
    cell.split(',')
        .map(|name| {
            let name = name.trim().strip_prefix('`')?.strip_suffix('`')?;
            (!name.is_empty()).then(|| name.to_owned())
        })
        .collect()
}

/// The `links` of the packages, by their name and version as `cargo tree` prints them: `zstd-sys v2.0.16`.
type Links = BTreeMap<String, String>;

/// One graph that the check asks for: a crate that ships, for a target, in a build, with the features in place of
/// the defaults that the build names.
#[derive(Debug, PartialEq)]
struct Invocation<'a> {
    root: &'a str,
    target: &'a str,
    build: Build,
    features: Option<Vec<String>>,
}

impl fmt::Display for Invocation<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}, {} of `{}`", self.target, self.build, self.root)
    }
}

impl Invocation<'_> {
    fn is_wasm(&self) -> bool {
        self.target == WASM_TARGET
    }

    /// The arguments of `cargo` that print the graph.
    fn arguments(&self) -> Vec<String> {
        let mut arguments: Vec<String> = [
            "tree",
            "--locked",
            // The colours of a terminal, which `CARGO_TERM_COLOR=always` turns on in CI, are no part of the tree.
            "--color",
            "never",
            "--package",
            self.root,
            "--target",
            self.target,
            "--edges",
            "normal,build",
            "--charset",
            "ascii",
            "--format",
            "{p}",
        ]
        .map(str::to_owned)
        .to_vec();
        if let Some(features) = &self.features {
            arguments.extend([
                "--no-default-features".to_owned(),
                "--features".to_owned(),
                features.join(","),
            ]);
        }
        arguments
    }
}

/// The features of the `ring` build of a crate: its default features, with `ring` in place of the default provider.
fn ring_features(defaults: &[String]) -> Vec<String> {
    defaults
        .iter()
        .filter(|feature| *feature != DEFAULT_PROVIDER)
        .cloned()
        .chain([RING_PROVIDER.to_owned()])
        .collect()
}

/// The graphs that the check reads, in the order it reads them.
fn invocations(workspace: &Workspace) -> Result<Vec<Invocation<'static>>, NoCError> {
    let mut invocations = Vec::new();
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
        for target in NATIVE_TARGETS {
            invocations.push(Invocation {
                root,
                target,
                build: Build::Default,
                features: None,
            });
            invocations.push(Invocation {
                root,
                target,
                build: Build::Ring,
                features: Some(ring_features(&defaults)),
            });
        }
    }
    invocations.push(Invocation {
        root: WASM_ROOT,
        target: WASM_TARGET,
        build: Build::Default,
        features: None,
    });
    Ok(invocations)
}

/// Every piece of C in what ships that no list names, or the reason the check could not look.
pub fn violations(workspace: &Workspace) -> Result<Vec<CViolation>, NoCError> {
    let lists = Lists::load(&workspace.root)?;
    let links = links(&workspace.root)?;
    let machine = System::named(std::env::consts::OS)?;
    check(workspace, &lists, &links, machine, |invocation| {
        tree(&workspace.root, invocation)
    })
}

/// The check on a machine of the system `machine`, with the graph of each invocation from `tree`.
fn check(
    workspace: &Workspace,
    lists: &Lists,
    links: &Links,
    machine: System,
    mut tree: impl FnMut(&Invocation<'_>) -> Result<String, NoCError>,
) -> Result<Vec<CViolation>, NoCError> {
    planted_violations_are_found(lists, machine)?;
    let mut findings = Vec::new();
    // The targets whose graphs hold each crate as a crate of the target, the crates of this machine, and the first
    // graph in which each crate of the first list compiles no C.
    let mut of_targets: BTreeMap<String, BTreeSet<&str>> = BTreeMap::new();
    let mut of_this_machine: BTreeSet<String> = BTreeSet::new();
    let mut compiles_no_c: BTreeMap<String, String> = BTreeMap::new();
    for invocation in invocations(workspace)? {
        let graph = Graph::parse(&tree(&invocation)?, &invocation)?;
        findings.extend(of(&graph, &invocation, lists, links, machine));
        for (node, name) in &graph.names {
            if node.for_the_machine {
                of_this_machine.insert(name.clone());
            } else {
                of_targets.entry(name.clone()).or_default().insert(invocation.target);
            }
            if lists.compiles_c.contains_key(name) && !graph.compiles_c(node) {
                compiles_no_c
                    .entry(name.clone())
                    .or_insert_with(|| invocation.to_string());
            }
        }
    }
    let mut violations = once_for_each_crate(findings, machine);
    for (name, row) in &lists.compiles_c {
        if let Some(graph) = compiles_no_c.get(name) {
            violations.push(CViolation::CompilesNoC {
                line: row.line,
                name: name.clone(),
                graph: graph.clone(),
            });
        }
    }
    // A target of a row is stale when no graph for it holds the crate as a crate of the target, and, for a native
    // target of the system of this machine, when no graph holds it as a crate of this machine. A native target of
    // another system is never stale here: only a machine of that system knows what it builds with.
    let stale = |name: &String, target: &str| {
        let of_the_target = of_targets.get(name).is_some_and(|targets| targets.contains(target));
        let of_the_machine = match System::of(target) {
            None => false,
            Some(system) if system == machine => of_this_machine.contains(name),
            Some(_) => true,
        };
        !of_the_target && !of_the_machine
    };
    // A row of the first list names no target: it is stale when no graph holds its crate as a crate of a target,
    // and this machine builds with it nowhere either.
    for (name, row) in &lists.compiles_c {
        if !of_targets.contains_key(name) && !of_this_machine.contains(name) {
            violations.push(CViolation::AllowedInNoGraph {
                line: row.line,
                name: name.clone(),
                machine,
            });
        }
    }
    for (name, row) in &lists.links_nothing {
        let stale_targets: Vec<&String> = row.targets.iter().filter(|target| stale(name, target)).collect();
        if stale_targets.len() == row.targets.len() {
            violations.push(CViolation::InNoGraph {
                line: row.line,
                name: name.clone(),
                machine,
            });
        } else {
            violations.extend(stale_targets.into_iter().map(|target| CViolation::StaleTarget {
                line: row.line,
                name: name.clone(),
                target: target.clone(),
                machine,
            }));
        }
    }
    Ok(violations)
}

/// The findings of every graph, one for each crate and what it breaks, with every graph that holds it.
fn once_for_each_crate(findings: Vec<Finding>, machine: System) -> Vec<CViolation> {
    let mut crates: Vec<OffendingCrate> = Vec::new();
    for finding in findings {
        let at = crates.iter().position(|seen| {
            seen.kind == finding.kind
                && seen.package == finding.package
                && seen.for_the_machine == finding.for_the_machine
        });
        let at = at.unwrap_or_else(|| {
            crates.push(OffendingCrate {
                kind: finding.kind,
                package: finding.package,
                for_the_machine: finding.for_the_machine,
                machine,
                graphs: Vec::new(),
                path: finding.path,
            });
            crates.len() - 1
        });
        let graph = (finding.target, finding.build, finding.root);
        if !crates[at].graphs.contains(&graph) {
            crates[at].graphs.push(graph);
        }
    }
    crates
        .into_iter()
        .map(|offending| CViolation::InWhatShips { offending })
        .collect()
}

/// Runs `cargo` in the workspace with `arguments`, and returns what it printed.
fn cargo(root: &Path, arguments: &[String], context: &str) -> Result<String, NoCError> {
    // `cargo run` names the cargo that started it, which need not be the one on the `PATH`.
    let cargo = std::env::var_os("CARGO").unwrap_or_else(|| "cargo".into());
    let output = Command::new(cargo)
        .current_dir(root)
        .args(arguments)
        .output()
        .map_err(|error| NoCError::CargoDidNotStart {
            reason: error.to_string(),
        })?;
    if !output.status.success() {
        return Err(NoCError::CargoFailed {
            context: context.to_owned(),
            reason: String::from_utf8_lossy(&output.stderr).trim().to_owned(),
        });
    }
    Ok(String::from_utf8_lossy(&output.stdout).into_owned())
}

/// What `cargo tree` prints for an invocation.
fn tree(root: &Path, invocation: &Invocation<'_>) -> Result<String, NoCError> {
    cargo(root, &invocation.arguments(), &invocation.to_string())
}

/// The `links` of every package that the lock file pins, from `cargo metadata`.
fn links(root: &Path) -> Result<Links, NoCError> {
    let arguments = ["metadata", "--locked", "--color", "never", "--format-version", "1"].map(str::to_owned);
    links_of(&cargo(root, &arguments, "the links of the packages")?)
}

/// The `links` of every package in what `cargo metadata --format-version 1` prints.
fn links_of(json: &str) -> Result<Links, NoCError> {
    #[derive(Deserialize)]
    struct Metadata {
        packages: Vec<Package>,
    }
    #[derive(Deserialize)]
    struct Package {
        name: String,
        version: String,
        links: Option<String>,
    }
    let metadata: Metadata = serde_json::from_str(json).map_err(|error| NoCError::MetadataUnreadable {
        reason: error.to_string(),
    })?;
    Ok(metadata
        .packages
        .into_iter()
        .filter_map(|package| {
            let links = package.links?;
            Some((format!("{} v{}", package.name, package.version), links))
        })
        .collect())
}

/// A package in a graph, as cargo builds it: for the target, or for the machine that builds.
///
/// Cargo builds a dependency of a build script or of a procedural macro, and the procedural macro itself, for the
/// machine that builds, and everything below it too; it prints a package that both use twice, once for each, and
/// marks neither. A line is a crate of the machine when the line above it is one, when it stands among the build
/// dependencies of that line, or when it is a procedural macro.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Node {
    /// Its name and version, as cargo prints them: `zstd-sys v2.0.16+zstd.1.5.7`.
    package: String,
    /// Whether cargo builds it for the machine that builds.
    for_the_machine: bool,
}

/// The graph of one crate, as `cargo tree` prints it.
#[derive(Default)]
struct Graph {
    /// The crate that ships.
    root: Option<Node>,
    /// Every package, with its name alone.
    names: BTreeMap<Node, String>,
    /// The names of the packages from the crate that ships down to each package, where cargo printed it first.
    paths: BTreeMap<Node, Vec<String>>,
    /// The dependencies of each package, each with whether it is a build dependency: one for each package and kind,
    /// so that a package in both `[dependencies]` and `[build-dependencies]` keeps both.
    children: BTreeMap<Node, Vec<(Node, bool)>>,
}

impl Graph {
    /// Reads the tree that `cargo tree --charset ascii --format {p} --color never` prints for `invocation`.
    ///
    /// A line is a package below the one at the indent before it, four signs of `|`, `` ` ``, `-` and space to a
    /// level: `|-- cc v1.2.62`. A line `[build-dependencies]` at the indent of a package's name starts its build
    /// dependencies. A package printed before ends in `(*)`, and its dependencies stand where it was printed first.
    /// A procedural macro says `(proc-macro)`.
    ///
    /// The first line is the crate that ships, and every other line is one of those: a tree that starts with
    /// another crate, or holds a line of another shape, such as one with the colours of a terminal, stops the
    /// check, so that it never reads a tree it does not understand as a tree that holds nothing.
    fn parse(text: &str, invocation: &Invocation<'_>) -> Result<Graph, NoCError> {
        let mut graph = Graph::default();
        // The package at each depth on the way down, and whether its dependencies are build dependencies now.
        let mut above: Vec<(Node, bool)> = Vec::new();
        for (index, line) in text.lines().enumerate() {
            let unreadable = || NoCError::UnreadableTree {
                graph: invocation.to_string(),
                line: index + 1,
                text: line.to_owned(),
            };
            if line.trim().is_empty() {
                continue;
            }
            let start = line
                .find(|c: char| !matches!(c, '|' | '`' | '-' | ' '))
                .ok_or_else(unreadable)?;
            if start % 4 != 0 {
                return Err(unreadable());
            }
            let depth = start / 4;
            let written = &line[start..];
            if written == "[build-dependencies]" {
                above.get_mut(depth).ok_or_else(unreadable)?.1 = true;
                continue;
            }
            let mut words = written.split_whitespace();
            let (Some(name), Some(version)) = (words.next(), words.next()) else {
                return Err(unreadable());
            };
            let is_a_name = name.chars().all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_');
            if !is_a_name || !version.starts_with('v') || depth > above.len() {
                return Err(unreadable());
            }
            let proc_macro = words.any(|word| word == "(proc-macro)");
            above.truncate(depth);
            let node = match above.last() {
                Some((parent, build)) => {
                    let node = Node {
                        package: format!("{name} {version}"),
                        for_the_machine: parent.for_the_machine || *build || proc_macro,
                    };
                    let edge = (node.clone(), *build);
                    let children = graph.children.entry(parent.clone()).or_default();
                    if !children.contains(&edge) {
                        children.push(edge);
                    }
                    node
                }
                None if graph.root.is_none() && name == invocation.root => {
                    let node = Node {
                        package: format!("{name} {version}"),
                        for_the_machine: false,
                    };
                    graph.root = Some(node.clone());
                    node
                }
                None => return Err(unreadable()),
            };
            let path = above
                .iter()
                .filter_map(|(at, _)| graph.names.get(at).cloned())
                .chain([name.to_owned()])
                .collect();
            graph.paths.entry(node.clone()).or_insert(path);
            graph.names.insert(node.clone(), name.to_owned());
            above.push((node, false));
        }
        if graph.root.is_none() {
            return Err(NoCError::NoRoot {
                graph: invocation.to_string(),
            });
        }
        Ok(graph)
    }

    /// The names of the build dependencies of a package of its own.
    fn own_build_dependencies(&self, node: &Node) -> Vec<&str> {
        self.children
            .get(node)
            .into_iter()
            .flatten()
            .filter(|(_, build)| *build)
            .filter_map(|(child, _)| self.names.get(child).map(String::as_str))
            .collect()
    }

    /// Whether a compiler of C is anywhere below the build dependencies of a package.
    fn compiles_c(&self, node: &Node) -> bool {
        let mut seen = BTreeSet::new();
        let mut waiting: VecDeque<&Node> = self
            .children
            .get(node)
            .into_iter()
            .flatten()
            .filter(|(_, build)| *build)
            .map(|(child, _)| child)
            .collect();
        while let Some(at) = waiting.pop_front() {
            if !seen.insert(at) {
                continue;
            }
            if self
                .names
                .get(at)
                .is_some_and(|name| COMPILERS.contains(&name.as_str()))
            {
                return true;
            }
            waiting.extend(self.children.get(at).into_iter().flatten().map(|(child, _)| child));
        }
        false
    }
}

/// A system of the machines that build, which the check knows: that of the native targets.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum System {
    Linux,
    Macos,
}

impl System {
    /// The systems that the check runs on.
    const KNOWN: [System; 2] = [System::Linux, System::Macos];

    /// The system that the standard library names `name`, as it names the one it runs on: `linux` or `macos`.
    fn named(name: &str) -> Result<System, NoCError> {
        System::KNOWN
            .into_iter()
            .find(|system| system.to_string() == name)
            .ok_or_else(|| NoCError::UnknownSystem { name: name.to_owned() })
    }

    /// The system of a native target.
    fn of(target: &str) -> Option<System> {
        if !NATIVE_TARGETS.contains(&target) {
            None
        } else if target.ends_with("-apple-darwin") {
            Some(System::Macos)
        } else {
            Some(System::Linux)
        }
    }
}

impl fmt::Display for System {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            System::Linux => f.write_str("linux"),
            System::Macos => f.write_str("macos"),
        }
    }
}

/// A crate in one graph that breaks a rule.
#[derive(Debug)]
struct Finding {
    kind: Kind,
    package: String,
    /// Whether cargo builds it for the machine that builds: see [`Node`].
    for_the_machine: bool,
    root: String,
    target: String,
    build: Build,
    path: Vec<String>,
}

/// What one graph breaks, on a machine of the system `machine`.
///
/// A crate of the target is judged for the target of the graph. A crate of the machine is judged for the native
/// targets of the system of the machine: the first list names it for the build, or the second list names it for one
/// of those targets.
fn of(graph: &Graph, invocation: &Invocation<'_>, lists: &Lists, links: &Links, machine: System) -> Vec<Finding> {
    let mut violations = Vec::new();
    for (node, name) in &graph.names {
        let found = |kind: Kind| Finding {
            kind,
            package: name.clone(),
            for_the_machine: node.for_the_machine,
            root: invocation.root.to_owned(),
            target: invocation.target.to_owned(),
            build: invocation.build,
            path: graph.paths.get(node).cloned().unwrap_or_default(),
        };
        if FORBIDDEN.contains(&name.as_str()) {
            violations.push(found(Kind::Forbidden));
            continue;
        }
        if !invocation.is_wasm() && invocation.build.other_provider().contains(&name.as_str()) {
            violations.push(found(Kind::OtherProvider));
            continue;
        }
        let accepted = lists
            .compiles_c
            .get(name)
            .filter(|row| row.builds.contains(&invocation.build) && (node.for_the_machine || !invocation.is_wasm()));
        let links_nothing = lists.links_nothing.get(name).is_some_and(|row| {
            row.targets.iter().any(|target| {
                if node.for_the_machine {
                    System::of(target) == Some(machine)
                } else {
                    target == invocation.target
                }
            })
        });
        if graph.compiles_c(node) && accepted.is_none() {
            violations.push(found(Kind::CompilesC));
        } else if (name.ends_with(BINDS) || links.contains_key(&node.package)) && accepted.is_none() && !links_nothing {
            violations.push(found(Kind::UnlistedLink));
        }
        for tool in graph
            .own_build_dependencies(node)
            .into_iter()
            .filter(|dependency| TOOLS.contains(dependency))
        {
            if !accepted.is_some_and(|row| row.tools.iter().any(|allowed| allowed == tool)) {
                violations.push(found(Kind::Tool { tool: tool.to_owned() }));
            }
        }
    }
    violations
}

/// The graph with one planted violation of each kind, for the default build of a Linux target. Its crates have
/// made-up names, which no list names, but for those that the check names itself.
const PLANTED: &str = "\
planted v0.0.0
|-- planted-compiles-c-sys v0.1.0
|   [build-dependencies]
|   `-- cc v1.2.0
|-- planted-through-a-helper v0.1.0
|   [build-dependencies]
|   `-- planted-build-helper v1.0.0
|       `-- cc v1.2.0 (*)
|-- planted-prebuilt v1.0.0
|-- planted-unlisted-sys v0.1.0
|-- openssl-sys v0.9.0
|-- planted-probing-sys v0.1.0
|   [build-dependencies]
|   |-- cc v1.2.0 (*)
|   `-- pkg-config v0.3.0
|-- ring v0.17.14
|   [build-dependencies]
|   `-- cc v1.2.0 (*)
`-- planted-generating v0.1.0
    [build-dependencies]
    `-- bindgen v0.70.0
";

/// The graph with C in a build for the browser.
const PLANTED_IN_THE_BROWSER: &str = "\
planted v0.0.0
`-- planted-browser-sys v0.1.0
    [build-dependencies]
    `-- cc v1.2.0
";

/// Runs the check against the planted graphs, and fails unless it finds every kind of violation.
fn planted_violations_are_found(lists: &Lists, machine: System) -> Result<(), NoCError> {
    let native = Invocation {
        root: "planted",
        target: NATIVE_TARGETS[0],
        build: Build::Default,
        features: None,
    };
    let browser = Invocation {
        root: "planted",
        target: WASM_TARGET,
        build: Build::Default,
        features: None,
    };
    let links = Links::from([("planted-prebuilt v1.0.0".to_owned(), "planted_prebuilt".to_owned())]);
    let mut found = of(&Graph::parse(PLANTED, &native)?, &native, lists, &links, machine);
    found.extend(of(
        &Graph::parse(PLANTED_IN_THE_BROWSER, &browser)?,
        &browser,
        lists,
        &links,
        machine,
    ));
    let expected = [
        ("planted-compiles-c-sys", Kind::CompilesC),
        ("planted-through-a-helper", Kind::CompilesC),
        ("planted-prebuilt", Kind::UnlistedLink),
        ("planted-unlisted-sys", Kind::UnlistedLink),
        ("openssl-sys", Kind::Forbidden),
        ("bindgen", Kind::Forbidden),
        (
            "planted-probing-sys",
            Kind::Tool {
                tool: "pkg-config".to_owned(),
            },
        ),
        ("ring", Kind::OtherProvider),
        ("planted-browser-sys", Kind::CompilesC),
    ];
    let missed: Vec<String> = expected
        .into_iter()
        .filter(|(package, kind)| {
            !found
                .iter()
                .any(|violation| violation.package == *package && violation.kind == *kind)
        })
        .map(|(package, kind)| format!("`{package}` {kind}"))
        .collect();
    if missed.is_empty() {
        Ok(())
    } else {
        Err(NoCError::BlindToPlanted {
            missed: missed.join("; "),
        })
    }
}

/// What a piece of C in a graph breaks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Kind {
    /// It compiles C, and the first list does not name it for that build and target.
    CompilesC,
    /// It links a library, and neither list names it for that build and target.
    UnlistedLink,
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
            Kind::CompilesC => f.write_str(
                "compiles C, and the first list of C code in crates.md does not name it for this build: add it \
                 there with its reason, or remove the dependency",
            ),
            Kind::UnlistedLink => f.write_str(
                "links a library, and no list of C code in crates.md names it for this build and target: add it to \
                 the second list with its reason if it compiles nothing, or remove the dependency",
            ),
            Kind::Forbidden => {
                f.write_str("generates bindings or binds OpenSSL, which nothing that ships does: remove the dependency")
            }
            Kind::Tool { tool } => write!(
                f,
                "builds with `{tool}`, which the first list of C code in crates.md does not allow it: allow it there \
                 with its reason, or remove the dependency"
            ),
            Kind::OtherProvider => f.write_str(
                "is the C of the crypto provider that this build did not ask for: turn off the default features of \
                 the crate that brings it in",
            ),
        }
    }
}

/// A crate in the graphs of what ships that breaks a rule, with every graph that holds it.
#[derive(Debug)]
pub struct OffendingCrate {
    kind: Kind,
    package: String,
    /// Whether cargo builds it for the machine that builds: see [`Node`].
    for_the_machine: bool,
    /// The system of the machine that the check runs on.
    machine: System,
    /// The target, the build and the crate that ships of each graph that holds it, in the order the check read them.
    graphs: Vec<(String, Build, String)>,
    /// The path of dependencies to it in the first graph that holds it.
    path: Vec<String>,
}

/// Something in what ships, or in the lists, that breaks the rule of C code.
#[derive(Debug)]
pub enum CViolation {
    /// A crate in the graphs of what ships that no list names as it is.
    InWhatShips { offending: OffendingCrate },
    /// A crate of the first list is in a graph, and compiles no C there.
    CompilesNoC { line: usize, name: String, graph: String },
    /// A row of the first list names a crate that no graph holds, for a target or for this machine.
    AllowedInNoGraph { line: usize, name: String, machine: System },
    /// A row of the second list names a crate that no graph holds, and that no machine of another system may build
    /// with.
    InNoGraph { line: usize, name: String, machine: System },
    /// A row of the second list names a target whose graphs do not hold the crate.
    StaleTarget {
        line: usize,
        name: String,
        target: String,
        machine: System,
    },
}

/// The items joined into one phrase: `a`, `a and b`, `a, b and c`.
fn phrase(items: &[String]) -> String {
    match items {
        [] => String::new(),
        [one] => one.clone(),
        [first @ .., last] => format!("{} and {last}", first.join(", ")),
    }
}

/// The targets of a build whose graphs hold a crate, each with the same crates that ship.
struct Group {
    build: Build,
    roots: Vec<String>,
    targets: Vec<String>,
}

/// The graphs that hold a crate, as one phrase: the targets of a build with the same crates that ship together, as
/// in "x86_64-unknown-linux-musl and aarch64-apple-darwin, the default build of `gmq`", and each such group after
/// the other, so that the phrase names only graphs that the check read.
fn graphs_phrase(graphs: &[(String, Build, String)]) -> String {
    // The crates that ship of each target and build, in the order the check read them.
    let mut roots: Vec<((&str, Build), Vec<String>)> = Vec::new();
    for (target, build, root) in graphs {
        let key = (target.as_str(), *build);
        let at = roots.iter().position(|(seen, _)| *seen == key).unwrap_or_else(|| {
            roots.push((key, Vec::new()));
            roots.len() - 1
        });
        roots[at].1.push(format!("`{root}`"));
    }
    // The targets of each build with the same crates that ship.
    let mut groups: Vec<Group> = Vec::new();
    for ((target, build), roots) in roots {
        match groups
            .iter_mut()
            .find(|group| group.build == build && group.roots == roots)
        {
            Some(group) => group.targets.push(target.to_owned()),
            None => groups.push(Group {
                build,
                roots,
                targets: vec![target.to_owned()],
            }),
        }
    }
    groups
        .iter()
        .map(|group| {
            format!(
                "{}, {} of {}",
                phrase(&group.targets),
                group.build,
                phrase(&group.roots)
            )
        })
        .collect::<Vec<_>>()
        .join("; ")
}

impl fmt::Display for CViolation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CViolation::InWhatShips { offending } => {
                write!(
                    f,
                    "{}, through {}: `{}`",
                    graphs_phrase(&offending.graphs),
                    offending.path.join(" > "),
                    offending.package
                )?;
                if !offending.for_the_machine {
                    return write!(f, " {}", offending.kind);
                }
                write!(
                    f,
                    ", which cargo builds for the machine that builds, a {} one here, through a build dependency or a \
                     procedural macro,",
                    offending.machine
                )?;
                match offending.kind {
                    Kind::UnlistedLink => write!(
                        f,
                        " links a library, and no list of C code in crates.md names it for this build or for a \
                         native target of {}: add it to the second list with its reason if it compiles nothing, or \
                         remove the dependency",
                        offending.machine
                    ),
                    _ => write!(f, " {}", offending.kind),
                }
            }
            CViolation::CompilesNoC { line, name, graph } => write!(
                f,
                "{PATH}:{line}: `{name}` is on the first list of C code, and {graph} holds it with no compiler of C \
                 below its build dependencies: remove its row if it compiles no C any more, or, if it still does, fix \
                 the check, which no longer reads the graph that cargo prints"
            ),
            CViolation::AllowedInNoGraph { line, name, machine } => write!(
                f,
                "{PATH}:{line}: `{name}` is on the first list of C code, and no graph of what ships holds it, as a \
                 crate of a target or as one that this {machine} machine builds with: remove its row, which allows \
                 C that nothing compiles"
            ),
            CViolation::InNoGraph { line, name, machine } => write!(
                f,
                "{PATH}:{line}: `{name}` is on a list of C code, no graph of what ships holds it on this {machine} \
                 machine, and the row names no native target of another system, whose machines may build with it: \
                 remove its row"
            ),
            CViolation::StaleTarget {
                line,
                name,
                target,
                machine,
            } => {
                if System::of(target).is_some() {
                    write!(
                        f,
                        "{PATH}:{line}: the row of `{name}` names `{target}`, and neither a graph for that target \
                         nor this {machine} machine builds with it: take the target out of the row"
                    )
                } else {
                    write!(
                        f,
                        "{PATH}:{line}: the row of `{name}` names `{target}`, and no graph for that target holds it: \
                         take the target out of the row"
                    )
                }
            }
        }
    }
}

/// Why the check could not look.
#[derive(Debug, thiserror::Error)]
pub enum NoCError {
    #[error("`cargo` did not start: {reason}")]
    CargoDidNotStart { reason: String },
    #[error("`cargo` failed for {context}: {reason}")]
    CargoFailed { context: String, reason: String },
    #[error("`cargo metadata` printed links of the packages that the check cannot read: {reason}")]
    MetadataUnreadable { reason: String },
    #[error("the workspace has no crate `{name}`, which ships")]
    NoSuchCrate { name: &'static str },
    #[error("the lists of C code in {PATH} cannot be read: {reason}")]
    ListsUnreadable { reason: String },
    #[error("{PATH}:{line}: a row of a list of C code is no crate, its builds or targets and tools, and a reason")]
    MalformedRow { line: usize },
    #[error("{PATH}:{line}: the row of `{name}` in a list of C code gives no reason: say why what ships needs it")]
    NoReason { line: usize, name: String },
    #[error("{PATH}:{line}: `{name}` has a row in a list of C code already, on line {first}: keep one row")]
    DuplicateRow { line: usize, name: String, first: usize },
    #[error("{PATH} holds no list of C code under the headers `{COMPILES_C_HEADER}` and `{LINKS_NOTHING_HEADER}`")]
    NoLists,
    #[error(
        "`cargo tree` printed, for {graph}, line {line} in a shape that the check cannot read: {text:?}: it reads \
         the tree of `--charset ascii --format {{p}} --color never`"
    )]
    UnreadableTree { graph: String, line: usize, text: String },
    #[error("`cargo tree` printed, for {graph}, a tree that does not start with the crate that ships")]
    NoRoot { graph: String },
    #[error(
        "the check runs on a machine of linux or macos, whose crates it judges for the native targets of that \
         system, and this one is of {name}"
    )]
    UnknownSystem { name: String },
    #[error("the check did not find what was planted in its own graph: {missed}")]
    BlindToPlanted { missed: String },
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;
    use crate::workspace::Member;

    /// The two lists, as `crates.md` writes them.
    const LISTS: &str = "\
| Crate | Builds | Tools | Reason |
|---|---|---|---|
| `aws-lc-sys` | `default` | `cmake`, `pkg-config` | The provider of the default build. |
| `ring` | `ring` | — | The provider of that build. |
| `zstd-sys` | `default`, `ring` | `pkg-config` | Zstandard. |

| Crate | Targets | Reason |
|---|---|---|
| `linux-raw-sys` | `x86_64-unknown-linux-musl`, `aarch64-unknown-linux-musl`, `x86_64-unknown-linux-gnu` | Linux. |
| `aws-lc-rs` | `x86_64-unknown-linux-musl`, `aarch64-unknown-linux-musl`, `x86_64-unknown-linux-gnu`, `aarch64-apple-darwin` | The provider. |
| `js-sys` | `wasm32-unknown-unknown` | The browser. |
";

    /// What the default build of a crate that ships holds on Linux, below the crate: the provider of the build and a
    /// codec.
    const DEFAULT_ON_LINUX: &str = "\
|-- zstd-sys v2.0.16+zstd.1.5.7
|   [build-dependencies]
|   |-- cc v1.2.62
|   |   `-- shlex v1.3.0
|   `-- pkg-config v0.3.33
|-- aws-lc-rs v1.20.0
|   `-- aws-lc-sys v0.48.0
|       [build-dependencies]
|       |-- cc v1.2.62 (*)
|       |-- cmake v0.1.58
|       |   `-- cc v1.2.62 (*)
|       `-- pkg-config v0.3.33
`-- rustix v1.1.2
    `-- linux-raw-sys v0.11.0
";

    /// What the default build of a crate that ships holds on a Mac, below the crate: no system calls of Linux.
    const DEFAULT_ON_A_MAC: &str = "\
`-- aws-lc-rs v1.20.0
    `-- aws-lc-sys v0.48.0
        [build-dependencies]
        `-- cc v1.2.62
";

    /// What the `ring` build of a crate that ships holds, below the crate.
    const RING: &str = "\
|-- zstd-sys v2.0.16+zstd.1.5.7
|   [build-dependencies]
|   `-- cc v1.2.62
`-- ring v0.17.14
    [build-dependencies]
    `-- cc v1.2.62 (*)
";

    /// The build of the UI for the browser.
    const BROWSER: &str = "\
gaslightmq_ui v0.3.0 (/repo/crates/gaslightmq_ui)
`-- js-sys v0.3.99
";

    /// The tree of each invocation as it is: the crate that ships, and what its build holds below it.
    fn as_it_is(invocation: &Invocation<'_>) -> String {
        let below = match (invocation.is_wasm(), invocation.build, invocation.target) {
            (true, _, _) => return BROWSER.to_owned(),
            (false, Build::Ring, _) => RING,
            (false, Build::Default, "aarch64-apple-darwin") => DEFAULT_ON_A_MAC,
            (false, Build::Default, _) => DEFAULT_ON_LINUX,
        };
        format!("{} v0.3.0\n{below}", invocation.root)
    }

    /// The `links` of the packages of the graphs as they are.
    fn links() -> Links {
        Links::from([
            ("aws-lc-rs v1.20.0".to_owned(), "aws_lc_rs_1_20_0_sys".to_owned()),
            ("aws-lc-sys v0.48.0".to_owned(), "aws_lc_0_48_0".to_owned()),
            ("zstd-sys v2.0.16+zstd.1.5.7".to_owned(), "zstd".to_owned()),
            ("ring v0.17.14".to_owned(), "ring_core_0_17_14_".to_owned()),
        ])
    }

    /// The crates that ship, each with its default features as they are.
    fn workspace() -> Workspace {
        let shipping = |name: &str, defaults: &[&str]| Member {
            features: BTreeMap::from([(
                "default".to_owned(),
                defaults.iter().map(|feature| (*feature).to_owned()).collect(),
            )]),
            ..Member::alone(name)
        };
        Workspace {
            root: "/repo".into(),
            members: vec![
                shipping("gmq", &["refusal", "rustls-aws-lc-rs"]),
                shipping("gaslightmq", &["upstream", "simulated", "refusal", "rustls-aws-lc-rs"]),
                shipping("gaslightmq_test", &["rustls-aws-lc-rs"]),
                shipping("gaslightmq_testcontainers", &["rustls-aws-lc-rs"]),
            ],
        }
    }

    const GMQ_ON_LINUX: Invocation<'static> = Invocation {
        root: "gmq",
        target: "x86_64-unknown-linux-musl",
        build: Build::Default,
        features: None,
    };

    const GMQ_ON_A_MAC: Invocation<'static> = Invocation {
        root: "gmq",
        target: "aarch64-apple-darwin",
        build: Build::Default,
        features: None,
    };

    const GMQ_WITH_RING_ON_LINUX: Invocation<'static> = Invocation {
        root: "gmq",
        target: "x86_64-unknown-linux-musl",
        build: Build::Ring,
        features: None,
    };

    const UI_IN_THE_BROWSER: Invocation<'static> = Invocation {
        root: "gaslightmq_ui",
        target: "wasm32-unknown-unknown",
        build: Build::Default,
        features: None,
    };

    #[test]
    fn the_graphs_as_they_are_pass_on_linux_and_on_a_mac() {
        let lists = Lists::parse(LISTS).unwrap();

        for machine in System::KNOWN {
            let violations = check(&workspace(), &lists, &links(), machine, |invocation| {
                Ok(as_it_is(invocation))
            })
            .unwrap();

            assert!(violations.is_empty(), "{machine}: {violations:?}");
        }
    }

    #[test]
    fn a_crate_that_compiles_c_and_is_on_no_list_fails() {
        let graph = "gmq v0.3.0\n`-- libgit2-sys v0.17.0\n    [build-dependencies]\n    `-- cc v1.2.0\n";
        let graph = Graph::parse(graph, &GMQ_ON_LINUX).unwrap();

        let found = of(
            &graph,
            &GMQ_ON_LINUX,
            &Lists::parse(LISTS).unwrap(),
            &links(),
            System::Linux,
        );

        let printed: Vec<String> = once_for_each_crate(found, System::Linux)
            .iter()
            .map(ToString::to_string)
            .collect();
        assert_eq!(
            printed,
            [
                "x86_64-unknown-linux-musl, the default build of `gmq`, through gmq > libgit2-sys: `libgit2-sys` \
                 compiles C, and the first list of C code in crates.md does not name it for this build: add it there \
                 with its reason, or remove the dependency"
            ]
        );
    }

    #[test]
    fn a_crate_that_compiles_c_through_a_helper_of_its_build_fails() {
        let graph = "gmq v0.3.0\n`-- bridge v0.1.0\n    [build-dependencies]\n    `-- cxx-build v1.0.0\n        \
                     `-- cc v1.2.0\n";
        let graph = Graph::parse(graph, &GMQ_ON_LINUX).unwrap();

        let found = of(
            &graph,
            &GMQ_ON_LINUX,
            &Lists::parse(LISTS).unwrap(),
            &links(),
            System::Linux,
        );

        let kinds: Vec<(&str, &Kind, bool)> = found
            .iter()
            .map(|finding| (finding.package.as_str(), &finding.kind, finding.for_the_machine))
            .collect();
        assert_eq!(kinds, [("bridge", &Kind::CompilesC, false)]);
    }

    #[test]
    fn a_compiler_in_both_tables_of_a_crate_is_a_build_dependency() {
        // Cargo prints `[dependencies]` first: the build dependency on the same package must not be lost.
        let graph = "gmq v0.1.0\n|-- bridge v0.1.0\n|   `-- cc v0.1.0\n|   [build-dependencies]\n|   `-- cc v0.1.0\n\
                     `-- zstd-sys v2.0.16+zstd.1.5.7\n    |-- cmake v0.1.0\n    [build-dependencies]\n    \
                     |-- cc v0.1.0\n    `-- cmake v0.1.0\n";
        let graph = Graph::parse(graph, &GMQ_ON_LINUX).unwrap();

        let found = of(
            &graph,
            &GMQ_ON_LINUX,
            &Lists::parse(LISTS).unwrap(),
            &links(),
            System::Linux,
        );

        let kinds: Vec<(&str, &Kind)> = found
            .iter()
            .map(|finding| (finding.package.as_str(), &finding.kind))
            .collect();
        assert_eq!(
            kinds,
            [
                ("bridge", &Kind::CompilesC),
                (
                    "zstd-sys",
                    &Kind::Tool {
                        tool: "cmake".to_owned()
                    }
                ),
            ]
        );
    }

    #[test]
    fn a_package_that_cargo_prints_for_the_machine_and_for_the_target_keeps_the_edges_of_each() {
        // `shared` comes first below a procedural macro, for the machine, with `cc` as a dependency, and then for the
        // target, with `cc` as a build dependency.
        let graph = "gmq v0.1.0\n|-- generator v0.1.0 (proc-macro)\n|   `-- shared v0.1.0\n|       `-- cc v1.2.0\n\
                     `-- shared v0.1.0\n    [build-dependencies]\n    `-- cc v1.2.0\n";
        let graph = Graph::parse(graph, &GMQ_ON_LINUX).unwrap();

        let found = of(
            &graph,
            &GMQ_ON_LINUX,
            &Lists::parse(LISTS).unwrap(),
            &links(),
            System::Linux,
        );

        let kinds: Vec<(&str, &Kind, bool, &[String])> = found
            .iter()
            .map(|finding| {
                (
                    finding.package.as_str(),
                    &finding.kind,
                    finding.for_the_machine,
                    &finding.path[..],
                )
            })
            .collect();
        assert_eq!(
            kinds,
            [(
                "shared",
                &Kind::CompilesC,
                false,
                &["gmq".to_owned(), "shared".to_owned()][..]
            )]
        );
    }

    #[test]
    fn a_crate_with_links_on_no_list_fails() {
        let graph = "gmq v0.3.0\n`-- aws-lc-rs v1.20.0\n`-- prebuilt v1.0.0\n";
        let graph = Graph::parse(graph, &GMQ_ON_LINUX).unwrap();
        let mut links = links();
        links.insert("prebuilt v1.0.0".to_owned(), "prebuilt".to_owned());

        let found = of(
            &graph,
            &GMQ_ON_LINUX,
            &Lists::parse(LISTS).unwrap(),
            &links,
            System::Linux,
        );

        let kinds: Vec<(&str, &Kind)> = found
            .iter()
            .map(|finding| (finding.package.as_str(), &finding.kind))
            .collect();
        assert_eq!(kinds, [("prebuilt", &Kind::UnlistedLink)]);
    }

    #[test]
    fn a_sys_crate_of_the_target_on_a_target_that_its_row_does_not_name_fails() {
        // `linux-raw-sys` is on the second list for Linux alone.
        let graph = "gmq v0.3.0\n`-- rustix v1.1.2\n    `-- linux-raw-sys v0.11.0\n";
        let graph = Graph::parse(graph, &GMQ_ON_A_MAC).unwrap();

        let found = of(
            &graph,
            &GMQ_ON_A_MAC,
            &Lists::parse(LISTS).unwrap(),
            &links(),
            System::Linux,
        );

        let kinds: Vec<(&str, &Kind, bool)> = found
            .iter()
            .map(|finding| (finding.package.as_str(), &finding.kind, finding.for_the_machine))
            .collect();
        assert_eq!(kinds, [("linux-raw-sys", &Kind::UnlistedLink, false)]);
    }

    /// A graph for a Mac, in which a build dependency and a procedural macro bring in crates that a Linux machine
    /// builds with.
    const LINUX_MACHINE_CRATES_IN_A_GRAPH_FOR_A_MAC: &str = "\
gmq v0.3.0
|-- aws-lc-rs v1.20.0
|   `-- aws-lc-sys v0.48.0
|       [build-dependencies]
|       `-- cc v1.2.62
|-- derive v0.1.0 (proc-macro)
|   `-- linux-raw-sys v0.11.0
`-- generated v0.1.0
    [build-dependencies]
    `-- tempfile v3.0.0
        `-- rustix v1.1.2
            `-- linux-raw-sys v0.11.0 (*)
";

    #[test]
    fn a_crate_of_the_machine_is_judged_for_the_targets_of_its_system() {
        let graph = Graph::parse(LINUX_MACHINE_CRATES_IN_A_GRAPH_FOR_A_MAC, &GMQ_ON_A_MAC).unwrap();
        let lists = Lists::parse(LISTS).unwrap();

        let on_linux = of(&graph, &GMQ_ON_A_MAC, &lists, &links(), System::Linux);
        let on_a_mac = of(&graph, &GMQ_ON_A_MAC, &lists, &links(), System::Macos);

        assert!(on_linux.is_empty(), "{on_linux:?}");
        let kinds: Vec<(&str, &Kind, bool)> = on_a_mac
            .iter()
            .map(|finding| (finding.package.as_str(), &finding.kind, finding.for_the_machine))
            .collect();
        assert_eq!(kinds, [("linux-raw-sys", &Kind::UnlistedLink, true)]);
    }

    /// The lists with the two rows of a workspace whose UI builds with a crate that only a Mac machine pulls in.
    fn lists_with_a_crate_of_a_mac_machine() -> String {
        format!(
            "{LISTS}| `declared-sys` | `wasm32-unknown-unknown` | Declared. |\n| `machost-sys` | `aarch64-apple-darwin` | \
             Of a Mac that builds. |\n"
        )
    }

    /// The browser build of that UI, as cargo prints it on a Mac: `shared` for the target, and for the machine,
    /// where it brings in `machost-sys`.
    const UI_WITH_A_CRATE_OF_A_MAC_MACHINE: &str = "\
gaslightmq_ui v0.1.0
|-- declared-sys v0.1.0
`-- shared v0.1.0
[build-dependencies]
`-- generator v0.1.0
    `-- shared v0.1.0
        `-- machost-sys v0.1.0
";

    #[test]
    fn a_crate_of_the_machine_below_a_package_that_the_target_uses_too_is_one_of_the_machine() {
        let graph = Graph::parse(UI_WITH_A_CRATE_OF_A_MAC_MACHINE, &UI_IN_THE_BROWSER).unwrap();
        let lists = Lists::parse(&lists_with_a_crate_of_a_mac_machine()).unwrap();

        let on_a_mac = of(&graph, &UI_IN_THE_BROWSER, &lists, &links(), System::Macos);
        let on_linux = of(&graph, &UI_IN_THE_BROWSER, &lists, &links(), System::Linux);

        assert!(on_a_mac.is_empty(), "{on_a_mac:?}");
        let printed: Vec<String> = once_for_each_crate(on_linux, System::Linux)
            .iter()
            .map(ToString::to_string)
            .collect();
        assert_eq!(
            printed,
            [
                "wasm32-unknown-unknown, the default build of `gaslightmq_ui`, through gaslightmq_ui > generator > \
                 shared > machost-sys: `machost-sys`, which cargo builds for the machine that builds, a linux one \
                 here, through a build dependency or a procedural macro, links a library, and no list of C code in \
                 crates.md names it for this build or for a native target of linux: add it to the second list with \
                 its reason if it compiles nothing, or remove the dependency"
            ]
        );
    }

    #[test]
    fn a_crate_of_the_machine_in_the_browser_build_that_compiles_c_is_judged_by_the_first_list() {
        // A procedural macro brings `zstd-sys` in for the machine; no build script of the browser build builds with it.
        let graph = "gaslightmq_ui v0.3.0\n|-- js-sys v0.3.99\n`-- derive v0.1.0 (proc-macro)\n    \
                     `-- zstd-sys v2.0.16+zstd.1.5.7\n        [build-dependencies]\n        `-- cc v1.2.62\n";
        let graph = Graph::parse(graph, &UI_IN_THE_BROWSER).unwrap();

        let found = of(
            &graph,
            &UI_IN_THE_BROWSER,
            &Lists::parse(LISTS).unwrap(),
            &links(),
            System::Linux,
        );

        assert!(found.is_empty(), "{found:?}");
    }

    #[test]
    fn a_crate_that_ships_whose_build_script_builds_with_c_compiles_c() {
        // The build dependencies of the crate itself, at the indent of its name, bring a crate that compiles C.
        let graph = "gaslightmq_ui v0.3.0\n`-- js-sys v0.3.99\n[build-dependencies]\n`-- zstd-sys v2.0.16+zstd.1.5.7\n    \
                     [build-dependencies]\n    `-- cc v1.2.62\n";
        let graph = Graph::parse(graph, &UI_IN_THE_BROWSER).unwrap();

        let found = of(
            &graph,
            &UI_IN_THE_BROWSER,
            &Lists::parse(LISTS).unwrap(),
            &links(),
            System::Linux,
        );

        let kinds: Vec<(&str, &Kind, bool)> = found
            .iter()
            .map(|finding| (finding.package.as_str(), &finding.kind, finding.for_the_machine))
            .collect();
        assert_eq!(kinds, [("gaslightmq_ui", &Kind::CompilesC, false)]);
    }

    #[test]
    fn a_line_of_a_procedural_macro_with_a_path_printed_before_is_one_package_of_the_machine() {
        let graph = "gmq v0.3.0 (/Users/me/Application Support/gmq)\n|-- displaydoc v0.2.7 (proc-macro) \
                     (/Users/me/Application Support/displaydoc)\n|   `-- syn v2.0.0\n`-- zerofrom v0.1.0\n    \
                     `-- displaydoc v0.2.7 (proc-macro) (/Users/me/Application Support/displaydoc) (*)\n";

        let graph = Graph::parse(graph, &GMQ_ON_LINUX).unwrap();

        let displaydoc: Vec<(&Node, &Vec<String>)> = graph
            .paths
            .iter()
            .filter(|(node, _)| node.package == "displaydoc v0.2.7")
            .collect();
        assert_eq!(
            displaydoc,
            [(
                &Node {
                    package: "displaydoc v0.2.7".to_owned(),
                    for_the_machine: true
                },
                &vec!["gmq".to_owned(), "displaydoc".to_owned()]
            )]
        );
    }

    #[test]
    fn a_generator_of_bindings_or_the_bindings_of_openssl_fail() {
        let graph = "gmq v0.3.0\n|-- openssl-sys v0.9.0\n`-- tool v0.1.0\n    [build-dependencies]\n    \
                     `-- bindgen v0.70.0\n";
        let graph = Graph::parse(graph, &GMQ_ON_LINUX).unwrap();

        let found = of(
            &graph,
            &GMQ_ON_LINUX,
            &Lists::parse(LISTS).unwrap(),
            &links(),
            System::Linux,
        );

        let kinds: Vec<(&str, &Kind, bool)> = found
            .iter()
            .map(|finding| (finding.package.as_str(), &finding.kind, finding.for_the_machine))
            .collect();
        assert_eq!(
            kinds,
            [
                ("bindgen", &Kind::Forbidden, true),
                ("openssl-sys", &Kind::Forbidden, false)
            ]
        );
    }

    #[test]
    fn a_tool_that_the_first_list_does_not_allow_fails() {
        let graph = "gmq v0.3.0\n`-- zstd-sys v2.0.16+zstd.1.5.7\n    [build-dependencies]\n    |-- cc v1.2.0\n    \
                     `-- cmake v0.1.0\n";
        let graph = Graph::parse(graph, &GMQ_ON_LINUX).unwrap();

        let found = of(
            &graph,
            &GMQ_ON_LINUX,
            &Lists::parse(LISTS).unwrap(),
            &links(),
            System::Linux,
        );

        let kinds: Vec<(&str, &Kind)> = found
            .iter()
            .map(|finding| (finding.package.as_str(), &finding.kind))
            .collect();
        assert_eq!(
            kinds,
            [(
                "zstd-sys",
                &Kind::Tool {
                    tool: "cmake".to_owned()
                }
            )]
        );
    }

    #[test]
    fn the_provider_that_the_build_did_not_ask_for_fails() {
        let graph = Graph::parse(&format!("gmq v0.3.0\n{RING}"), &GMQ_ON_LINUX).unwrap();

        let found = of(
            &graph,
            &GMQ_ON_LINUX,
            &Lists::parse(LISTS).unwrap(),
            &links(),
            System::Linux,
        );

        let printed: Vec<String> = once_for_each_crate(found, System::Linux)
            .iter()
            .map(ToString::to_string)
            .collect();
        assert_eq!(
            printed,
            [
                "x86_64-unknown-linux-musl, the default build of `gmq`, through gmq > ring: `ring` is the C of the \
                 crypto provider that this build did not ask for: turn off the default features of the crate that \
                 brings it in"
            ]
        );
    }

    #[test]
    fn the_default_provider_in_the_ring_build_fails() {
        let graph = Graph::parse("gmq v0.3.0\n`-- aws-lc-rs v1.20.0\n", &GMQ_WITH_RING_ON_LINUX).unwrap();

        let found = of(
            &graph,
            &GMQ_WITH_RING_ON_LINUX,
            &Lists::parse(LISTS).unwrap(),
            &links(),
            System::Linux,
        );

        let kinds: Vec<(&str, &Kind)> = found
            .iter()
            .map(|finding| (finding.package.as_str(), &finding.kind))
            .collect();
        assert_eq!(kinds, [("aws-lc-rs", &Kind::OtherProvider)]);
    }

    #[test]
    fn c_of_the_target_in_the_browser_fails() {
        let graph = "gaslightmq_ui v0.3.0\n|-- js-sys v0.3.99\n`-- zstd-sys v2.0.16+zstd.1.5.7\n    \
                     [build-dependencies]\n    `-- cc v1.2.0\n";
        let graph = Graph::parse(graph, &UI_IN_THE_BROWSER).unwrap();

        let found = of(
            &graph,
            &UI_IN_THE_BROWSER,
            &Lists::parse(LISTS).unwrap(),
            &links(),
            System::Linux,
        );

        let kinds: Vec<(&str, &Kind, bool)> = found
            .iter()
            .map(|finding| (finding.package.as_str(), &finding.kind, finding.for_the_machine))
            .collect();
        assert_eq!(kinds, [("zstd-sys", &Kind::CompilesC, false)]);
    }

    #[test]
    fn a_package_printed_before_keeps_the_dependencies_printed_with_it_first() {
        // `bridge` compiles C; where it comes again, through `other`, cargo prints `(*)` and no dependencies.
        let graph = "gmq v0.3.0\n|-- bridge v0.1.0\n|   [build-dependencies]\n|   `-- cc v1.2.0\n`-- other v0.1.0\n    \
                     `-- bridge v0.1.0 (*)\n";
        let graph = Graph::parse(graph, &GMQ_ON_LINUX).unwrap();

        let found = of(
            &graph,
            &GMQ_ON_LINUX,
            &Lists::parse(LISTS).unwrap(),
            &links(),
            System::Linux,
        );

        let kinds: Vec<(&str, &Kind, &[String])> = found
            .iter()
            .map(|finding| (finding.package.as_str(), &finding.kind, &finding.path[..]))
            .collect();
        assert_eq!(
            kinds,
            [("bridge", &Kind::CompilesC, &["gmq".to_owned(), "bridge".to_owned()][..])]
        );
    }

    #[test]
    fn a_crate_in_several_graphs_is_reported_once_with_the_graphs_that_hold_it() {
        let lists = Lists::parse(LISTS).unwrap();
        let gaslightmq_on_linux = Invocation {
            root: "gaslightmq",
            ..GMQ_ON_LINUX
        };
        let gmq_with_ring_on_a_mac = Invocation {
            build: Build::Ring,
            ..GMQ_ON_A_MAC
        };
        let mut found = Vec::new();
        for (graph, invocation) in [
            ("gmq v0.3.0\n`-- mystery-sys v0.1.0\n", &GMQ_ON_LINUX),
            ("gaslightmq v0.3.0\n`-- mystery-sys v0.1.0\n", &gaslightmq_on_linux),
            ("gmq v0.3.0\n`-- mystery-sys v0.1.0\n", &gmq_with_ring_on_a_mac),
        ] {
            let graph = Graph::parse(graph, invocation).unwrap();
            found.extend(of(&graph, invocation, &lists, &links(), System::Linux));
        }

        let printed: Vec<String> = once_for_each_crate(found, System::Linux)
            .iter()
            .map(ToString::to_string)
            .collect();

        assert_eq!(
            printed,
            [
                "x86_64-unknown-linux-musl, the default build of `gmq` and `gaslightmq`; aarch64-apple-darwin, the \
                 `ring` build of `gmq`, through gmq > mystery-sys: `mystery-sys` links a library, and no list of C \
                 code in crates.md names it for this build and target: add it to the second list with its reason if \
                 it compiles nothing, or remove the dependency"
            ]
        );
    }

    #[test]
    fn the_ring_build_puts_ring_in_place_of_the_default_provider() {
        let defaults = ["upstream", "simulated", "refusal", "rustls-aws-lc-rs"].map(str::to_owned);

        assert_eq!(ring_features(&defaults), ["upstream", "simulated", "refusal", "ring"]);
    }

    #[test]
    fn the_graphs_are_the_crates_that_ship_for_each_target_and_build_and_the_ui_for_the_browser() {
        let invocations = invocations(&workspace()).unwrap();

        assert_eq!(invocations.len(), NATIVE_ROOTS.len() * NATIVE_TARGETS.len() * 2 + 1);
        assert_eq!(
            invocations[1].arguments(),
            [
                "tree",
                "--locked",
                "--color",
                "never",
                "--package",
                "gmq",
                "--target",
                "x86_64-unknown-linux-musl",
                "--edges",
                "normal,build",
                "--charset",
                "ascii",
                "--format",
                "{p}",
                "--no-default-features",
                "--features",
                "refusal,ring",
            ]
        );
        assert_eq!(
            invocations.last().map(Invocation::arguments),
            Some(
                [
                    "tree",
                    "--locked",
                    "--color",
                    "never",
                    "--package",
                    "gaslightmq_ui",
                    "--target",
                    "wasm32-unknown-unknown",
                    "--edges",
                    "normal,build",
                    "--charset",
                    "ascii",
                    "--format",
                    "{p}",
                ]
                .map(str::to_owned)
                .to_vec()
            )
        );
    }

    #[test]
    fn a_check_that_misses_a_planted_violation_fails() {
        // Lists that accept a planted crate blind the check to one planted violation.
        let blind = LISTS.replace(
            "| `zstd-sys` |",
            "| `planted-compiles-c-sys` | `default` | — | Planted. |\n| `zstd-sys` |",
        );
        let lists = Lists::parse(&blind).unwrap();

        let error = check(&workspace(), &lists, &links(), System::Linux, |invocation| {
            Ok(as_it_is(invocation))
        })
        .err();

        assert!(matches!(error, Some(NoCError::BlindToPlanted { .. })), "{error:?}");
    }

    #[test]
    fn a_row_of_a_list_without_a_crate_in_backticks_is_malformed() {
        let error = Lists::parse(&LISTS.replace("| `ring` | `ring` |", "| ring | `ring` |")).err();

        assert!(matches!(error, Some(NoCError::MalformedRow { line: 4 })), "{error:?}");
    }

    #[test]
    fn a_text_without_the_lists_has_no_lists() {
        let error = Lists::parse("| Crate | Holds |\n|---|---|\n| `kernel` | Value objects. |\n").err();

        assert!(matches!(error, Some(NoCError::NoLists)), "{error:?}");
    }

    #[test]
    fn a_row_of_the_first_list_with_a_build_that_does_not_exist_is_malformed() {
        let error = Lists::parse(&LISTS.replace("| `ring` | `ring` |", "| `ring` | `rings` |")).err();

        assert!(matches!(error, Some(NoCError::MalformedRow { line: 4 })), "{error:?}");
    }

    #[test]
    fn a_row_without_a_reason_fails() {
        let error = Lists::parse(&LISTS.replace("The provider of that build.", "")).err();

        assert!(
            matches!(&error, Some(NoCError::NoReason { line: 4, name }) if name == "ring"),
            "{error:?}"
        );
    }

    #[test]
    fn a_second_row_for_a_crate_fails() {
        let error = Lists::parse(&format!("{LISTS}| `ring` | `x86_64-unknown-linux-musl` | Again. |\n")).err();

        assert!(
            matches!(&error, Some(NoCError::DuplicateRow { line: 12, name, first: 4 }) if name == "ring"),
            "{error:?}"
        );
    }

    #[test]
    fn a_row_whose_crate_no_graph_holds_fails_on_a_machine_of_its_system() {
        let lists = Lists::parse(&format!(
            "{LISTS}| `snappy-sys` | `x86_64-unknown-linux-musl` | Snappy. |\n"
        ))
        .unwrap();

        let violations = check(&workspace(), &lists, &links(), System::Linux, |invocation| {
            Ok(as_it_is(invocation))
        })
        .unwrap();

        let printed: Vec<String> = violations.iter().map(ToString::to_string).collect();
        assert_eq!(
            printed,
            [format!(
                "{PATH}:12: `snappy-sys` is on a list of C code, no graph of what ships holds it on this linux \
                 machine, and the row names no native target of another system, whose machines may build with it: \
                 remove its row"
            )]
        );
    }

    #[test]
    fn a_row_for_a_crate_of_a_machine_of_another_system_stays() {
        // A Mac machine builds with `machost-sys`; a Linux machine never sees it, and must not ask to remove its row.
        let lists = Lists::parse(&lists_with_a_crate_of_a_mac_machine()).unwrap();
        let on_a_mac = check(&workspace(), &lists, &links(), System::Macos, |invocation| {
            Ok(if invocation.is_wasm() {
                "gaslightmq_ui v0.3.0\n|-- js-sys v0.3.99\n|-- declared-sys v0.1.0\n`-- shared v0.1.0\n\
                 [build-dependencies]\n`-- generator v0.1.0\n    `-- shared v0.1.0\n        `-- machost-sys v0.1.0\n"
                    .to_owned()
            } else {
                as_it_is(invocation)
            })
        })
        .unwrap();
        let on_linux = check(&workspace(), &lists, &links(), System::Linux, |invocation| {
            Ok(if invocation.is_wasm() {
                "gaslightmq_ui v0.3.0\n|-- js-sys v0.3.99\n`-- declared-sys v0.1.0\n".to_owned()
            } else {
                as_it_is(invocation)
            })
        })
        .unwrap();

        assert!(on_a_mac.is_empty(), "{on_a_mac:?}");
        assert!(on_linux.is_empty(), "{on_linux:?}");
    }

    #[test]
    fn a_target_of_a_row_whose_graphs_do_not_hold_the_crate_fails() {
        // `aws-lc-rs` is in no graph for the browser, and `linux-raw-sys` in none for a Mac.
        let lists = Lists::parse(
            &LISTS
                .replace(
                    "`x86_64-unknown-linux-gnu`, `aarch64-apple-darwin` | The provider.",
                    "`x86_64-unknown-linux-gnu`, `aarch64-apple-darwin`, `wasm32-unknown-unknown` | The provider.",
                )
                .replace(
                    "`x86_64-unknown-linux-gnu` | Linux.",
                    "`x86_64-unknown-linux-gnu`, `aarch64-apple-darwin` | Linux.",
                ),
        )
        .unwrap();

        let on_linux = check(&workspace(), &lists, &links(), System::Linux, |invocation| {
            Ok(as_it_is(invocation))
        })
        .unwrap();
        let on_a_mac = check(&workspace(), &lists, &links(), System::Macos, |invocation| {
            Ok(as_it_is(invocation))
        })
        .unwrap();

        assert!(
            matches!(&on_linux[..], [CViolation::StaleTarget { line: 10, name, target, .. }]
                if name == "aws-lc-rs" && target == "wasm32-unknown-unknown"),
            "{on_linux:?}"
        );
        assert!(
            matches!(&on_a_mac[..], [
                CViolation::StaleTarget { line: 10, name: first, target: first_target, .. },
                CViolation::StaleTarget { line: 9, name: second, target: second_target, .. },
            ] if first == "aws-lc-rs" && first_target == "wasm32-unknown-unknown"
                && second == "linux-raw-sys" && second_target == "aarch64-apple-darwin"),
            "{on_a_mac:?}"
        );
    }

    #[test]
    fn a_stale_target_says_what_holds_it_not() {
        let of_the_browser = CViolation::StaleTarget {
            line: 10,
            name: "aws-lc-rs".to_owned(),
            target: "wasm32-unknown-unknown".to_owned(),
            machine: System::Linux,
        };
        let of_a_mac = CViolation::StaleTarget {
            line: 9,
            name: "linux-raw-sys".to_owned(),
            target: "aarch64-apple-darwin".to_owned(),
            machine: System::Macos,
        };

        assert_eq!(
            of_the_browser.to_string(),
            format!(
                "{PATH}:10: the row of `aws-lc-rs` names `wasm32-unknown-unknown`, and no graph for that target \
                 holds it: take the target out of the row"
            )
        );
        assert_eq!(
            of_a_mac.to_string(),
            format!(
                "{PATH}:9: the row of `linux-raw-sys` names `aarch64-apple-darwin`, and neither a graph for that \
                 target nor this macos machine builds with it: take the target out of the row"
            )
        );
    }

    #[test]
    fn a_crate_of_the_first_list_that_compiles_no_c_in_a_graph_fails() {
        // A parser that no longer saw the build dependencies of `zstd-sys` would read the graph like this.
        let lists = Lists::parse(LISTS).unwrap();

        let violations = check(&workspace(), &lists, &links(), System::Linux, |invocation| {
            Ok(if *invocation == GMQ_ON_LINUX {
                "gmq v0.3.0\n|-- zstd-sys v2.0.16+zstd.1.5.7\n`-- aws-lc-rs v1.20.0\n    `-- aws-lc-sys v0.48.0\n        \
                 [build-dependencies]\n        `-- cc v1.2.62\n"
                    .to_owned()
            } else {
                as_it_is(invocation)
            })
        })
        .unwrap();

        let printed: Vec<String> = violations.iter().map(ToString::to_string).collect();
        assert_eq!(
            printed,
            [format!(
                "{PATH}:5: `zstd-sys` is on the first list of C code, and x86_64-unknown-linux-musl, the default \
                 build of `gmq` holds it with no compiler of C below its build dependencies: remove its row if it \
                 compiles no C any more, or, if it still does, fix the check, which no longer reads the graph that \
                 cargo prints"
            )]
        );
    }

    #[test]
    fn a_metadata_that_does_not_read_is_unreadable() {
        let error = links_of("{ \"packages\": 1 }").err();

        assert!(matches!(error, Some(NoCError::MetadataUnreadable { .. })), "{error:?}");
    }

    #[test]
    fn the_links_of_a_package_are_read_by_its_name_and_version() {
        let json = r#"{ "packages": [
            { "name": "zstd-sys", "version": "2.0.16+zstd.1.5.7", "links": "zstd" },
            { "name": "serde", "version": "1.0.0", "links": null }
        ] }"#;

        let links = links_of(json).unwrap();

        assert_eq!(
            links,
            Links::from([("zstd-sys v2.0.16+zstd.1.5.7".to_owned(), "zstd".to_owned())])
        );
    }

    #[test]
    fn a_tree_in_the_colours_of_a_terminal_stops_the_check() {
        // What `cargo tree` prints with `CARGO_TERM_COLOR=always`.
        let coloured = "gmq v0.3.0\n\u{1b}[2m|--\u{1b}[0m zstd-sys v2.0.16+zstd.1.5.7\n";

        let error = Graph::parse(coloured, &GMQ_ON_LINUX).err();

        assert!(
            matches!(&error, Some(NoCError::UnreadableTree { line: 2, text, .. }) if text.starts_with('\u{1b}')),
            "{error:?}"
        );
    }

    #[test]
    fn a_tree_that_does_not_start_with_the_crate_that_ships_stops_the_check() {
        let of_another_crate =
            Graph::parse("gaslightmq v0.3.0\n`-- zstd-sys v2.0.16+zstd.1.5.7\n", &GMQ_ON_LINUX).err();
        let empty = Graph::parse("", &GMQ_ON_LINUX).err();

        assert!(
            matches!(of_another_crate, Some(NoCError::UnreadableTree { line: 1, .. })),
            "{of_another_crate:?}"
        );
        assert!(matches!(empty, Some(NoCError::NoRoot { .. })), "{empty:?}");
    }

    #[test]
    fn a_graph_that_comes_back_without_the_crate_that_ships_stops_the_check() {
        let lists = Lists::parse(LISTS).unwrap();

        let error = check(&workspace(), &lists, &links(), System::Linux, |_| Ok(String::new())).err();

        assert!(matches!(error, Some(NoCError::NoRoot { .. })), "{error:?}");
    }

    #[test]
    fn a_cargo_tree_that_fails_stops_the_check_with_what_cargo_said() {
        let lists = Lists::parse(LISTS).unwrap();
        let said = "error: the lock file needs to be updated but --locked was passed to prevent this";

        let error = check(&workspace(), &lists, &links(), System::Linux, |invocation| {
            Err(NoCError::CargoFailed {
                context: invocation.to_string(),
                reason: said.to_owned(),
            })
        })
        .err();

        assert_eq!(
            error.map(|error| error.to_string()),
            Some(format!(
                "`cargo` failed for x86_64-unknown-linux-musl, the default build of `gmq`: {said}"
            ))
        );
    }

    #[test]
    fn a_crate_of_the_machine_that_compiles_c_and_is_on_no_list_says_it_is_one_of_the_machine() {
        let graph = "gmq v0.3.0\n`-- derive v0.1.0 (proc-macro)\n    `-- mystery-c v0.1.0\n        [build-dependencies]\n        \
                     `-- cc v1.2.62\n";
        let graph = Graph::parse(graph, &GMQ_ON_LINUX).unwrap();

        let found = of(
            &graph,
            &GMQ_ON_LINUX,
            &Lists::parse(LISTS).unwrap(),
            &links(),
            System::Linux,
        );

        let printed: Vec<String> = once_for_each_crate(found, System::Linux)
            .iter()
            .map(ToString::to_string)
            .collect();
        assert_eq!(
            printed,
            [
                "x86_64-unknown-linux-musl, the default build of `gmq`, through gmq > derive > mystery-c: \
                 `mystery-c`, which cargo builds for the machine that builds, a linux one here, through a build \
                 dependency or a procedural macro, compiles C, and the first list of C code in crates.md does not \
                 name it for this build: add it there with its reason, or remove the dependency"
            ]
        );
    }

    #[test]
    fn a_row_of_the_first_list_whose_crate_no_graph_holds_fails_unless_the_machine_builds_with_it() {
        let lists = Lists::parse(&LISTS.replace(
            "| `zstd-sys` |",
            "| `gone-sys` | `default` | — | Gone. |\n| `zstd-sys` |",
        ))
        .unwrap();

        let held_by_nothing = check(&workspace(), &lists, &links(), System::Macos, |invocation| {
            Ok(as_it_is(invocation))
        })
        .unwrap();
        let held_by_the_machine = check(&workspace(), &lists, &links(), System::Linux, |invocation| {
            Ok(if invocation.is_wasm() {
                "gaslightmq_ui v0.3.0\n|-- js-sys v0.3.99\n`-- derive v0.1.0 (proc-macro)\n    `-- gone-sys v0.1.0\n        \
                 [build-dependencies]\n        `-- cc v1.2.62\n"
                    .to_owned()
            } else {
                as_it_is(invocation)
            })
        })
        .unwrap();

        let printed: Vec<String> = held_by_nothing.iter().map(ToString::to_string).collect();
        assert_eq!(
            printed,
            [format!(
                "{PATH}:5: `gone-sys` is on the first list of C code, and no graph of what ships holds it, as a \
                 crate of a target or as one that this macos machine builds with: remove its row, which allows C \
                 that nothing compiles"
            )]
        );
        assert!(held_by_the_machine.is_empty(), "{held_by_the_machine:?}");
    }

    #[test]
    fn the_check_knows_the_systems_of_the_native_targets_alone() {
        let known = System::named("macos");
        let other = System::named("windows");

        assert!(matches!(known, Ok(System::Macos)), "{known:?}");
        assert!(
            matches!(&other, Err(NoCError::UnknownSystem { name }) if name == "windows"),
            "{other:?}"
        );
    }
}
