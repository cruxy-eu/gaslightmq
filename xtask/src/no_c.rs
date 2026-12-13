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
//! - for `wasm32`, a crate that compiles C at all.
//!
//! A crate that the crate that ships reaches only through a build dependency or a procedural macro runs on the
//! machine that builds, and cargo resolves it for that machine, not for the target: so `cargo tree --target T` shows
//! a different one on a Linux than on a Mac. The check judges such a host crate as a crate of the native targets,
//! which are the machines that build: it passes when a list names it for the build and any native target, in every
//! graph, `wasm32` among them. A violation says that the crate is one of the host.
//!
//! A crate reported in several graphs is reported once, with the crates that ship, the targets and the builds of the
//! graphs that hold it, and the path of dependencies in the first one.
//!
//! The lists hold the check to them too. It fails when a crate of the first list is in a graph and compiles no C
//! there, for its row is stale or the check no longer reads the graph that cargo prints; when a row names a crate that
//! no graph holds; and it stops when a row gives no reason or names a crate that has a row already.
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
//! - A host crate that only the machines of another system pull in: the check sees what cargo resolves for the
//!   machine that it runs on, which is a Linux in CI.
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
    check(workspace, &lists, &links, |invocation| {
        tree(&workspace.root, invocation)
    })
}

/// The check, with the graph of each invocation from `tree`.
fn check(
    workspace: &Workspace,
    lists: &Lists,
    links: &Links,
    mut tree: impl FnMut(&Invocation<'_>) -> Result<String, NoCError>,
) -> Result<Vec<CViolation>, NoCError> {
    planted_violations_are_found(lists)?;
    let mut findings = Vec::new();
    // Every crate in a graph, and the first graph in which each crate of the first list compiles no C.
    let mut in_a_graph: BTreeSet<String> = BTreeSet::new();
    let mut compiles_no_c: BTreeMap<String, String> = BTreeMap::new();
    for invocation in invocations(workspace)? {
        let graph = Graph::parse(&tree(&invocation)?, &invocation)?;
        findings.extend(of(&graph, &invocation, lists, links));
        for (key, name) in &graph.names {
            in_a_graph.insert(name.clone());
            if lists.compiles_c.contains_key(name) && !graph.compiles_c(key) {
                compiles_no_c
                    .entry(name.clone())
                    .or_insert_with(|| invocation.to_string());
            }
        }
    }
    let mut violations = gathered(findings);
    for (name, row) in &lists.compiles_c {
        if let Some(graph) = compiles_no_c.get(name) {
            violations.push(CViolation::CompilesNoC {
                line: row.line,
                name: name.clone(),
                graph: graph.clone(),
            });
        }
    }
    let rows = lists
        .compiles_c
        .iter()
        .map(|(name, row)| (name, row.line))
        .chain(lists.links_nothing.iter().map(|(name, row)| (name, row.line)));
    for (name, line) in rows {
        if !in_a_graph.contains(name) {
            violations.push(CViolation::InNoGraph {
                line,
                name: name.clone(),
            });
        }
    }
    Ok(violations)
}

/// The findings of every graph, one for each crate and what it breaks, with every graph that holds it.
fn gathered(findings: Vec<Finding>) -> Vec<CViolation> {
    let mut gathered: Vec<Gathered> = Vec::new();
    for finding in findings {
        let at = gathered
            .iter()
            .position(|seen| seen.kind == finding.kind && seen.package == finding.package && seen.host == finding.host);
        let at = at.unwrap_or_else(|| {
            gathered.push(Gathered {
                kind: finding.kind,
                package: finding.package,
                host: finding.host,
                roots: Vec::new(),
                targets: Vec::new(),
                builds: Vec::new(),
                path: finding.path,
            });
            gathered.len() - 1
        });
        let seen = &mut gathered[at];
        if !seen.roots.contains(&finding.root) {
            seen.roots.push(finding.root);
        }
        if !seen.targets.contains(&finding.target) {
            seen.targets.push(finding.target);
        }
        if !seen.builds.contains(&finding.build) {
            seen.builds.push(finding.build);
        }
    }
    gathered.into_iter().map(CViolation::Found).collect()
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

/// The graph of one crate, as `cargo tree` prints it.
#[derive(Default)]
struct Graph {
    /// The crate that ships, by its name and version.
    root: Option<String>,
    /// Every package, by its name and version, with the name alone.
    names: BTreeMap<String, String>,
    /// The packages that are procedural macros, which cargo builds for the machine that builds.
    proc_macros: BTreeSet<String>,
    /// The package through which each one first came in. The crate that ships has none.
    parents: BTreeMap<String, String>,
    /// The dependencies of each package, each with whether it is a build dependency.
    children: BTreeMap<String, Vec<(String, bool)>>,
}

impl Graph {
    /// Reads the tree that `cargo tree --charset ascii --format {p} --color never` prints for `invocation`.
    ///
    /// A line is a package below the one at the indent before it, four signs of `|`, `` ` ``, `-` and space to a
    /// level: `|-- cc v1.2.62`. A line `[build-dependencies]` at the indent of a package's name starts its build
    /// dependencies. A package printed before ends in `(*)`, and its dependencies stand where it was printed first.
    /// A procedural macro ends in `(proc-macro)`.
    ///
    /// The first line is the crate that ships, and every other line is one of those: a tree that starts with
    /// another crate, or holds a line of another shape, such as one with the colours of a terminal, stops the
    /// check, so that it never reads a tree it does not understand as a tree that holds nothing.
    fn parse(text: &str, invocation: &Invocation<'_>) -> Result<Graph, NoCError> {
        let mut graph = Graph::default();
        // The package at each depth on the way down, and whether its dependencies are build dependencies now.
        let mut above: Vec<(String, bool)> = Vec::new();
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
            let key = format!("{name} {version}");
            if words.any(|word| word == "(proc-macro)") {
                graph.proc_macros.insert(key.clone());
            }
            above.truncate(depth);
            match above.last() {
                Some((parent, build)) => {
                    graph.parents.entry(key.clone()).or_insert_with(|| parent.clone());
                    let children = graph.children.entry(parent.clone()).or_default();
                    if !children.iter().any(|(child, _)| *child == key) {
                        children.push((key.clone(), *build));
                    }
                }
                None if graph.root.is_none() && name == invocation.root => graph.root = Some(key.clone()),
                None => return Err(unreadable()),
            }
            graph.names.insert(key.clone(), name.to_owned());
            above.push((key, false));
        }
        if graph.root.is_none() {
            return Err(NoCError::NoRoot {
                graph: invocation.to_string(),
            });
        }
        Ok(graph)
    }

    /// The packages that the crate that ships reaches only through a build dependency or a procedural macro: they
    /// run on the machine that builds, and cargo resolves them for that machine, not for the target.
    fn host_crates(&self) -> BTreeSet<&str> {
        let mut for_the_target = BTreeSet::new();
        let mut waiting: VecDeque<&str> = self.root.as_deref().into_iter().collect();
        while let Some(at) = waiting.pop_front() {
            if self.proc_macros.contains(at) || !for_the_target.insert(at) {
                continue;
            }
            waiting.extend(
                self.children
                    .get(at)
                    .into_iter()
                    .flatten()
                    .filter(|(_, build)| !*build)
                    .map(|(child, _)| child.as_str()),
            );
        }
        self.names
            .keys()
            .map(String::as_str)
            .filter(|key| !for_the_target.contains(key))
            .collect()
    }

    /// The names of the build dependencies of a package of its own.
    fn own_build_dependencies(&self, key: &str) -> Vec<&str> {
        self.children
            .get(key)
            .into_iter()
            .flatten()
            .filter(|(_, build)| *build)
            .filter_map(|(child, _)| self.names.get(child).map(String::as_str))
            .collect()
    }

    /// Whether a compiler of C is anywhere below the build dependencies of a package.
    fn compiles_c(&self, key: &str) -> bool {
        let mut seen = BTreeSet::new();
        let mut waiting: VecDeque<&str> = self
            .children
            .get(key)
            .into_iter()
            .flatten()
            .filter(|(_, build)| *build)
            .map(|(child, _)| child.as_str())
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
            waiting.extend(
                self.children
                    .get(at)
                    .into_iter()
                    .flatten()
                    .map(|(child, _)| child.as_str()),
            );
        }
        false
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

/// A crate in one graph that breaks a rule.
#[derive(Debug)]
struct Finding {
    kind: Kind,
    package: String,
    /// Whether it runs on the machine that builds: see [`Graph::host_crates`].
    host: bool,
    root: String,
    target: String,
    build: Build,
    path: Vec<String>,
}

/// What one graph breaks.
fn of(graph: &Graph, invocation: &Invocation<'_>, lists: &Lists, links: &Links) -> Vec<Finding> {
    let host_crates = graph.host_crates();
    let mut violations = Vec::new();
    for (key, name) in &graph.names {
        let host = host_crates.contains(key.as_str());
        let found = |kind: Kind| Finding {
            kind,
            package: name.clone(),
            host,
            root: invocation.root.to_owned(),
            target: invocation.target.to_owned(),
            build: invocation.build,
            path: graph.path(key),
        };
        if FORBIDDEN.contains(&name.as_str()) {
            violations.push(found(Kind::Forbidden));
            continue;
        }
        if !invocation.is_wasm() && invocation.build.other_provider().contains(&name.as_str()) {
            violations.push(found(Kind::OtherProvider));
            continue;
        }
        // A host crate is judged as a crate of the native targets, which are the machines that build.
        let accepted = lists
            .compiles_c
            .get(name)
            .filter(|row| row.builds.contains(&invocation.build) && (host || !invocation.is_wasm()));
        let links_nothing = lists.links_nothing.get(name).is_some_and(|row| {
            row.targets.iter().any(|target| {
                if host {
                    NATIVE_TARGETS.contains(&target.as_str())
                } else {
                    target == invocation.target
                }
            })
        });
        if graph.compiles_c(key) && accepted.is_none() {
            violations.push(found(Kind::CompilesC));
        } else if (name.ends_with(BINDS) || links.contains_key(key)) && accepted.is_none() && !links_nothing {
            violations.push(found(Kind::UnlistedLink));
        }
        for tool in graph
            .own_build_dependencies(key)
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
fn planted_violations_are_found(lists: &Lists) -> Result<(), NoCError> {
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
    let mut found = of(&Graph::parse(PLANTED, &native)?, &native, lists, &links);
    found.extend(of(
        &Graph::parse(PLANTED_IN_THE_BROWSER, &browser)?,
        &browser,
        lists,
        &links,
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

/// A crate and what it breaks, with every graph that holds it.
#[derive(Debug)]
pub struct Gathered {
    kind: Kind,
    package: String,
    /// Whether it runs on the machine that builds: see [`Graph::host_crates`].
    host: bool,
    /// The crates that ship, the targets and the builds of the graphs that hold it, in the order the check read them.
    roots: Vec<String>,
    targets: Vec<String>,
    builds: Vec<Build>,
    /// The path of dependencies to it in the first graph that holds it.
    path: Vec<String>,
}

/// Something in what ships, or in the lists, that breaks the rule of C code.
#[derive(Debug)]
pub enum CViolation {
    /// A crate in the graphs of what ships that no list names as it is.
    Found(Gathered),
    /// A crate of the first list is in a graph, and compiles no C there.
    CompilesNoC { line: usize, name: String, graph: String },
    /// A row names a crate that no graph holds.
    InNoGraph { line: usize, name: String },
}

/// The items joined into one phrase: `a`, `a and b`, `a, b and c`.
fn phrase(items: &[String]) -> String {
    match items {
        [] => String::new(),
        [one] => one.clone(),
        [first @ .., last] => format!("{} and {last}", first.join(", ")),
    }
}

impl fmt::Display for CViolation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CViolation::Found(found) => {
                let builds: Vec<String> = found.builds.iter().map(ToString::to_string).collect();
                let roots: Vec<String> = found.roots.iter().map(|root| format!("`{root}`")).collect();
                write!(
                    f,
                    "{}, {} of {}, through {}: `{}`",
                    phrase(&found.targets),
                    phrase(&builds),
                    phrase(&roots),
                    found.path.join(" > "),
                    found.package
                )?;
                if !found.host {
                    return write!(f, " {}", found.kind);
                }
                f.write_str(
                    ", which runs on the machine that builds, through a build dependency or a procedural macro, and \
                     is judged for the native targets,",
                )?;
                match found.kind {
                    Kind::UnlistedLink => f.write_str(
                        " links a library, and no list of C code in crates.md names it for this build and a native \
                         target: add it to the second list with its reason if it compiles nothing, or remove the \
                         dependency",
                    ),
                    _ => write!(f, " {}", found.kind),
                }
            }
            CViolation::CompilesNoC { line, name, graph } => write!(
                f,
                "{PATH}:{line}: `{name}` is on the first list of C code, and {graph} holds it with no compiler of C \
                 below its build dependencies: remove its row if it compiles no C any more, or, if it still does, fix \
                 the check, which no longer reads the graph that cargo prints"
            ),
            CViolation::InNoGraph { line, name } => write!(
                f,
                "{PATH}:{line}: `{name}` is on a list of C code, and no graph of what ships holds it: remove its row"
            ),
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

    /// The default build of a crate that ships, as it is: the provider of the build and a codec.
    const DEFAULT_AS_IT_IS: &str = "\
gmq v0.3.0 (/repo/crates/gmq)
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

    /// The `ring` build of a crate that ships, as it is.
    const RING_AS_IT_IS: &str = "\
gmq v0.3.0 (/repo/crates/gmq)
|-- zstd-sys v2.0.16+zstd.1.5.7
|   [build-dependencies]
|   `-- cc v1.2.62
`-- ring v0.17.14
    [build-dependencies]
    `-- cc v1.2.62 (*)
";

    /// The build of the UI for the browser, as it is.
    const BROWSER_AS_IT_IS: &str = "\
gaslightmq_ui v0.3.0 (/repo/crates/gaslightmq_ui)
`-- js-sys v0.3.99
";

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

    /// The lines that the check prints when every graph is the one that `graph` gives for its invocation.
    fn printed<S: ToString>(graph: impl Fn(&Invocation<'_>) -> S) -> Vec<String> {
        printed_with(LISTS, graph)
    }

    /// The lines that the check prints with the lists `lists`, when every graph is the one that `graph` gives.
    fn printed_with<S: ToString>(lists: &str, graph: impl Fn(&Invocation<'_>) -> S) -> Vec<String> {
        let lists = Lists::parse(lists).unwrap();
        check(&workspace(), &lists, &links(), |invocation| {
            // The graphs of the tests are written for `gmq`, and each crate that ships heads its own.
            let graph = graph(invocation).to_string();
            Ok(match graph.strip_prefix("gmq ") {
                Some(rest) => format!("{} {rest}", invocation.root),
                None => graph,
            })
        })
        .unwrap()
        .iter()
        .map(ToString::to_string)
        .collect()
    }

    /// The graphs as they are, and `changed` in place of the default build of `gmq` on the first target.
    fn as_it_is_but(changed: &'static str) -> impl Fn(&Invocation<'_>) -> &'static str {
        move |invocation| match (invocation.is_wasm(), invocation.build) {
            (true, _) => BROWSER_AS_IT_IS,
            (false, Build::Ring) => RING_AS_IT_IS,
            (false, Build::Default) if invocation.root == "gmq" && invocation.target == NATIVE_TARGETS[0] => changed,
            (false, Build::Default) if invocation.target == "aarch64-apple-darwin" => {
                // A Mac has no system calls of Linux.
                "gmq v0.3.0 (/repo/crates/gmq)\n`-- aws-lc-rs v1.20.0\n    `-- aws-lc-sys v0.48.0\n        [build-dependencies]\n        `-- cc v1.2.62\n"
            }
            (false, Build::Default) => DEFAULT_AS_IT_IS,
        }
    }

    /// What the check prints for the default build of `gmq` on the first target, in place of the graph as it is.
    fn printed_for(changed: &'static str) -> Vec<String> {
        printed(as_it_is_but(changed))
    }

    #[test]
    fn the_default_the_ring_and_the_browser_build_as_they_are_pass() {
        assert_eq!(printed_for(DEFAULT_AS_IT_IS), [""; 0]);
    }

    #[test]
    fn a_crate_that_compiles_c_and_is_on_no_list_fails() {
        let graph = "gmq v0.3.0\n`-- libgit2-sys v0.17.0\n    [build-dependencies]\n    `-- cc v1.2.0\n";

        assert_eq!(
            printed_for(graph),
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

        let printed = printed_for(graph);

        assert_eq!(printed.len(), 1, "{printed:?}");
        assert!(printed[0].contains("`bridge` compiles C"), "{printed:?}");
    }

    #[test]
    fn a_crate_with_links_on_no_list_fails() {
        let graph = "gmq v0.3.0\n`-- aws-lc-rs v1.20.0\n`-- prebuilt v1.0.0\n";
        let lists = Lists::parse(LISTS).unwrap();
        let mut links = links();
        links.insert("prebuilt v1.0.0".to_owned(), "prebuilt".to_owned());
        let invocation = Invocation {
            root: "gmq",
            target: NATIVE_TARGETS[0],
            build: Build::Default,
            features: None,
        };

        let found = of(&Graph::parse(graph, &invocation).unwrap(), &invocation, &lists, &links);

        let kinds: Vec<(&str, &Kind)> = found
            .iter()
            .map(|violation| (violation.package.as_str(), &violation.kind))
            .collect();
        assert_eq!(kinds, [("prebuilt", &Kind::UnlistedLink)]);
    }

    #[test]
    fn a_sys_crate_on_a_target_that_its_list_does_not_name_fails() {
        // `linux-raw-sys` is on the second list for Linux alone.
        let lists = Lists::parse(LISTS).unwrap();
        let on_a_mac = Invocation {
            root: "gmq",
            target: "aarch64-apple-darwin",
            build: Build::Default,
            features: None,
        };

        let found = of(
            &Graph::parse(DEFAULT_AS_IT_IS, &on_a_mac).unwrap(),
            &on_a_mac,
            &lists,
            &links(),
        );

        let kinds: Vec<(&str, &Kind)> = found
            .iter()
            .map(|violation| (violation.package.as_str(), &violation.kind))
            .collect();
        assert_eq!(kinds, [("linux-raw-sys", &Kind::UnlistedLink)]);
    }

    #[test]
    fn a_generator_of_bindings_or_the_bindings_of_openssl_fail() {
        let graph = "gmq v0.3.0\n|-- openssl-sys v0.9.0\n`-- tool v0.1.0\n    [build-dependencies]\n    \
                     `-- bindgen v0.70.0\n";

        let printed = printed_for(graph);

        assert_eq!(printed.len(), 2, "{printed:?}");
        assert!(
            printed
                .iter()
                .all(|line| line.contains("generates bindings or binds OpenSSL")),
            "{printed:?}"
        );
    }

    #[test]
    fn a_tool_that_the_first_list_does_not_allow_fails() {
        let graph = "gmq v0.3.0\n`-- zstd-sys v2.0.16+zstd.1.5.7\n    [build-dependencies]\n    |-- cc v1.2.0\n    \
                     `-- cmake v0.1.0\n";

        let printed = printed_for(graph);

        assert_eq!(printed.len(), 1, "{printed:?}");
        assert!(printed[0].contains("`zstd-sys` builds with `cmake`"), "{printed:?}");
    }

    #[test]
    fn the_provider_that_the_build_did_not_ask_for_fails() {
        let printed = printed_for(RING_AS_IT_IS);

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
    fn c_in_the_browser_fails() {
        let printed = printed(|invocation| {
            if invocation.is_wasm() {
                "gaslightmq_ui v0.3.0\n|-- js-sys v0.3.99\n`-- zstd-sys v2.0.16+zstd.1.5.7\n    [build-dependencies]\n    \
                 `-- cc v1.2.0\n"
            } else {
                as_it_is_but(DEFAULT_AS_IT_IS)(invocation)
            }
        });

        assert_eq!(printed.len(), 1, "{printed:?}");
        assert!(printed[0].starts_with("wasm32-unknown-unknown"), "{printed:?}");
        assert!(printed[0].contains("`zstd-sys` compiles C"), "{printed:?}");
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
        let blind = format!(
            "{}| `planted-compiles-c-sys` | `default` | — | Planted. |\n",
            LISTS.split("\n\n").next().unwrap().to_owned() + "\n"
        ) + "\n"
            + LISTS.split("\n\n").nth(1).unwrap();
        let lists = Lists::parse(&blind).unwrap();

        let error = check(&workspace(), &lists, &links(), |_| Ok(DEFAULT_AS_IT_IS.to_owned())).err();

        assert!(matches!(error, Some(NoCError::BlindToPlanted { .. })), "{error:?}");
    }

    #[test]
    fn a_row_of_a_list_without_a_crate_in_backticks_is_malformed() {
        let error = Lists::parse(&LISTS.replace("| `ring` | `ring` |", "| ring | `ring` |")).err();

        assert!(matches!(error, Some(NoCError::MalformedRow { line: 4 })), "{error:?}");
    }

    /// The kinds that one graph breaks, each with its crate.
    fn kinds_of(graph: &str, invocation: &Invocation<'_>) -> Vec<(String, Kind, bool)> {
        let lists = Lists::parse(LISTS).unwrap();
        of(&Graph::parse(graph, invocation).unwrap(), invocation, &lists, &links())
            .into_iter()
            .map(|finding| (finding.package, finding.kind, finding.host))
            .collect()
    }

    /// The default build of `gmq` for `target`.
    fn default_build_for(target: &'static str) -> Invocation<'static> {
        Invocation {
            root: "gmq",
            target,
            build: Build::Default,
            features: None,
        }
    }

    #[test]
    fn the_default_provider_in_the_ring_build_fails() {
        let ring_build = Invocation {
            build: Build::Ring,
            ..default_build_for(NATIVE_TARGETS[0])
        };

        let kinds = kinds_of("gmq v0.3.0\n`-- aws-lc-rs v1.20.0\n", &ring_build);

        assert_eq!(kinds, [("aws-lc-rs".to_owned(), Kind::OtherProvider, false)]);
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
    fn a_row_for_a_crate_that_no_graph_holds_fails() {
        let lists = LISTS.replace(
            "| `zstd-sys` |",
            "| `snappy-sys` | `default` | — | Snappy. |\n| `zstd-sys` |",
        );

        let printed = printed_with(&lists, as_it_is_but(DEFAULT_AS_IT_IS));

        assert_eq!(
            printed,
            [format!(
                "{PATH}:5: `snappy-sys` is on a list of C code, and no graph of what ships holds it: remove its row"
            )]
        );
    }

    #[test]
    fn a_crate_of_the_first_list_that_compiles_no_c_in_a_graph_fails() {
        // The parser that no longer sees the build dependencies of `zstd-sys` would read the graph like this.
        let graph = "gmq v0.3.0\n|-- zstd-sys v2.0.16+zstd.1.5.7\n`-- aws-lc-rs v1.20.0\n    `-- aws-lc-sys v0.48.0\n        \
                     [build-dependencies]\n        `-- cc v1.2.62\n";

        let printed = printed_for(graph);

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
    fn a_package_printed_before_keeps_the_dependencies_printed_with_it_first() {
        // `bridge` compiles C; where it comes again, through `other`, cargo prints `(*)` and no dependencies.
        let graph = "gmq v0.3.0\n|-- bridge v0.1.0\n|   [build-dependencies]\n|   `-- cc v1.2.0\n`-- other v0.1.0\n    \
                     `-- bridge v0.1.0 (*)\n";

        let parsed = Graph::parse(graph, &default_build_for(NATIVE_TARGETS[0])).unwrap();

        assert!(parsed.compiles_c("bridge v0.1.0"));
        assert_eq!(parsed.path("bridge v0.1.0"), ["gmq", "bridge"]);
        assert_eq!(
            kinds_of(graph, &default_build_for(NATIVE_TARGETS[0])),
            [("bridge".to_owned(), Kind::CompilesC, false)]
        );
    }

    /// A graph for a Mac, in which a build dependency and a procedural macro bring in what cargo resolved for a Linux
    /// that builds.
    const HOST_CRATES_OF_A_LINUX: &str = "\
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
    fn a_crate_of_the_machine_that_builds_is_judged_for_the_native_targets() {
        let kinds = kinds_of(HOST_CRATES_OF_A_LINUX, &default_build_for("aarch64-apple-darwin"));

        assert_eq!(kinds, []);
    }

    #[test]
    fn a_crate_of_the_target_is_judged_for_the_target() {
        let graph = "gmq v0.3.0\n`-- rustix v1.1.2\n    `-- linux-raw-sys v0.11.0\n";

        let kinds = kinds_of(graph, &default_build_for("aarch64-apple-darwin"));

        assert_eq!(kinds, [("linux-raw-sys".to_owned(), Kind::UnlistedLink, false)]);
    }

    #[test]
    fn a_crate_of_the_machine_that_builds_that_no_list_names_fails_and_says_so() {
        let graph = "gmq v0.3.0\n`-- generated v0.1.0\n    [build-dependencies]\n    `-- mystery-sys v0.1.0\n";

        let printed = printed_for(graph);

        assert_eq!(
            printed,
            [
                "x86_64-unknown-linux-musl, the default build of `gmq`, through gmq > generated > mystery-sys: \
              `mystery-sys`, which runs on the machine that builds, through a build dependency or a procedural \
              macro, and is judged for the native targets, links a library, and no list of C code in crates.md \
              names it for this build and a native target: add it to the second list with its reason if it \
              compiles nothing, or remove the dependency"
            ]
        );
    }

    #[test]
    fn a_crate_in_many_graphs_is_reported_once_with_each_of_them() {
        let printed = printed(|invocation| {
            let graph = as_it_is_but(DEFAULT_AS_IT_IS)(invocation);
            if invocation.is_wasm() || invocation.root != "gmq" {
                graph.to_owned()
            } else {
                format!("{graph}`-- mystery-sys v0.1.0\n")
            }
        });

        assert_eq!(
            printed,
            [
                "x86_64-unknown-linux-musl, aarch64-unknown-linux-musl, x86_64-unknown-linux-gnu and \
              aarch64-apple-darwin, the default build and the `ring` build of `gmq`, through gmq > mystery-sys: \
              `mystery-sys` links a library, and no list of C code in crates.md names it for this build and \
              target: add it to the second list with its reason if it compiles nothing, or remove the dependency"
            ]
        );
    }

    #[test]
    fn a_tree_in_the_colours_of_a_terminal_stops_the_check() {
        // What `cargo tree` prints with `CARGO_TERM_COLOR=always`.
        let coloured = "gmq v0.3.0\n\u{1b}[2m|--\u{1b}[0m zstd-sys v2.0.16+zstd.1.5.7\n";

        let error = Graph::parse(coloured, &default_build_for(NATIVE_TARGETS[0])).err();

        assert!(
            matches!(&error, Some(NoCError::UnreadableTree { line: 2, text, .. }) if text.starts_with('\u{1b}')),
            "{error:?}"
        );
    }

    #[test]
    fn a_tree_that_does_not_start_with_the_crate_that_ships_stops_the_check() {
        let invocation = default_build_for(NATIVE_TARGETS[0]);

        let of_another_crate = Graph::parse("gaslightmq v0.3.0\n`-- zstd-sys v2.0.16+zstd.1.5.7\n", &invocation).err();
        let empty = Graph::parse("", &invocation).err();

        assert!(
            matches!(of_another_crate, Some(NoCError::UnreadableTree { line: 1, .. })),
            "{of_another_crate:?}"
        );
        assert!(matches!(empty, Some(NoCError::NoRoot { .. })), "{empty:?}");
    }

    #[test]
    fn a_graph_that_comes_back_without_the_crate_that_ships_stops_the_check() {
        let lists = Lists::parse(LISTS).unwrap();

        let error = check(&workspace(), &lists, &links(), |_| Ok(String::new())).err();

        assert!(matches!(error, Some(NoCError::NoRoot { .. })), "{error:?}");
    }

    #[test]
    fn a_cargo_tree_that_fails_stops_the_check_with_what_cargo_said() {
        let lists = Lists::parse(LISTS).unwrap();
        let said = "error: the lock file needs to be updated but --locked was passed to prevent this";

        let error = check(&workspace(), &lists, &links(), |invocation| {
            Err(NoCError::CargoFailed {
                context: invocation.to_string(),
                reason: said.to_owned(),
            })
        })
        .err();

        assert!(
            matches!(&error, Some(NoCError::CargoFailed { reason, .. }) if reason == said),
            "{error:?}"
        );
        assert_eq!(
            error.map(|error| error.to_string()),
            Some(format!(
                "`cargo` failed for x86_64-unknown-linux-musl, the default build of `gmq`: {said}"
            ))
        );
    }
}
