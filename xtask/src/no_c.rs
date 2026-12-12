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
//! Before it reads the graphs of what ships, it reads a graph with one planted violation of each kind, and fails
//! unless it finds every one.
//!
//! What the check does not catch:
//!
//! - C that a build script compiles by calling a compiler itself, without `cc` or `cmake` below it, in a crate
//!   without `-sys` in its name and without `links`.
//! - Whether a build script that may run `cmake` or a probe runs it: a crate on the first list may have them.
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
enum Build {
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

/// The two lists of `crates.md`.
#[derive(Debug, Default, PartialEq)]
struct Lists {
    /// The crates that compile C, with the builds and the tools that each may have.
    compiles_c: BTreeMap<String, (Vec<Build>, Vec<String>)>,
    /// The crates that link or declare and compile nothing, with the targets of each.
    links_nothing: BTreeMap<String, Vec<String>>,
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
        for row in table::rows(text, COMPILES_C_HEADER) {
            let malformed = || NoCError::MalformedRow { line: row.line };
            let [name, builds, tools, _reason] = row.cells[..] else {
                return Err(malformed());
            };
            let Ok([name]) = <[String; 1]>::try_from(names(name).ok_or_else(malformed)?) else {
                return Err(malformed());
            };
            let builds = names(builds)
                .ok_or_else(malformed)?
                .iter()
                .map(|build| Build::named(build))
                .collect::<Option<Vec<Build>>>()
                .ok_or_else(malformed)?;
            let tools = names(tools).ok_or_else(malformed)?;
            lists.compiles_c.insert(name.clone(), (builds, tools));
        }
        for row in table::rows(text, LINKS_NOTHING_HEADER) {
            let malformed = || NoCError::MalformedRow { line: row.line };
            let [name, targets, _reason] = row.cells[..] else {
                return Err(malformed());
            };
            let Ok([name]) = <[String; 1]>::try_from(names(name).ok_or_else(malformed)?) else {
                return Err(malformed());
            };
            lists
                .links_nothing
                .insert(name.clone(), names(targets).ok_or_else(malformed)?);
        }
        if lists.compiles_c.is_empty() || lists.links_nothing.is_empty() {
            return Err(NoCError::NoLists);
        }
        Ok(lists)
    }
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

impl Invocation<'_> {
    fn is_wasm(&self) -> bool {
        self.target == WASM_TARGET
    }

    /// The arguments of `cargo` that print the graph.
    fn arguments(&self) -> Vec<String> {
        let mut arguments: Vec<String> = [
            "tree",
            "--locked",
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
    let mut violations = Vec::new();
    for invocation in invocations(workspace)? {
        let graph = Graph::parse(&tree(&invocation)?);
        violations.extend(of(&graph, &invocation, lists, links));
    }
    Ok(violations)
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
    let context = format!("{}, {} of `{}`", invocation.target, invocation.build, invocation.root);
    cargo(root, &invocation.arguments(), &context)
}

/// The `links` of every package that the lock file pins, from `cargo metadata`.
fn links(root: &Path) -> Result<Links, NoCError> {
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
    let arguments = ["metadata", "--locked", "--format-version", "1"].map(str::to_owned);
    let json = cargo(root, &arguments, "the links of the packages")?;
    let metadata: Metadata = serde_json::from_str(&json).map_err(|error| NoCError::CargoFailed {
        context: "the links of the packages".to_owned(),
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
    /// Every package, by its name and version, with the name alone.
    names: BTreeMap<String, String>,
    /// The package through which each one first came in. The crate that ships has none.
    parents: BTreeMap<String, String>,
    /// The dependencies of each package, each with whether it is a build dependency.
    children: BTreeMap<String, Vec<(String, bool)>>,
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
                let children = graph.children.entry(parent.clone()).or_default();
                if !children.iter().any(|(child, _)| *child == key) {
                    children.push((key.clone(), *build));
                }
            }
            graph.names.insert(key.clone(), name.to_owned());
            above.push((key, false));
        }
        graph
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

/// The violations of one graph.
fn of(graph: &Graph, invocation: &Invocation<'_>, lists: &Lists, links: &Links) -> Vec<CViolation> {
    let mut violations = Vec::new();
    for (key, name) in &graph.names {
        let found = |kind: Kind| CViolation {
            kind,
            package: name.clone(),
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
        let accepted = lists
            .compiles_c
            .get(name)
            .filter(|(builds, _)| builds.contains(&invocation.build) && !invocation.is_wasm());
        let links_nothing = lists
            .links_nothing
            .get(name)
            .is_some_and(|targets| targets.iter().any(|target| target == invocation.target));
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
            if !accepted.is_some_and(|(_, tools)| tools.iter().any(|allowed| allowed == tool)) {
                violations.push(found(Kind::Tool { tool: tool.to_owned() }));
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
|-- through-a-helper v0.1.0
|   [build-dependencies]
|   `-- cxx-build v1.0.0
|       `-- cc v1.2.0 (*)
|-- prebuilt v1.0.0
|-- mystery-sys v0.1.0
|-- openssl-sys v0.9.0
|-- lz4-sys v1.11.1+lz4-1.10.0
|   [build-dependencies]
|   |-- cc v1.2.0 (*)
|   `-- pkg-config v0.3.0
|-- ring v0.17.14
|   [build-dependencies]
|   `-- cc v1.2.0 (*)
`-- tool v0.1.0
    [build-dependencies]
    `-- bindgen v0.70.0
";

/// The graph with C in a build for the browser.
const PLANTED_IN_THE_BROWSER: &str = "\
planted v0.0.0
`-- zstd-sys v2.0.16+zstd.1.5.7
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
    let links = Links::from([("prebuilt v1.0.0".to_owned(), "prebuilt".to_owned())]);
    let mut found = of(&Graph::parse(PLANTED), &native, lists, &links);
    found.extend(of(&Graph::parse(PLANTED_IN_THE_BROWSER), &browser, lists, &links));
    let expected = [
        ("libgit2-sys", Kind::CompilesC),
        ("through-a-helper", Kind::CompilesC),
        ("prebuilt", Kind::UnlistedLink),
        ("mystery-sys", Kind::UnlistedLink),
        ("openssl-sys", Kind::Forbidden),
        ("bindgen", Kind::Forbidden),
        (
            "lz4-sys",
            Kind::Tool {
                tool: "pkg-config".to_owned(),
            },
        ),
        ("ring", Kind::OtherProvider),
        ("zstd-sys", Kind::CompilesC),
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
enum Kind {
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

/// A piece of C in what ships that no list names: the crate, the graph that holds it, the way to it, and the fix.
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
            "{}, {} of `{}`, through {}: `{}` {}",
            self.target,
            self.build,
            self.root,
            self.path.join(" > "),
            self.package,
            self.kind
        )
    }
}

/// Why the check could not look.
#[derive(Debug, thiserror::Error)]
pub enum NoCError {
    #[error("`cargo` did not start: {reason}")]
    CargoDidNotStart { reason: String },
    #[error("`cargo` failed for {context}: {reason}")]
    CargoFailed { context: String, reason: String },
    #[error("the workspace has no crate `{name}`, which ships")]
    NoSuchCrate { name: &'static str },
    #[error("the lists of C code in {PATH} cannot be read: {reason}")]
    ListsUnreadable { reason: String },
    #[error("{PATH}:{line}: a row of a list of C code is no crate, its builds or targets and tools, and a reason")]
    MalformedRow { line: usize },
    #[error("{PATH} holds no list of C code under the headers `{COMPILES_C_HEADER}` and `{LINKS_NOTHING_HEADER}`")]
    NoLists,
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
    fn printed(graph: impl Fn(&Invocation<'_>) -> &'static str) -> Vec<String> {
        let lists = Lists::parse(LISTS).unwrap();
        check(&workspace(), &lists, &links(), |invocation| {
            Ok(graph(invocation).to_owned())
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

        let found = of(&Graph::parse(graph), &invocation, &lists, &links);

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

        let found = of(&Graph::parse(DEFAULT_AS_IT_IS), &on_a_mac, &lists, &links());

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
                "gaslightmq_ui v0.3.0\n`-- zstd-sys v2.0.16+zstd.1.5.7\n    [build-dependencies]\n    `-- cc v1.2.0\n"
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
        // Lists that accept `libgit2-sys` blind the check to one planted violation.
        let blind = format!(
            "{}| `libgit2-sys` | `default` | — | Planted. |\n",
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
}
