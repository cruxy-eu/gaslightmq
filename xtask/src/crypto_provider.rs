//! The check that one crate names the crypto provider, and that every other crate passes the choice on.
//!
//! `crates.md` says, under "The crypto provider of a build", that `gaslightmq_tls` is the one crate that names a
//! library of cryptography, that a build picks one with a feature, `rustls-aws-lc-rs` or `ring`, and that every crate
//! with those features passes them on. A build then names its provider once.
//!
//! The check reads every Rust file of every crate of the workspace but `gaslightmq_tls`, tests, examples and
//! benchmarks among them, and every manifest of the workspace as `cargo metadata` resolves it: a dependency that says
//! `workspace = true` carries the default features and the features of the root manifest. A feature names a
//! dependency by its key in the manifest, which a dependency that says `package = "..."` renames: the check reads it
//! as the package. It fails when:
//!
//! - **Code names a provider.** A path names the module of one in any place, as in `rustls::crypto::ring`,
//!   `aws_lc_rs::digest` or `ring::rand`; a `use` names one, also in a group or under another name, as in
//!   `use rustls::crypto::{ring, CryptoProvider}` or `use rustls::crypto::{aws_lc_rs as p}`; `extern crate` names
//!   one; or a `cfg` names a feature of the providers, as in `feature = "ring"`.
//! - **A manifest names a provider.** A crate other than `gaslightmq_tls` depends on the package of a provider, or
//!   turns on a feature of a provider in a package from outside the workspace, in a dependency or in its
//!   `[features]`. `gaslightmq_tls` turns a provider on in its `[features]` alone, and none in a dependency: so the
//!   root manifest does not reach around the check through what `gaslightmq_tls` inherits.
//! - **A crate pins a provider.** A crate turns on the feature of a provider of a crate of the workspace for every
//!   build: in a dependency, or in one of its features that is no feature of a provider, its own or one below it.
//!   Only `default` turns on its own `rustls-aws-lc-rs`. A dev-dependency may pin one, because it does not ship.
//!   So may [`PINNED`], each the one feature in the table of the target that it names, with its reason.
//! - **`gaslightmq_tls` turns a provider on out of its feature.** Each of its two features turns on its own provider
//!   in the library of TLS, and nothing else of it turns one on. It may depend on the package of a provider only as an
//!   optional dependency, which the feature of that provider alone brings in.
//! - **A crate takes a library whose defaults turn a provider on**, as [`PROVIDER_BY_DEFAULT`] lists them, with its
//!   default features on. A dev-dependency may.
//! - **A crate does not pass the features on.** A crate that has one of the two features lacks the other one, has no
//!   `rustls-aws-lc-rs` among its default features, or has a feature that turns on no feature of that name of a crate
//!   of the workspace below it. `gaslightmq_tls` passes them to the library of TLS.
//! - **A crate leaves the default features on.** A crate depends on a crate with the features, of any kind and for
//!   any target, and leaves its default features on. Its default provider would then reach a build that asked for the
//!   other one.
//!
//! A feature names a provider when a word of its name, between `-` and `_`, is `ring` or `fips`, or two of its words
//! are `aws` and `lc`: `ring`, `aws_lc_rs`, `aws-lc-rs`, `rustls-tls-aws-lc`, `tls-ring`. A feature that turns a
//! provider on under another name, such as `prefer-post-quantum` of the library of TLS, is on the short list
//! [`SWITCHES`], with its reason. A package of a provider is one of [`PROVIDER_PACKAGES`]. A person adds to these
//! lists when such a library comes into the graph, and the `no-c` check on the graph of the `ring` build finds the
//! provider of a switch that nobody added. A raw identifier counts as its name: `r#ring` is `ring`.
//! A doc comment, a comment and a string pass: the feature tables of the documentation name the features.
//!
//! The `examples/` of the repository are workspaces of their own, which stand for the project of a user: a user
//! takes the default features, and the check reads neither their code nor their manifests.
//!
//! What the check does not catch:
//!
//! - A feature of a library that turns a provider on under a name without those words, which [`SWITCHES`] does not
//!   list, or a library whose defaults do so, which [`PROVIDER_BY_DEFAULT`] does not list.
//! - A provider that a library turns on in its own default features, which `cargo metadata --no-deps` does not show.
//!   The `no-c` check reads the graph of what ships for that.
//! - A module of a provider that a macro writes, or that `include!` brings in from another file.
//! - A build script that reads the feature of a provider from its environment, as `CARGO_FEATURE_RING`, and acts on
//!   it.
//!
//! What the check refuses although it names no provider, and keeps no exception for:
//!
//! - Any path through the name `ring`, before or after `::`, as in `X::ring` or `ring::X`, whatever it names: a
//!   module, a function, a constant or a variant of the workspace. None exists.
//! - A feature with the word `ring` in its name that is no provider, such as `ring-buffer` of a library, in a
//!   dependency, in `[features]` or in a `cfg`.

use std::fmt;
use std::path::{Path, PathBuf};

use proc_macro2::{Spacing, TokenStream, TokenTree};
use syn::Lit;

use crate::source::{self, SourceError};
use crate::workspace::{Member, NamedDependency, Workspace};

/// The one crate that names a provider.
const TLS: &str = "gaslightmq_tls";

/// The features with which a build picks its provider, in every crate that has them.
const PROVIDER_FEATURES: [&str; 2] = ["rustls-aws-lc-rs", "ring"];

/// The provider feature that every crate with the features has among its default features.
const DEFAULT_PROVIDER: &str = "rustls-aws-lc-rs";

/// The modules of the providers, by a name that a path gives them.
const PROVIDER_MODULES: [&str; 4] = ["ring", "aws_lc_rs", "aws_lc_sys", "aws_lc_fips_sys"];

/// The packages of the providers, each with its provider.
const PROVIDER_PACKAGES: [(&str, Provider); 4] = [
    ("ring", Provider::Ring),
    ("aws-lc-rs", Provider::AwsLc),
    ("aws-lc-sys", Provider::AwsLc),
    ("aws-lc-fips-sys", Provider::AwsLc),
];

/// The crates that turn on the feature of a provider of a crate of the workspace for good, each with the table of the
/// target that it names, the one feature that it may turn on there, and its reason. `crates.md` says that `ui` names
/// the default provider for every target but `wasm32`.
const PINNED: [(&str, &str, &str, &str); 1] = [(
    "gaslightmq_ui",
    "cfg(not(target_arch = \"wasm32\"))",
    DEFAULT_PROVIDER,
    "it ships for wasm32 alone, where the browser encrypts; its build for another target is for its tests",
)];

/// The features of libraries outside the workspace that turn a provider on under a name that does not say so, each
/// with the provider and the reason. A person adds one here when such a library comes into the graph; the `no-c`
/// check on the graph of the `ring` build finds the ones that nobody added.
const SWITCHES: [(&str, &str, Provider, &str); 3] = [
    (
        "rustls",
        "prefer-post-quantum",
        Provider::AwsLc,
        "it turns on `aws_lc_rs` of the library, whose exchange it prefers",
    ),
    (
        "reqwest",
        "rustls",
        Provider::AwsLc,
        "it turns on the TLS of the library with `aws-lc-rs`",
    ),
    (
        "reqwest",
        "default-tls",
        Provider::AwsLc,
        "it is `rustls` of the library",
    ),
];

/// The libraries outside the workspace whose default features turn a provider on, each with the reason. A crate
/// that ships takes them with their default features off.
const PROVIDER_BY_DEFAULT: [(&str, &str); 5] = [
    ("rustls", "its default features turn on `aws_lc_rs`"),
    (
        "tokio-rustls",
        "its default features turn on `aws_lc_rs` of the library of TLS",
    ),
    ("hyper-rustls", "its default features turn on `aws-lc-rs`"),
    (
        "reqwest",
        "its default features turn on `default-tls`, which is TLS with `aws-lc-rs`",
    ),
    ("rcgen", "its default features turn on `ring`"),
];

/// The file name of a manifest.
const MANIFEST: &str = "Cargo.toml";

/// Every place where the workspace names a provider outside its one crate, or does not pass the choice on.
pub fn violations(workspace: &Workspace) -> Result<Vec<ProviderViolation>, SourceError> {
    let mut violations = Vec::new();
    for member in workspace.members.iter().filter(|member| member.name != TLS) {
        for (path, text) in source::texts_of(&workspace.root, member)? {
            violations.extend(in_code(&path, &text)?);
        }
    }
    violations.extend(in_manifests(workspace));
    Ok(violations)
}

/// The places in the text of one Rust file that name a provider.
fn in_code(path: &Path, text: &str) -> Result<Vec<ProviderViolation>, SourceError> {
    let tokens: TokenStream = text
        .parse()
        .map_err(|error: proc_macro2::LexError| SourceError::NotRust {
            path: path.to_path_buf(),
            line: error.span().start().line,
            reason: error.to_string(),
        })?;
    let mut found = Vec::new();
    read(tokens, false, &mut found);
    Ok(found
        .into_iter()
        .map(|(line, name)| ProviderViolation::InCode {
            path: path.to_path_buf(),
            line,
            name,
        })
        .collect())
}

/// Adds every module of a provider in a path or a `use`, and every feature of a provider in a `cfg`, to `found`.
/// `in_use` says that the tokens are a group inside a `use`, where every name is a part of a path.
fn read(tokens: TokenStream, in_use: bool, found: &mut Vec<(usize, String)>) {
    let trees: Vec<TokenTree> = tokens.into_iter().collect();
    let mut in_use_here = in_use;
    for (at, tree) in trees.iter().enumerate() {
        match tree {
            TokenTree::Group(group) => read(group.stream(), in_use_here, found),
            TokenTree::Punct(sign) if sign.as_char() == ';' => in_use_here = in_use,
            TokenTree::Ident(word) => {
                let word = word.to_string();
                // A raw identifier is its name: `r#ring` is `ring`.
                let word = word.strip_prefix("r#").map_or(word.clone(), str::to_owned);
                if word == "use" {
                    in_use_here = true;
                    continue;
                }
                let before = at.checked_sub(2).map(|from| &trees[from..at]);
                let after_extern_crate = matches!(before, Some([TokenTree::Ident(first), TokenTree::Ident(second)])
                    if *first == "extern" && *second == "crate");
                let in_a_path = in_use_here
                    || after_extern_crate
                    || is_path_sign(trees.get(at + 1..at + 3))
                    || is_path_sign(before);
                if in_a_path && PROVIDER_MODULES.contains(&word.as_str()) {
                    found.push((tree.span().start().line, word));
                } else if word == "feature"
                    && let (Some(TokenTree::Punct(equals)), Some(TokenTree::Literal(literal))) =
                        (trees.get(at + 1), trees.get(at + 2))
                    && equals.as_char() == '='
                    && let Lit::Str(feature) = Lit::new(literal.clone())
                    && provider_named(&feature.value()).is_some()
                {
                    found.push((tree.span().start().line, format!("feature = {:?}", feature.value())));
                }
            }
            TokenTree::Punct(_) | TokenTree::Literal(_) => {}
        }
    }
}

/// Whether two tokens are the `::` between two names of a path.
fn is_path_sign(trees: Option<&[TokenTree]>) -> bool {
    matches!(trees, Some([TokenTree::Punct(first), TokenTree::Punct(second)])
        if first.as_char() == ':' && first.spacing() == Spacing::Joint && second.as_char() == ':')
}

/// A library of cryptography that a build encrypts with.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Provider {
    AwsLc,
    Ring,
}

/// The provider that the name of a feature names: a word `ring`, or the words `aws` and `lc`, or `fips`, which only
/// `aws-lc-rs` has.
fn provider_named(feature: &str) -> Option<Provider> {
    let words: Vec<&str> = feature.split(['-', '_']).collect();
    if words.contains(&"ring") {
        Some(Provider::Ring)
    } else if words.contains(&"fips") || words.windows(2).any(|pair| pair == ["aws", "lc"]) {
        Some(Provider::AwsLc)
    } else {
        None
    }
}

/// The provider whose package `package` is, as [`PROVIDER_PACKAGES`] lists them.
fn provider_package(package: &str) -> Option<Provider> {
    PROVIDER_PACKAGES
        .iter()
        .find(|(name, _)| *name == package)
        .map(|(_, provider)| *provider)
}

/// The package that a crate names by `key` in its `[features]`: the package of its dependency with that key, or the
/// key itself when no dependency has it.
fn package_of<'a>(member: &'a Member, key: &'a str) -> &'a str {
    member
        .named_dependencies
        .iter()
        .find(|dependency| dependency.key == key)
        .map_or(key, |dependency| dependency.package.as_str())
}

/// The provider that a feature of a library turns on: by its name, or as [`SWITCHES`] knows it.
fn switches(library: &str, feature: &str) -> Option<Provider> {
    provider_named(feature).or_else(|| {
        SWITCHES
            .iter()
            .find(|(of, named, _, _)| *of == library && *named == feature)
            .map(|(_, _, provider, _)| *provider)
    })
}

/// What the manifests of the members say of the providers.
fn in_manifests(workspace: &Workspace) -> Vec<ProviderViolation> {
    let in_the_workspace = |name: &str| workspace.members.iter().any(|member| member.name == name);
    let with_features = |name: &str| {
        workspace.members.iter().any(|member| {
            member.name == name
                && PROVIDER_FEATURES
                    .iter()
                    .any(|feature| member.features.contains_key(*feature))
        })
    };
    let mut violations = Vec::new();
    for member in &workspace.members {
        let place = |table: String| Place {
            manifest: member.dir.join(MANIFEST),
            table,
        };
        violations.extend(in_dependencies(member, &in_the_workspace, &with_features));
        let own_features = with_features(&member.name);
        for (feature, turned_on) in &member.features {
            let at = || place("[features]".to_owned());
            let own_provider = provider_named(feature).filter(|_| PROVIDER_FEATURES.contains(&feature.as_str()));
            for turned_on in turned_on {
                if let Some(key) = turned_on.strip_prefix("dep:") {
                    let package = package_of(member, key);
                    let brings_in = provider_package(package);
                    if member.name != TLS && brings_in.is_some() {
                        violations.push(ProviderViolation::DependsOnAProvider {
                            at: at(),
                            package: package.to_owned(),
                        });
                    } else if member.name == TLS && brings_in.is_some() && own_provider != brings_in {
                        violations.push(ProviderViolation::OutOfItsFeature {
                            at: at(),
                            feature: feature.clone(),
                            turned_on: turned_on.clone(),
                        });
                    }
                    continue;
                }
                let Some((key, below)) = turned_on.split_once('/') else {
                    // A feature of the crate itself: only `default` turns on the default provider.
                    let pins = own_features
                        && PROVIDER_FEATURES.contains(&turned_on.as_str())
                        && !(feature == "default" && turned_on == DEFAULT_PROVIDER);
                    if pins {
                        violations.push(ProviderViolation::Pins {
                            at: at(),
                            turned_on: turned_on.clone(),
                        });
                    }
                    continue;
                };
                // `key?/feature` turns the feature on only when something else brings the dependency in.
                let weak = key.ends_with('?');
                let package = package_of(member, key.trim_end_matches('?'));
                if !in_the_workspace(package) {
                    let brings_in = provider_package(package).filter(|_| member.name == TLS && !weak);
                    let Some(provider) = switches(package, below).or(brings_in) else {
                        continue;
                    };
                    if member.name != TLS {
                        violations.push(ProviderViolation::TurnsAProviderOn {
                            at: at(),
                            turned_on: turned_on.clone(),
                        });
                    } else if own_provider != Some(provider) {
                        violations.push(ProviderViolation::OutOfItsFeature {
                            at: at(),
                            feature: feature.clone(),
                            turned_on: turned_on.clone(),
                        });
                    }
                } else if with_features(package) && PROVIDER_FEATURES.contains(&below) && feature != below {
                    violations.push(ProviderViolation::Pins {
                        at: at(),
                        turned_on: turned_on.clone(),
                    });
                }
            }
        }
        if own_features {
            violations.extend(passes_on(member, &place("[features]".to_owned()), &with_features));
        }
    }
    violations
}

/// What the dependencies of one crate turn on.
fn in_dependencies(
    member: &Member,
    in_the_workspace: &impl Fn(&str) -> bool,
    with_features: &impl Fn(&str) -> bool,
) -> Vec<ProviderViolation> {
    let place = |table: String| Place {
        manifest: member.dir.join(MANIFEST),
        table,
    };
    let mut violations = Vec::new();
    for dependency in &member.named_dependencies {
        let at = || place(table_of(dependency));
        let for_tests = dependency.kind.as_deref() == Some("dev");
        if with_features(&dependency.package) && dependency.default_features {
            violations.push(ProviderViolation::DefaultsOn {
                at: at(),
                dependency: dependency.package.clone(),
            });
        }
        if provider_package(&dependency.package).is_some() {
            if member.name != TLS {
                violations.push(ProviderViolation::DependsOnAProvider {
                    at: at(),
                    package: dependency.package.clone(),
                });
            } else if !dependency.optional && !for_tests {
                violations.push(ProviderViolation::ProviderInEveryBuild {
                    at: at(),
                    package: dependency.package.clone(),
                });
            }
        }
        if !in_the_workspace(&dependency.package)
            && !for_tests
            && dependency.default_features
            && let Some((_, reason)) = PROVIDER_BY_DEFAULT
                .iter()
                .find(|(library, _)| *library == dependency.package)
        {
            violations.push(ProviderViolation::ProviderByDefault {
                at: at(),
                library: dependency.package.clone(),
                reason,
            });
        }
        for feature in &dependency.features {
            let turned_on = format!("{}/{feature}", dependency.package);
            if !in_the_workspace(&dependency.package) {
                if switches(&dependency.package, feature).is_some() {
                    violations.push(ProviderViolation::TurnsAProviderOn { at: at(), turned_on });
                }
            } else if with_features(&dependency.package)
                && PROVIDER_FEATURES.contains(&feature.as_str())
                && !for_tests
                && !pinned_on_purpose(&member.name, dependency, feature)
            {
                violations.push(ProviderViolation::Pins { at: at(), turned_on });
            }
        }
    }
    violations
}

/// Whether a crate pins a provider in a dependency on purpose: [`PINNED`] names the crate, the table and the feature.
fn pinned_on_purpose(crate_name: &str, dependency: &NamedDependency, feature: &str) -> bool {
    let table = dependency.target.as_deref().map(|target| target.replace(' ', ""));
    PINNED.iter().any(|(name, target, pinned, _)| {
        *name == crate_name && table.as_deref() == Some(&target.replace(' ', "")) && *pinned == feature
    })
}

/// Whether a crate with the features of the providers has both, has the default one among its defaults, and passes
/// each to a crate below it. `gaslightmq_tls` passes them to the library of TLS, outside the workspace.
fn passes_on(member: &Member, at: &Place, with_features: &impl Fn(&str) -> bool) -> Vec<ProviderViolation> {
    let mut violations = Vec::new();
    for feature in PROVIDER_FEATURES {
        let Some(turned_on) = member.features.get(feature) else {
            violations.push(ProviderViolation::Lacks {
                at: at.clone(),
                feature,
            });
            continue;
        };
        let passed = turned_on.iter().any(|turned_on| {
            turned_on.split_once('/').is_some_and(|(key, below)| {
                let package = package_of(member, key.trim_end_matches('?'));
                (member.name == TLS || below == feature && with_features(package)) && provider_named(below).is_some()
            })
        });
        if !passed {
            violations.push(ProviderViolation::NotPassedOn {
                at: at.clone(),
                feature,
            });
        }
    }
    let defaults = member.features.get("default");
    if !defaults.is_some_and(|defaults| defaults.iter().any(|feature| feature == DEFAULT_PROVIDER)) {
        violations.push(ProviderViolation::DefaultWithoutTheProvider { at: at.clone() });
    }
    violations
}

/// The header of the table of a manifest that names a dependency: `[target.'cfg(unix)'.dev-dependencies]`.
fn table_of(dependency: &NamedDependency) -> String {
    let table = match dependency.kind.as_deref() {
        Some("dev") => "dev-dependencies",
        Some("build") => "build-dependencies",
        _ => "dependencies",
    };
    match &dependency.target {
        Some(target) => format!("[target.'{target}'.{table}] {}", dependency.key),
        None => format!("[{table}] {}", dependency.key),
    }
}

/// Where a manifest says something: its path and its table.
#[derive(Debug, Clone, PartialEq)]
pub struct Place {
    manifest: PathBuf,
    table: String,
}

impl fmt::Display for Place {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}, {}", self.manifest.display(), self.table)
    }
}

/// A place that names a provider outside its one crate, or a crate that does not pass the choice on.
#[derive(Debug, PartialEq)]
pub enum ProviderViolation {
    /// A Rust file names the module or a feature of a provider.
    InCode { path: PathBuf, line: usize, name: String },
    /// A manifest depends on the package of a provider.
    DependsOnAProvider { at: Place, package: String },
    /// `gaslightmq_tls` depends on the package of a provider in every build, not as an optional dependency.
    ProviderInEveryBuild { at: Place, package: String },
    /// A manifest turns on a feature of a provider in a library from outside the workspace.
    TurnsAProviderOn { at: Place, turned_on: String },
    /// A manifest turns on the feature of a provider of a crate of the workspace for every build.
    Pins { at: Place, turned_on: String },
    /// A feature of `gaslightmq_tls` turns on a provider that is not its own.
    OutOfItsFeature {
        at: Place,
        feature: String,
        turned_on: String,
    },
    /// A crate that ships takes a library whose default features turn a provider on, with its defaults on.
    ProviderByDefault {
        at: Place,
        library: String,
        reason: &'static str,
    },
    /// A crate with the features of the providers lacks one of them.
    Lacks { at: Place, feature: &'static str },
    /// A feature of a provider of a crate turns on no feature of that name of a crate below it.
    NotPassedOn { at: Place, feature: &'static str },
    /// A crate with the features of the providers has not the default one among its default features.
    DefaultWithoutTheProvider { at: Place },
    /// A dependency on a crate with the features leaves its default features on.
    DefaultsOn { at: Place, dependency: String },
}

impl fmt::Display for ProviderViolation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ProviderViolation::InCode { path, line, name } => write!(
                f,
                "{}:{line}: `{name}` names a crypto provider: take the provider of `{TLS}`, `crypto_provider()`, \
                 which only that crate names",
                path.display()
            ),
            ProviderViolation::DependsOnAProvider { at, package } => write!(
                f,
                "{at}: depends on the crypto provider `{package}`, which only `{TLS}` names: take what it offers"
            ),
            ProviderViolation::ProviderInEveryBuild { at, package } => write!(
                f,
                "{at}: depends on the crypto provider `{package}` in every build, so a build that asks for the other \
                 provider gets both: say `optional = true`, and bring it in from the feature of its provider alone"
            ),
            ProviderViolation::TurnsAProviderOn { at, turned_on } => write!(
                f,
                "{at}: turns on the crypto provider `{turned_on}`, which only the features of `{TLS}` turn on: \
                 take the library without it, and the provider of `{TLS}`"
            ),
            ProviderViolation::Pins { at, turned_on } => write!(
                f,
                "{at}: turns on `{turned_on}` for every build, so a build that asks for the other provider gets \
                 both: pass it on from the feature of that name instead"
            ),
            ProviderViolation::OutOfItsFeature { at, feature, turned_on } => write!(
                f,
                "{at}: the feature `{feature}` turns on `{turned_on}`, and each feature of a provider of `{TLS}` \
                 turns on its own provider alone: move it to that feature"
            ),
            ProviderViolation::ProviderByDefault { at, library, reason } => write!(
                f,
                "{at}: takes `{library}` with its default features on, and {reason}: say \
                 `default-features = false`, and take the provider of `{TLS}`"
            ),
            ProviderViolation::Lacks { at, feature } => write!(
                f,
                "{at}: has a feature of a crypto provider and lacks `{feature}`: add it, and pass it on to the crate \
                 below"
            ),
            ProviderViolation::NotPassedOn { at, feature } => write!(
                f,
                "{at}: the feature `{feature}` turns on no feature `{feature}` of a crate below it: add \
                 `\"<crate>/{feature}\"` to it"
            ),
            ProviderViolation::DefaultWithoutTheProvider { at } => write!(
                f,
                "{at}: has the features of the crypto providers, and no `{DEFAULT_PROVIDER}` among its default \
                 features: add it to `default`"
            ),
            ProviderViolation::DefaultsOn { at, dependency } => write!(
                f,
                "{at}: depends on `{dependency}` with its default features on, so its default crypto provider \
                 reaches every build: say `default-features = false`, here or in the root manifest, and name the \
                 features"
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    /// A file of the code of a crate that is not `gaslightmq_tls`.
    const CLIENT_CODE: &str = "src/lib.rs";

    /// The crates of a test, with their files, in a directory of their own below the temporary directory of the
    /// system, which the test removes when it ends.
    struct Fixture {
        root: PathBuf,
    }

    impl Fixture {
        fn new() -> Fixture {
            static NEXT: AtomicUsize = AtomicUsize::new(0);
            let root = std::env::temp_dir().join(format!(
                "crypto-provider-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            std::fs::create_dir_all(&root).unwrap();
            Fixture { root }
        }

        /// The violations of a workspace with `members`, whose files `files` names: the crate, its path and text.
        fn violations(&self, members: Vec<Member>, files: &[(&str, &str, &str)]) -> Vec<ProviderViolation> {
            for (crate_name, path, text) in files {
                let path = self.root.join("crates").join(crate_name).join(path);
                std::fs::create_dir_all(path.parent().unwrap()).unwrap();
                std::fs::write(path, text).unwrap();
            }
            violations(&Workspace {
                root: self.root.clone(),
                members,
            })
            .unwrap()
        }
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.root);
        }
    }

    /// A crate with `features`, each with what it turns on, and `dependencies`.
    fn member(name: &str, features: &[(&str, &[&str])], dependencies: &[NamedDependency]) -> Member {
        Member {
            features: features
                .iter()
                .map(|(feature, turned_on)| {
                    (
                        (*feature).to_owned(),
                        turned_on.iter().map(|on| (*on).to_owned()).collect(),
                    )
                })
                .collect::<BTreeMap<_, _>>(),
            named_dependencies: dependencies.to_vec(),
            ..Member::alone(name)
        }
    }

    /// A normal dependency on `package`, with its default features off, and `features`.
    fn on(package: &str, features: &[&str]) -> NamedDependency {
        NamedDependency {
            package: package.to_owned(),
            key: package.to_owned(),
            kind: None,
            target: None,
            default_features: false,
            features: features.iter().map(|feature| (*feature).to_owned()).collect(),
            optional: false,
        }
    }

    /// A normal dependency on `package` under the key `key`, with its default features off, and `features`.
    fn renamed(key: &str, package: &str, features: &[&str]) -> NamedDependency {
        NamedDependency {
            key: key.to_owned(),
            ..on(package, features)
        }
    }

    /// `gaslightmq_tls` as it is: both features, passed to the library of TLS.
    fn tls() -> Member {
        member(
            TLS,
            &[
                ("default", &["rustls-aws-lc-rs"]),
                ("rustls-aws-lc-rs", &["rustls/aws_lc_rs", "rustls/prefer-post-quantum"]),
                ("ring", &["rustls/ring"]),
            ],
            &[on("rustls", &["std", "tls12"])],
        )
    }

    /// The client as it is: both features, passed to `gaslightmq_tls`.
    fn client() -> Member {
        member(
            "gaslightmq_control_client",
            &[
                ("default", &["native", "rustls-aws-lc-rs"]),
                ("native", &["dep:gaslightmq_tls"]),
                ("rustls-aws-lc-rs", &["gaslightmq_tls?/rustls-aws-lc-rs"]),
                ("ring", &["gaslightmq_tls?/ring"]),
            ],
            &[on(TLS, &[])],
        )
    }

    /// A crate that ships, with `dependencies` and the features of the providers passed to the client.
    fn gmq(dependencies: &[NamedDependency]) -> Member {
        member(
            "gmq",
            &[
                ("default", &["rustls-aws-lc-rs"]),
                ("rustls-aws-lc-rs", &["gaslightmq_control_client/rustls-aws-lc-rs"]),
                ("ring", &["gaslightmq_control_client/ring"]),
            ],
            dependencies,
        )
    }

    /// The place of a table of a crate.
    fn at(crate_name: &str, table: &str) -> Place {
        Place {
            manifest: PathBuf::from("crates").join(crate_name).join(MANIFEST),
            table: table.to_owned(),
        }
    }

    /// The workspace as it is: tls, the client, and a crate that passes the features on.
    fn as_it_is() -> Vec<Member> {
        vec![tls(), client(), gmq(&[on("gaslightmq_control_client", &["native"])])]
    }

    #[test]
    fn the_workspace_as_it_is_passes() {
        let fixture = Fixture::new();
        let code = "use gaslightmq_tls::crypto_provider;
                    let ring = crypto_provider();
                    /// With `ring`, the build offers no post-quantum exchange: `rustls::crypto::ring`.
                    fn ring() -> &'static str { \"ring\" }
                    #[cfg(feature = \"native\")] fn native() {}";
        let tls_code = "let provider = rustls::crypto::ring::default_provider();";

        let violations = fixture.violations(
            as_it_is(),
            &[
                ("gaslightmq_control_client", CLIENT_CODE, code),
                (TLS, CLIENT_CODE, tls_code),
            ],
        );

        assert_eq!(violations, []);
    }

    /// The lines of the client's code that name a provider.
    fn lines_naming_a_provider(code: &str) -> Vec<usize> {
        let fixture = Fixture::new();
        fixture
            .violations(as_it_is(), &[("gaslightmq_control_client", CLIENT_CODE, code)])
            .iter()
            .map(|violation| match violation {
                ProviderViolation::InCode { line, .. } => *line,
                other => panic!("{other}"),
            })
            .collect()
    }

    #[test]
    fn a_path_through_the_module_of_a_provider_fails() {
        let first_line = 1;

        assert_eq!(
            lines_naming_a_provider("let provider = rustls::crypto::ring::default_provider();"),
            [first_line]
        );
        assert_eq!(lines_naming_a_provider("use aws_lc_rs::digest;"), [first_line]);
    }

    #[test]
    fn a_provider_in_a_group_of_a_use_fails() {
        assert_eq!(
            lines_naming_a_provider("use rustls::crypto::{ring, CryptoProvider};"),
            [1]
        );
    }

    #[test]
    fn a_provider_under_another_name_fails_where_it_is_renamed() {
        assert_eq!(
            lines_naming_a_provider("use rustls::crypto::{aws_lc_rs as p};\nlet provider = p::default_provider();"),
            [1]
        );
    }

    #[test]
    fn a_provider_as_an_extern_crate_fails() {
        assert_eq!(lines_naming_a_provider("extern crate ring;"), [1]);
    }

    #[test]
    fn a_cfg_on_the_feature_of_a_provider_fails() {
        assert_eq!(
            lines_naming_a_provider("#[cfg(feature = \"ring\")] fn ring_only() {}"),
            [1]
        );
        assert_eq!(
            lines_naming_a_provider("let pq = cfg!(feature = \"rustls-aws-lc-rs\");"),
            [1]
        );
    }

    #[test]
    fn code_that_does_not_read_cannot_be_checked() {
        let fixture = Fixture::new();
        let path = fixture.root.join("crates/gaslightmq_control_client/src/lib.rs");
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, "fn broken( {").unwrap();

        let error = violations(&Workspace {
            root: fixture.root.clone(),
            members: as_it_is(),
        });

        assert!(matches!(error, Err(SourceError::NotRust { .. })), "{error:?}");
    }

    #[test]
    fn a_dependency_on_the_package_of_a_provider_fails() {
        let fixture = Fixture::new();

        let violations = fixture.violations(vec![tls(), client(), gmq(&[on("ring", &[])])], &[]);

        assert_eq!(
            violations,
            [ProviderViolation::DependsOnAProvider {
                at: at("gmq", "[dependencies] ring"),
                package: "ring".to_owned()
            }]
        );
    }

    #[test]
    fn a_feature_that_brings_the_package_of_a_provider_in_fails() {
        let fixture = Fixture::new();
        let mut gmq = gmq(&[]);
        gmq.features.insert("fast".to_owned(), vec!["dep:aws-lc-rs".to_owned()]);

        let violations = fixture.violations(vec![tls(), client(), gmq], &[]);

        assert_eq!(
            violations,
            [ProviderViolation::DependsOnAProvider {
                at: at("gmq", "[features]"),
                package: "aws-lc-rs".to_owned()
            }]
        );
    }

    #[test]
    fn a_provider_turned_on_in_a_library_fails_also_under_a_name_of_its_own() {
        let fixture = Fixture::new();
        let mut gmq = gmq(&[on("rcgen", &["aws_lc_rs"])]);
        gmq.features.insert(
            "websocket".to_owned(),
            vec!["tokio-tungstenite?/rustls-tls-aws-lc".to_owned()],
        );

        let violations = fixture.violations(vec![tls(), client(), gmq], &[]);

        assert_eq!(
            violations,
            [
                ProviderViolation::TurnsAProviderOn {
                    at: at("gmq", "[dependencies] rcgen"),
                    turned_on: "rcgen/aws_lc_rs".to_owned()
                },
                ProviderViolation::TurnsAProviderOn {
                    at: at("gmq", "[features]"),
                    turned_on: "tokio-tungstenite?/rustls-tls-aws-lc".to_owned()
                },
            ]
        );
    }

    #[test]
    fn tls_that_turns_a_provider_on_in_a_dependency_fails() {
        // What the root manifest would hand it with `features = ["ring"]` on the library of TLS.
        let fixture = Fixture::new();
        let mut tls = tls();
        tls.named_dependencies = vec![on("rustls", &["std", "ring"])];

        let violations = fixture.violations(vec![tls, client()], &[]);

        assert_eq!(
            violations,
            [ProviderViolation::TurnsAProviderOn {
                at: at(TLS, "[dependencies] rustls"),
                turned_on: "rustls/ring".to_owned()
            }]
        );
    }

    #[test]
    fn a_provider_pinned_in_a_dependency_or_a_feature_fails() {
        let fixture = Fixture::new();
        let mut gmq = gmq(&[on("gaslightmq_control_client", &["native", "rustls-aws-lc-rs"])]);
        gmq.features
            .insert("remote".to_owned(), vec!["gaslightmq_control_client/ring".to_owned()]);

        let violations = fixture.violations(vec![tls(), client(), gmq], &[]);

        assert_eq!(
            violations,
            [
                ProviderViolation::Pins {
                    at: at("gmq", "[dependencies] gaslightmq_control_client"),
                    turned_on: "gaslightmq_control_client/rustls-aws-lc-rs".to_owned()
                },
                ProviderViolation::Pins {
                    at: at("gmq", "[features]"),
                    turned_on: "gaslightmq_control_client/ring".to_owned()
                },
            ]
        );
    }

    #[test]
    fn a_provider_pinned_by_a_dev_dependency_or_by_the_ui_passes() {
        let fixture = Fixture::new();
        let tests_with = NamedDependency {
            kind: Some("dev".to_owned()),
            ..on("gaslightmq_control_client", &["native", "rustls-aws-lc-rs"])
        };
        let ui = member(
            "gaslightmq_ui",
            &[],
            &[NamedDependency {
                target: Some("cfg(not(target_arch = \"wasm32\"))".to_owned()),
                ..on("gaslightmq_control_client", &["native", "rustls-aws-lc-rs"])
            }],
        );
        let server = member("gaslightmq_control_server", &[], &[tests_with]);

        let violations = fixture.violations(vec![tls(), client(), ui, server], &[]);

        assert_eq!(violations, []);
    }

    #[test]
    fn a_crate_that_lacks_a_feature_or_passes_it_to_no_crate_below_fails() {
        let fixture = Fixture::new();
        let gmq = member(
            "gmq",
            &[("default", &["ring"]), ("ring", &["gaslightmq_control_client/native"])],
            &[on("gaslightmq_control_client", &[])],
        );

        let violations = fixture.violations(vec![tls(), client(), gmq], &[]);

        // `default = ["ring"]` is a fault of its own, with a fix of its own: it pins `ring` for every build that
        // keeps the defaults, and only `rustls-aws-lc-rs` may be among them.
        assert_eq!(
            violations,
            [
                ProviderViolation::Pins {
                    at: at("gmq", "[features]"),
                    turned_on: "ring".to_owned()
                },
                ProviderViolation::Lacks {
                    at: at("gmq", "[features]"),
                    feature: "rustls-aws-lc-rs"
                },
                ProviderViolation::NotPassedOn {
                    at: at("gmq", "[features]"),
                    feature: "ring"
                },
                ProviderViolation::DefaultWithoutTheProvider {
                    at: at("gmq", "[features]")
                },
            ]
        );
    }

    #[test]
    fn tls_that_lacks_a_feature_fails() {
        let fixture = Fixture::new();
        let tls = member(
            TLS,
            &[
                ("default", &["rustls-aws-lc-rs"]),
                ("rustls-aws-lc-rs", &["rustls/aws_lc_rs"]),
            ],
            &[on("rustls", &["std"])],
        );

        let violations = fixture.violations(vec![tls, client()], &[]);

        assert_eq!(
            violations,
            [ProviderViolation::Lacks {
                at: at(TLS, "[features]"),
                feature: "ring"
            }]
        );
    }

    #[test]
    fn a_dependency_that_leaves_the_default_features_on_fails() {
        let fixture = Fixture::new();
        let mut defaults_on = on("gaslightmq_control_client", &[]);
        defaults_on.default_features = true;

        let violations = fixture.violations(vec![tls(), client(), gmq(&[defaults_on])], &[]);

        assert_eq!(
            violations,
            [ProviderViolation::DefaultsOn {
                at: at("gmq", "[dependencies] gaslightmq_control_client"),
                dependency: "gaslightmq_control_client".to_owned()
            }]
        );
    }

    #[test]
    fn a_feature_names_a_provider_by_its_words() {
        let aws_lc = [
            "aws_lc_rs",
            "aws-lc-rs",
            "rustls-tls-aws-lc",
            "fips",
            "rustls-aws-lc-rs",
        ];
        let ring = ["ring", "tls-ring"];
        let none = ["std", "tls12", "string", "logging", "native"];

        assert!(
            aws_lc
                .iter()
                .all(|feature| provider_named(feature) == Some(Provider::AwsLc)),
            "{aws_lc:?}"
        );
        assert!(
            ring.iter()
                .all(|feature| provider_named(feature) == Some(Provider::Ring)),
            "{ring:?}"
        );
        assert!(none.iter().all(|feature| provider_named(feature).is_none()), "{none:?}");
    }

    #[test]
    fn a_feature_that_turns_a_provider_on_under_another_name_is_known() {
        assert_eq!(switches("rustls", "prefer-post-quantum"), Some(Provider::AwsLc));
        assert_eq!(switches("reqwest", "default-tls"), Some(Provider::AwsLc));
        assert_eq!(switches("rustls", "tls12"), None);
    }

    #[test]
    fn a_provider_through_a_feature_of_a_library_that_does_not_say_so_fails() {
        let fixture = Fixture::new();

        let violations = fixture.violations(
            vec![tls(), client(), gmq(&[on("rustls", &["std", "prefer-post-quantum"])])],
            &[],
        );

        assert_eq!(
            violations,
            [ProviderViolation::TurnsAProviderOn {
                at: at("gmq", "[dependencies] rustls"),
                turned_on: "rustls/prefer-post-quantum".to_owned()
            }]
        );
    }

    #[test]
    fn a_library_whose_defaults_turn_a_provider_on_fails_with_its_defaults_on() {
        let fixture = Fixture::new();
        let mut with_defaults = on("reqwest", &[]);
        with_defaults.default_features = true;

        let violations = fixture.violations(vec![tls(), client(), gmq(&[with_defaults])], &[]);

        assert_eq!(
            violations,
            [ProviderViolation::ProviderByDefault {
                at: at("gmq", "[dependencies] reqwest"),
                library: "reqwest".to_owned(),
                reason: "its default features turn on `default-tls`, which is TLS with `aws-lc-rs`"
            }]
        );
    }

    #[test]
    fn a_feature_of_a_crate_that_turns_its_own_provider_feature_on_fails() {
        let fixture = Fixture::new();
        let mut gmq = gmq(&[]);
        gmq.features
            .insert("native".to_owned(), vec!["rustls-aws-lc-rs".to_owned()]);

        let violations = fixture.violations(vec![tls(), client(), gmq], &[]);

        assert_eq!(
            violations,
            [ProviderViolation::Pins {
                at: at("gmq", "[features]"),
                turned_on: "rustls-aws-lc-rs".to_owned()
            }]
        );
    }

    #[test]
    fn the_default_features_turn_the_default_provider_on_and_nothing_else_does() {
        let fixture = Fixture::new();
        let mut gmq = gmq(&[]);
        gmq.features.insert(
            "default".to_owned(),
            vec!["rustls-aws-lc-rs".to_owned(), "ring".to_owned()],
        );

        let violations = fixture.violations(vec![tls(), client(), gmq], &[]);

        assert_eq!(
            violations,
            [ProviderViolation::Pins {
                at: at("gmq", "[features]"),
                turned_on: "ring".to_owned()
            }]
        );
    }

    #[test]
    fn the_ui_that_pins_a_provider_for_the_browser_fails() {
        let fixture = Fixture::new();
        let ui = member(
            "gaslightmq_ui",
            &[],
            &[NamedDependency {
                target: Some("cfg(target_arch = \"wasm32\")".to_owned()),
                ..on("gaslightmq_control_client", &["wasm", "ring"])
            }],
        );

        let violations = fixture.violations(vec![tls(), client(), ui], &[]);

        assert_eq!(
            violations,
            [ProviderViolation::Pins {
                at: at(
                    "gaslightmq_ui",
                    "[target.'cfg(target_arch = \"wasm32\")'.dependencies] gaslightmq_control_client"
                ),
                turned_on: "gaslightmq_control_client/ring".to_owned()
            }]
        );
    }

    #[test]
    fn a_raw_identifier_of_a_provider_fails() {
        assert_eq!(lines_naming_a_provider("use rustls::crypto::r#ring;"), [1]);
    }

    #[test]
    fn a_feature_of_tls_that_turns_on_the_other_provider_or_one_from_elsewhere_fails() {
        let fixture = Fixture::new();
        let tls = member(
            TLS,
            &[
                ("default", &["rustls-aws-lc-rs", "rustls/ring"]),
                ("rustls-aws-lc-rs", &["rustls/aws_lc_rs"]),
                ("ring", &["rustls/aws_lc_rs"]),
            ],
            &[on("rustls", &["std"])],
        );

        let violations = fixture.violations(vec![tls, client()], &[]);

        assert_eq!(
            violations,
            [
                ProviderViolation::OutOfItsFeature {
                    at: at(TLS, "[features]"),
                    feature: "default".to_owned(),
                    turned_on: "rustls/ring".to_owned()
                },
                ProviderViolation::OutOfItsFeature {
                    at: at(TLS, "[features]"),
                    feature: "ring".to_owned(),
                    turned_on: "rustls/aws_lc_rs".to_owned()
                },
            ]
        );
    }

    #[test]
    fn a_provider_turned_on_through_a_renamed_library_fails() {
        let fixture = Fixture::new();
        let mut gmq = gmq(&[renamed("http", "reqwest", &[]), renamed("tls_lib", "rustls", &["std"])]);
        gmq.features.insert("secure".to_owned(), vec!["http/rustls".to_owned()]);
        gmq.features
            .insert("pq".to_owned(), vec!["tls_lib/prefer-post-quantum".to_owned()]);

        let violations = fixture.violations(vec![tls(), client(), gmq], &[]);

        assert_eq!(
            violations,
            [
                ProviderViolation::TurnsAProviderOn {
                    at: at("gmq", "[features]"),
                    turned_on: "tls_lib/prefer-post-quantum".to_owned()
                },
                ProviderViolation::TurnsAProviderOn {
                    at: at("gmq", "[features]"),
                    turned_on: "http/rustls".to_owned()
                },
            ]
        );
    }

    #[test]
    fn a_renamed_crate_of_the_workspace_that_takes_the_features_passes() {
        let fixture = Fixture::new();
        let gmq = member(
            "gmq",
            &[
                ("default", &["rustls-aws-lc-rs"]),
                ("rustls-aws-lc-rs", &["client/rustls-aws-lc-rs"]),
                ("ring", &["client/ring"]),
            ],
            &[renamed("client", "gaslightmq_control_client", &["native"])],
        );

        let violations = fixture.violations(vec![tls(), client(), gmq], &[]);

        assert_eq!(violations, []);
    }

    #[test]
    fn tls_that_depends_on_the_package_of_a_provider_in_every_build_fails() {
        let fixture = Fixture::new();
        let mut tls = tls();
        tls.named_dependencies.push(on("aws-lc-rs", &[]));

        let violations = fixture.violations(vec![tls, client()], &[]);

        assert_eq!(
            violations,
            [ProviderViolation::ProviderInEveryBuild {
                at: at(TLS, "[dependencies] aws-lc-rs"),
                package: "aws-lc-rs".to_owned()
            }]
        );
    }

    #[test]
    fn tls_that_brings_the_package_of_a_provider_in_from_another_feature_fails() {
        let fixture = Fixture::new();
        let tls = member(
            TLS,
            &[
                ("default", &["rustls-aws-lc-rs"]),
                ("rustls-aws-lc-rs", &["rustls/aws_lc_rs", "dep:ring"]),
                ("ring", &["rustls/ring", "dep:ring"]),
            ],
            &[
                on("rustls", &["std"]),
                NamedDependency {
                    optional: true,
                    ..on("ring", &[])
                },
            ],
        );

        let violations = fixture.violations(vec![tls, client()], &[]);

        assert_eq!(
            violations,
            [ProviderViolation::OutOfItsFeature {
                at: at(TLS, "[features]"),
                feature: "rustls-aws-lc-rs".to_owned(),
                turned_on: "dep:ring".to_owned()
            }]
        );
    }

    #[test]
    fn a_provider_in_a_build_dependency_or_in_the_table_of_a_target_fails() {
        let fixture = Fixture::new();
        let for_the_build = NamedDependency {
            kind: Some("build".to_owned()),
            ..on("ring", &[])
        };
        let for_unix = NamedDependency {
            target: Some("cfg(unix)".to_owned()),
            ..on("aws-lc-rs", &[])
        };

        let violations = fixture.violations(vec![tls(), client(), gmq(&[for_the_build, for_unix])], &[]);

        assert_eq!(
            violations,
            [
                ProviderViolation::DependsOnAProvider {
                    at: at("gmq", "[build-dependencies] ring"),
                    package: "ring".to_owned()
                },
                ProviderViolation::DependsOnAProvider {
                    at: at("gmq", "[target.'cfg(unix)'.dependencies] aws-lc-rs"),
                    package: "aws-lc-rs".to_owned()
                },
            ]
        );
    }

    #[test]
    fn a_provider_in_a_test_or_in_a_build_script_fails() {
        let fixture = Fixture::new();
        let client_dir = PathBuf::from("crates/gaslightmq_control_client");

        let violations = fixture.violations(
            as_it_is(),
            &[
                ("gaslightmq_control_client", "build.rs", "extern crate ring;"),
                ("gaslightmq_control_client", "tests/remote.rs", "use aws_lc_rs::digest;"),
            ],
        );

        assert_eq!(
            violations,
            [
                ProviderViolation::InCode {
                    path: client_dir.join("build.rs"),
                    line: 1,
                    name: "ring".to_owned()
                },
                ProviderViolation::InCode {
                    path: client_dir.join("tests/remote.rs"),
                    line: 1,
                    name: "aws_lc_rs".to_owned()
                },
            ]
        );
    }

    #[test]
    fn a_dev_dependency_that_leaves_the_default_features_on_fails() {
        let fixture = Fixture::new();
        let tests_with = NamedDependency {
            kind: Some("dev".to_owned()),
            default_features: true,
            ..on("gaslightmq_control_client", &[])
        };

        let violations = fixture.violations(vec![tls(), client(), gmq(&[tests_with])], &[]);

        assert_eq!(
            violations,
            [ProviderViolation::DefaultsOn {
                at: at("gmq", "[dev-dependencies] gaslightmq_control_client"),
                dependency: "gaslightmq_control_client".to_owned()
            }]
        );
    }

    #[test]
    fn the_ui_that_pins_the_other_provider_for_its_tests_fails() {
        let fixture = Fixture::new();
        let ui = member(
            "gaslightmq_ui",
            &[],
            &[NamedDependency {
                target: Some("cfg(not(target_arch = \"wasm32\"))".to_owned()),
                ..on("gaslightmq_control_client", &["native", "ring"])
            }],
        );

        let violations = fixture.violations(vec![tls(), client(), ui], &[]);

        assert_eq!(
            violations,
            [ProviderViolation::Pins {
                at: at(
                    "gaslightmq_ui",
                    "[target.'cfg(not(target_arch = \"wasm32\"))'.dependencies] gaslightmq_control_client"
                ),
                turned_on: "gaslightmq_control_client/ring".to_owned()
            }]
        );
    }

    #[test]
    fn a_violation_names_the_place_and_the_fix() {
        let violation = ProviderViolation::NotPassedOn {
            at: at("gmq", "[features]"),
            feature: "ring",
        };

        assert_eq!(
            violation.to_string(),
            "crates/gmq/Cargo.toml, [features]: the feature `ring` turns on no feature `ring` of a crate below it: \
             add `\"<crate>/ring\"` to it"
        );
    }
}
