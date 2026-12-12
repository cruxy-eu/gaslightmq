//! The check that one crate names the crypto provider, and that every other crate passes the choice on.
//!
//! `crates.md` says, under "The crypto provider of a build", that `gaslightmq_tls` is the one crate that names a
//! library of cryptography, that a build picks one with a feature, `rustls-aws-lc-rs` or `ring`, and that every crate
//! with those features passes them on. A build then names its provider once.
//!
//! The check reads every Rust file of every crate but `gaslightmq_tls`, tests, examples and benchmarks among them,
//! what `cargo metadata` says of every manifest, and the text of the root manifest. It fails when:
//!
//! - **Code names a provider.** A path names the module of one, such as `rustls::crypto::ring` or
//!   `aws_lc_rs::digest`, or a `cfg` names one of the features of the providers: `feature = "ring"`.
//! - **A manifest names a provider.** A crate depends on the package of a provider, such as `ring` or `aws-lc-rs`,
//!   or it turns on a feature of a provider in a package from outside the workspace: `rustls/ring`, or
//!   `features = ["aws_lc_rs"]` on `rcgen`. The root manifest does not either, in `[workspace.dependencies]`.
//! - **A crate does not pass the features on.** A crate that has one of the two features lacks the other one, or a
//!   feature of its turns on no feature of that name of a crate of the workspace below it.
//!   `gaslightmq_tls` passes them to the library of TLS, and only needs both.
//! - **A crate leaves the default features on.** A crate depends on a crate with the features, of any kind and for
//!   any target, and its dependency, or the one of the workspace that it takes, leaves the default features on.
//!   Its default provider would then reach a build that asked for the other one.
//!
//! A doc comment, a comment and a string pass: the feature tables of the documentation name the features.
//!
//! What the check does not catch:
//!
//! - A module of a provider under another name: `use rustls::crypto as c;` and then `c::ring`.
//! - A provider that turns itself on in a library's own defaults, which `cargo metadata --no-deps` does not show.
//!   The `no-c` check reads the graph of what ships for that.
//! - A dependency of `[workspace.dependencies]` whose features run over several lines of the root manifest.

use std::fmt;
use std::path::{Path, PathBuf};

use proc_macro2::{Spacing, TokenStream, TokenTree};
use syn::Lit;

use crate::source::{self, SourceError};
use crate::workspace::{Member, Workspace};

/// The one crate that names a provider.
const TLS: &str = "gaslightmq_tls";

/// The features with which a build picks its provider, in every crate that has them.
const PROVIDER_FEATURES: [&str; 2] = ["rustls-aws-lc-rs", "ring"];

/// The modules of the providers, by the last name that a path gives them.
const PROVIDER_MODULES: [&str; 3] = ["ring", "aws_lc_rs", "aws_lc_sys"];

/// The packages of the providers.
const PROVIDER_PACKAGES: [&str; 4] = ["ring", "aws-lc-rs", "aws-lc-sys", "aws-lc-fips-sys"];

/// The features with which a library outside the workspace turns a provider on.
const LIBRARY_FEATURES: [&str; 5] = ["ring", "aws_lc_rs", "aws-lc-rs", "aws-lc-sys", "fips"];

/// The file name of a manifest.
const MANIFEST: &str = "Cargo.toml";

/// The table of the root manifest that holds what the members inherit.
const WORKSPACE_DEPENDENCIES: &str = "[workspace.dependencies]";

/// Every place where the workspace names a provider outside its one crate, or does not pass the choice on.
pub fn violations(workspace: &Workspace) -> Result<Vec<ProviderViolation>, CheckError> {
    let mut violations = Vec::new();
    for member in workspace.members.iter().filter(|member| member.name != TLS) {
        let texts = source::texts_of(&workspace.root, member).map_err(|error| CheckError::Source { error })?;
        for (path, text) in texts {
            violations.extend(in_code(&path, &text).map_err(|error| CheckError::Source { error })?);
        }
    }
    violations.extend(in_manifests(workspace));
    let path = PathBuf::from(MANIFEST);
    let root = std::fs::read_to_string(workspace.root.join(&path)).map_err(|error| CheckError::Unreadable {
        path: path.clone(),
        reason: error.to_string(),
    })?;
    violations.extend(in_root_manifest(&path, &root));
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
    read(tokens, &mut found);
    Ok(found
        .into_iter()
        .map(|(line, name)| ProviderViolation::InCode {
            path: path.to_path_buf(),
            line,
            name,
        })
        .collect())
}

/// Adds every module of a provider in a path, and every feature of a provider in a `cfg`, to `found`.
fn read(tokens: TokenStream, found: &mut Vec<(usize, String)>) {
    let trees: Vec<TokenTree> = tokens.into_iter().collect();
    for (at, tree) in trees.iter().enumerate() {
        match tree {
            TokenTree::Group(group) => read(group.stream(), found),
            TokenTree::Ident(word) => {
                let word = word.to_string();
                let before = at.checked_sub(2).map(|from| &trees[from..at]);
                let in_a_path = is_path_sign(trees.get(at + 1..at + 3)) || is_path_sign(before);
                if in_a_path && PROVIDER_MODULES.contains(&word.as_str()) {
                    found.push((tree.span().start().line, word));
                } else if word == "feature"
                    && let (Some(TokenTree::Punct(equals)), Some(TokenTree::Literal(literal))) =
                        (trees.get(at + 1), trees.get(at + 2))
                    && equals.as_char() == '='
                    && let Lit::Str(feature) = Lit::new(literal.clone())
                    && PROVIDER_FEATURES.contains(&feature.value().as_str())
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

/// What the manifests of the members say of the providers.
fn in_manifests(workspace: &Workspace) -> Vec<ProviderViolation> {
    let workspace_names: Vec<&str> = workspace.members.iter().map(|member| member.name.as_str()).collect();
    let with_features: Vec<&Member> = workspace
        .members
        .iter()
        .filter(|member| {
            PROVIDER_FEATURES
                .iter()
                .any(|feature| member.features.contains_key(*feature))
        })
        .collect();
    let has_features = |name: &str| with_features.iter().any(|member| member.name == name);
    let mut violations = Vec::new();
    for member in &workspace.members {
        let crate_name = &member.name;
        for declared in &member.declared {
            if has_features(&declared.package) && declared.default_features {
                violations.push(ProviderViolation::DefaultsOn {
                    crate_name: crate_name.clone(),
                    dependency: declared.package.clone(),
                });
            }
            if member.name == TLS {
                continue;
            }
            if PROVIDER_PACKAGES.contains(&declared.package.as_str()) {
                violations.push(ProviderViolation::InManifest {
                    crate_name: crate_name.clone(),
                    named: declared.package.clone(),
                });
            }
            let outside = !workspace_names.contains(&declared.package.as_str());
            for feature in &declared.features {
                if outside && LIBRARY_FEATURES.contains(&feature.as_str()) {
                    violations.push(ProviderViolation::InManifest {
                        crate_name: crate_name.clone(),
                        named: format!("{}/{feature}", declared.package),
                    });
                }
            }
        }
        if member.name == TLS {
            violations.extend(missing(member));
            continue;
        }
        for turned_on in member.features.values().flatten() {
            let Some((package, feature)) = turned_on.split_once('/') else {
                if let Some(package) = turned_on.strip_prefix("dep:")
                    && PROVIDER_PACKAGES.contains(&package)
                {
                    violations.push(ProviderViolation::InManifest {
                        crate_name: crate_name.clone(),
                        named: package.to_owned(),
                    });
                }
                continue;
            };
            let package = package.trim_end_matches('?');
            if !workspace_names.contains(&package) && LIBRARY_FEATURES.contains(&feature) {
                violations.push(ProviderViolation::InManifest {
                    crate_name: crate_name.clone(),
                    named: turned_on.clone(),
                });
            }
        }
        if has_features(&member.name) {
            violations.extend(missing(member));
            for feature in PROVIDER_FEATURES {
                let passed = member.features.get(feature).is_some_and(|turned_on| {
                    turned_on.iter().any(|turned_on| {
                        turned_on.split_once('/').is_some_and(|(package, below)| {
                            below == feature && has_features(package.trim_end_matches('?'))
                        })
                    })
                });
                if member.features.contains_key(feature) && !passed {
                    violations.push(ProviderViolation::NotPassedOn {
                        crate_name: crate_name.clone(),
                        feature,
                    });
                }
            }
        }
    }
    violations
}

/// The features of the providers that a crate with one of them lacks.
fn missing(member: &Member) -> impl Iterator<Item = ProviderViolation> + '_ {
    PROVIDER_FEATURES
        .into_iter()
        .filter(|feature| !member.features.contains_key(*feature))
        .map(|feature| ProviderViolation::Lacks {
            crate_name: member.name.clone(),
            feature,
        })
}

/// The lines of `[workspace.dependencies]` in the root manifest that name a provider.
fn in_root_manifest(path: &Path, text: &str) -> Vec<ProviderViolation> {
    let mut violations = Vec::new();
    let mut in_table = false;
    for (index, line) in text.lines().enumerate() {
        let code = line.split('#').next().unwrap_or_default().trim();
        if code.starts_with('[') {
            in_table = code == WORKSPACE_DEPENDENCIES;
            continue;
        }
        if !in_table || code.is_empty() {
            continue;
        }
        let package = code
            .split(['=', '.'])
            .next()
            .unwrap_or_default()
            .trim()
            .trim_matches('"');
        let names_a_package = PROVIDER_PACKAGES.contains(&package);
        let names_a_feature = code.split_once("features").is_some_and(|(_, features)| {
            LIBRARY_FEATURES
                .iter()
                .any(|feature| features.contains(&format!("\"{feature}\"")))
        });
        if names_a_package || names_a_feature {
            violations.push(ProviderViolation::InRootManifest {
                path: path.to_path_buf(),
                line: index + 1,
            });
        }
    }
    violations
}

/// A place that names a provider outside its one crate, or a crate that does not pass the choice on.
#[derive(Debug, PartialEq)]
pub enum ProviderViolation {
    /// A Rust file names the module or a feature of a provider.
    InCode { path: PathBuf, line: usize, name: String },
    /// A manifest depends on the package of a provider, or turns a feature of one on in a library.
    InManifest { crate_name: String, named: String },
    /// A dependency of the root manifest names a provider.
    InRootManifest { path: PathBuf, line: usize },
    /// A crate with the features of the providers lacks one of them.
    Lacks { crate_name: String, feature: &'static str },
    /// A feature of a provider of a crate turns on no feature of that name of a crate below it.
    NotPassedOn { crate_name: String, feature: &'static str },
    /// A dependency on a crate with the features leaves its default features on.
    DefaultsOn { crate_name: String, dependency: String },
}

impl fmt::Display for ProviderViolation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ProviderViolation::InCode { path, line, name } => write!(
                f,
                "{}:{line}: `{name}` names a crypto provider, which only `{TLS}` names",
                path.display()
            ),
            ProviderViolation::InManifest { crate_name, named } => write!(
                f,
                "`{crate_name}` names the crypto provider `{named}` in its manifest, which only `{TLS}` names"
            ),
            ProviderViolation::InRootManifest { path, line } => write!(
                f,
                "{}:{line}: a dependency of the workspace names a crypto provider, which only `{TLS}` names",
                path.display()
            ),
            ProviderViolation::Lacks { crate_name, feature } => write!(
                f,
                "`{crate_name}` has a feature of a crypto provider, and lacks the feature `{feature}`"
            ),
            ProviderViolation::NotPassedOn { crate_name, feature } => write!(
                f,
                "the feature `{feature}` of `{crate_name}` turns on no feature `{feature}` of a crate below it"
            ),
            ProviderViolation::DefaultsOn { crate_name, dependency } => write!(
                f,
                "`{crate_name}` depends on `{dependency}` with its default features on, so its default crypto \
                 provider reaches every build: say `default-features = false` and name the features"
            ),
        }
    }
}

/// Why the check could not look.
#[derive(Debug, thiserror::Error)]
pub enum CheckError {
    #[error("{error}")]
    Source { error: SourceError },
    #[error("{} cannot be read: {reason}", path.display())]
    Unreadable { path: PathBuf, reason: String },
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;
    use crate::workspace::Declaration;

    /// The lines of one Rust file that name a provider.
    fn found(text: &str) -> Vec<usize> {
        in_code(Path::new("crates/gaslightmq_control_client/src/lib.rs"), text)
            .unwrap()
            .iter()
            .map(|violation| match violation {
                ProviderViolation::InCode { line, .. } => *line,
                other => panic!("{other}"),
            })
            .collect()
    }

    /// A crate with `features`, each with what it turns on, and dependencies on `declared`.
    fn member(name: &str, features: &[(&str, &[&str])], declared: &[Declaration]) -> Member {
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
            declared: declared.to_vec(),
            ..Member::alone(name)
        }
    }

    /// A dependency on `package`, with its default features off unless `defaults`, and with `features`.
    fn on(package: &str, defaults: bool, features: &[&str]) -> Declaration {
        Declaration {
            package: package.to_owned(),
            default_features: defaults,
            features: features.iter().map(|feature| (*feature).to_owned()).collect(),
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
            &[on("rustls", false, &["std", "tls12"])],
        )
    }

    /// A crate that passes both features to `gaslightmq_tls`, with `declared` as its dependencies.
    fn client(declared: &[Declaration]) -> Member {
        member(
            "gaslightmq_control_client",
            &[
                ("default", &["native", "rustls-aws-lc-rs"]),
                ("native", &["dep:gaslightmq_tls"]),
                ("rustls-aws-lc-rs", &["gaslightmq_tls?/rustls-aws-lc-rs"]),
                ("ring", &["gaslightmq_tls?/ring"]),
            ],
            declared,
        )
    }

    fn workspace(members: Vec<Member>) -> Workspace {
        Workspace {
            root: PathBuf::from("/repo"),
            members,
        }
    }

    #[test]
    fn code_that_uses_the_provider_of_tls_passes() {
        let text = "use gaslightmq_tls::crypto_provider;
                    let ring = crypto_provider();
                    let ring: Ring = ring;
                    /// With `ring`, the build offers no post-quantum exchange: `rustls::crypto::ring`.
                    fn ring() { let name = \"ring\"; }
                    #[cfg(feature = \"native\")] fn native() {}";

        assert_eq!(found(text), [0; 0]);
    }

    #[test]
    fn code_that_names_the_module_or_a_feature_of_a_provider_fails() {
        let text = "use rustls::crypto::ring::default_provider;
                    let provider = rustls::crypto::aws_lc_rs::default_provider();
                    use aws_lc_rs::digest;
                    #[cfg(feature = \"ring\")] fn ring_only() {}
                    let post_quantum = cfg!(feature = \"rustls-aws-lc-rs\");";

        assert_eq!(found(text), [1, 2, 3, 4, 5]);
    }

    #[test]
    fn crates_that_pass_the_features_on_with_the_defaults_off_pass() {
        let workspace = workspace(vec![
            tls(),
            client(&[on(TLS, false, &[])]),
            member(
                "gmq",
                &[
                    ("rustls-aws-lc-rs", &["gaslightmq_control_client/rustls-aws-lc-rs"]),
                    ("ring", &["gaslightmq_control_client/ring"]),
                ],
                &[
                    on("gaslightmq_control_client", false, &["native"]),
                    on("rcgen", true, &[]),
                ],
            ),
        ]);

        assert_eq!(in_manifests(&workspace), []);
    }

    #[test]
    fn a_crate_that_lacks_a_feature_or_passes_it_to_no_crate_below_fails() {
        let workspace = workspace(vec![
            tls(),
            client(&[on(TLS, false, &[])]),
            member(
                "gmq",
                &[("ring", &["gaslightmq_control_client/native"])],
                &[on("gaslightmq_control_client", false, &[])],
            ),
        ]);

        assert_eq!(
            in_manifests(&workspace),
            [
                ProviderViolation::Lacks {
                    crate_name: "gmq".to_owned(),
                    feature: "rustls-aws-lc-rs"
                },
                ProviderViolation::NotPassedOn {
                    crate_name: "gmq".to_owned(),
                    feature: "ring"
                },
            ]
        );
    }

    #[test]
    fn a_dependency_on_a_crate_with_the_features_that_leaves_its_defaults_on_fails() {
        let workspace = workspace(vec![
            tls(),
            client(&[on(TLS, false, &[])]),
            member(
                "gaslightmq_ui",
                &[],
                &[on("gaslightmq_control_client", true, &["wasm"])],
            ),
        ]);

        assert_eq!(
            in_manifests(&workspace),
            [ProviderViolation::DefaultsOn {
                crate_name: "gaslightmq_ui".to_owned(),
                dependency: "gaslightmq_control_client".to_owned()
            }]
        );
    }

    #[test]
    fn a_manifest_that_names_a_provider_outside_tls_fails() {
        let workspace = workspace(vec![
            tls(),
            client(&[
                on(TLS, false, &[]),
                on("rcgen", false, &["aws_lc_rs"]),
                on("ring", true, &[]),
            ]),
            member("gaslightmq_test", &[("fast", &["tokio-rustls?/ring"])], &[]),
        ]);

        assert_eq!(
            in_manifests(&workspace),
            [
                ProviderViolation::InManifest {
                    crate_name: "gaslightmq_control_client".to_owned(),
                    named: "rcgen/aws_lc_rs".to_owned()
                },
                ProviderViolation::InManifest {
                    crate_name: "gaslightmq_control_client".to_owned(),
                    named: "ring".to_owned()
                },
                ProviderViolation::InManifest {
                    crate_name: "gaslightmq_test".to_owned(),
                    named: "tokio-rustls?/ring".to_owned()
                },
            ]
        );
    }

    #[test]
    fn a_dependency_of_the_workspace_that_names_a_provider_fails() {
        let root = "[workspace.dependencies]
# rustls with ring, said in a comment, passes.
rustls = { version = \"0.23\", default-features = false, features = [\"std\", \"tls12\"] }
rcgen = { version = \"0.14\", default-features = false, features = [\"ring\", \"pem\"] }
aws-lc-rs = \"1\"

[profile.release]
ring = true
";

        let lines: Vec<usize> = in_root_manifest(Path::new(MANIFEST), root)
            .iter()
            .map(|violation| match violation {
                ProviderViolation::InRootManifest { line, .. } => *line,
                other => panic!("{other}"),
            })
            .collect();

        assert_eq!(lines, [4, 5]);
    }

    #[test]
    fn a_violation_says_where_and_why() {
        let violation = ProviderViolation::InCode {
            path: PathBuf::from("crates/gmq/src/main.rs"),
            line: 3,
            name: "ring".to_owned(),
        };

        assert_eq!(
            violation.to_string(),
            "crates/gmq/src/main.rs:3: `ring` names a crypto provider, which only `gaslightmq_tls` names"
        );
    }
}
