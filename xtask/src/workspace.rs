//! The crates of the workspace, as `cargo metadata` describes them.

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::process::Command;

use serde::Deserialize;

/// The directory of the workspace's tooling, which is not product code: the checks themselves.
///
/// Its crates need no row in `crates.md`, and they are the one exception to the rule that a directory carries a crate's name.
pub const TOOLING: &str = "xtask";

/// The crates of the workspace, and the workspace crates each one depends on.
pub struct Workspace {
    /// The directory of the workspace's `Cargo.toml`.
    pub root: PathBuf,
    pub members: Vec<Member>,
}

/// One crate of the workspace.
pub struct Member {
    /// The package name: `gaslightmq_field`.
    pub name: String,
    /// The directory of its `Cargo.toml`, relative to the workspace root: `crates/gaslightmq_field`.
    pub dir: PathBuf,
    /// The workspace crates it needs to build, without its dev-dependencies.
    pub dependencies: BTreeSet<String>,
    /// The packages from outside the workspace that it names as a dependency, without its dev-dependencies.
    /// An optional one counts, and so does one for a single target.
    pub outside_dependencies: BTreeSet<String>,
    /// The packages that only its tests, examples and benchmarks need, from the workspace or from outside.
    pub dev_dependencies: BTreeSet<String>,
    /// The Rust edition it builds with: `2024`.
    pub edition: String,
    /// The modules it declares sans-IO in its manifest, each as a path from the crate root: `logic`, `logic::cluster`.
    ///
    /// The manifest lists them as `sans_io_modules` under `[package.metadata.gaslightmq]`.
    pub sans_io_modules: Vec<String>,
    /// Whether it declares itself internal in its manifest: its types stay inside the crates that use it.
    ///
    /// The manifest says `internal = true` under `[package.metadata.gaslightmq]`.
    pub internal: bool,
    /// Whether it declares itself test support in its manifest: only the tests of a crate depend on it.
    ///
    /// The manifest says `test_support = true` under `[package.metadata.gaslightmq]`.
    pub test_support: bool,
    /// Its features, each with what it turns on: `ring = ["gaslightmq_tls?/ring"]`.
    pub features: BTreeMap<String, Vec<String>>,
    /// Every dependency that its manifest names, of every kind and for every target, as cargo resolves it:
    /// one that says `workspace = true` has the default features and the features of the workspace too.
    pub named_dependencies: Vec<NamedDependency>,
}

/// One dependency that a manifest names.
#[derive(Debug, Clone, PartialEq)]
pub struct NamedDependency {
    /// The package: `rustls`.
    pub package: String,
    /// The name that the manifest gives it, by which its `[features]` name it: the package, or the key of a
    /// dependency that says `package = "rustls"`.
    pub key: String,
    /// `None` for a normal dependency, `"dev"` or `"build"` otherwise.
    pub kind: Option<String>,
    /// The target that its table names, as written: `cfg(not(target_arch = "wasm32"))`. `None` for every target.
    pub target: Option<String>,
    /// Whether it turns the default features of the package on.
    pub default_features: bool,
    /// The features of the package that it turns on.
    pub features: Vec<String>,
    /// Whether it is optional: only a feature of the crate brings it in.
    pub optional: bool,
}

impl Member {
    /// Whether the crate is tooling rather than product code.
    pub fn is_tooling(&self) -> bool {
        self.dir.starts_with(TOOLING)
    }
}

impl Workspace {
    /// Asks cargo for the workspace that holds the current directory.
    pub fn load() -> Result<Self, WorkspaceError> {
        // `cargo run` names the cargo that started it, which need not be the one on the `PATH`.
        let cargo = std::env::var_os("CARGO").unwrap_or_else(|| "cargo".into());
        let output = Command::new(cargo)
            .args(["metadata", "--no-deps", "--format-version", "1"])
            .output()
            .map_err(|error| WorkspaceError::CargoDidNotStart {
                reason: error.to_string(),
            })?;
        if !output.status.success() {
            return Err(WorkspaceError::CargoFailed {
                reason: String::from_utf8_lossy(&output.stderr).trim().to_owned(),
            });
        }
        Self::from_metadata(&String::from_utf8_lossy(&output.stdout))
    }

    /// Reads the output of `cargo metadata --no-deps --format-version 1`.
    pub fn from_metadata(json: &str) -> Result<Self, WorkspaceError> {
        let metadata: Metadata = serde_json::from_str(json).map_err(|error| WorkspaceError::Unreadable {
            reason: error.to_string(),
        })?;
        let names: BTreeSet<&str> = metadata.packages.iter().map(|package| package.name.as_str()).collect();
        let members = metadata
            .packages
            .iter()
            .map(|package| {
                let manifest_dir = package.manifest_path.parent().unwrap_or(&package.manifest_path);
                let dir = manifest_dir
                    .strip_prefix(&metadata.workspace_root)
                    .unwrap_or(manifest_dir);
                let (dev, built_with): (Vec<&Dependency>, Vec<&Dependency>) = package
                    .dependencies
                    .iter()
                    .partition(|dependency| dependency.kind.as_deref() == Some("dev"));
                let (dependencies, outside_dependencies) = built_with
                    .into_iter()
                    .map(|dependency| dependency.name.clone())
                    .partition(|name| names.contains(name.as_str()));
                let declared = package
                    .metadata
                    .as_ref()
                    .and_then(|metadata| metadata.gaslightmq.as_ref());
                Member {
                    name: package.name.clone(),
                    dir: dir.to_path_buf(),
                    dependencies,
                    outside_dependencies,
                    dev_dependencies: dev.into_iter().map(|dependency| dependency.name.clone()).collect(),
                    edition: package.edition.clone(),
                    sans_io_modules: declared.map_or_else(Vec::new, |declared| declared.sans_io_modules.clone()),
                    internal: declared.is_some_and(|declared| declared.internal),
                    test_support: declared.is_some_and(|declared| declared.test_support),
                    features: package.features.clone(),
                    named_dependencies: package
                        .dependencies
                        .iter()
                        .map(|dependency| NamedDependency {
                            package: dependency.name.clone(),
                            key: dependency.rename.clone().unwrap_or_else(|| dependency.name.clone()),
                            kind: dependency.kind.clone(),
                            target: dependency.target.clone(),
                            default_features: dependency.uses_default_features,
                            features: dependency.features.clone(),
                            optional: dependency.optional,
                        })
                        .collect(),
                }
            })
            .collect();
        Ok(Workspace {
            root: metadata.workspace_root,
            members,
        })
    }
}

/// What `cargo metadata` prints, as far as the checks read it.
#[derive(Deserialize)]
struct Metadata {
    workspace_root: PathBuf,
    packages: Vec<Package>,
}

#[derive(Deserialize)]
struct Package {
    name: String,
    manifest_path: PathBuf,
    edition: String,
    dependencies: Vec<Dependency>,
    #[serde(default)]
    features: BTreeMap<String, Vec<String>>,
    /// The `[package.metadata]` table of the manifest, which cargo leaves to tools.
    metadata: Option<PackageMetadata>,
}

/// The tables of `[package.metadata]`, of which the checks read their own.
#[derive(Deserialize)]
struct PackageMetadata {
    gaslightmq: Option<Declared>,
}

/// What a crate declares to the checks, under `[package.metadata.gaslightmq]`.
/// A key that the checks do not know is a slip, and fails, so that a declaration never goes unread.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Declared {
    #[serde(default)]
    sans_io_modules: Vec<String>,
    #[serde(default)]
    internal: bool,
    #[serde(default)]
    test_support: bool,
}

#[derive(Deserialize)]
struct Dependency {
    name: String,
    /// The key of the dependency in the manifest, when it is not the name of the package.
    #[serde(default)]
    rename: Option<String>,
    /// `None` for a normal dependency, `"dev"` or `"build"` otherwise.
    kind: Option<String>,
    /// The target of the table that names it, if the table names one.
    #[serde(default)]
    target: Option<String>,
    #[serde(default = "on")]
    uses_default_features: bool,
    #[serde(default)]
    features: Vec<String>,
    #[serde(default)]
    optional: bool,
}

/// What cargo means when it says nothing of the default features of a dependency: they are on.
fn on() -> bool {
    true
}

/// Why the checks could not learn what the workspace holds.
#[derive(Debug, thiserror::Error)]
pub enum WorkspaceError {
    #[error("`cargo metadata` did not start: {reason}")]
    CargoDidNotStart { reason: String },
    #[error("`cargo metadata` failed: {reason}")]
    CargoFailed { reason: String },
    #[error("`cargo metadata` printed what the checks cannot read: {reason}")]
    Unreadable { reason: String },
}

#[cfg(test)]
impl Member {
    /// A crate in `crates/<name>` that depends on nothing and declares nothing, for the tests of the checks.
    pub fn alone(name: &str) -> Member {
        Member {
            name: name.to_owned(),
            dir: PathBuf::from("crates").join(name),
            dependencies: BTreeSet::new(),
            outside_dependencies: BTreeSet::new(),
            dev_dependencies: BTreeSet::new(),
            edition: "2024".to_owned(),
            sans_io_modules: Vec::new(),
            internal: false,
            test_support: false,
            features: BTreeMap::new(),
            named_dependencies: Vec::new(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const METADATA: &str = r#"{
        "workspace_root": "/repo",
        "packages": [
            {
                "name": "gaslightmq_kernel",
                "manifest_path": "/repo/crates/gaslightmq_kernel/Cargo.toml",
                "edition": "2024",
                "metadata": null,
                "dependencies": [
                    { "name": "serde", "kind": null },
                    { "name": "serde_json", "kind": "dev" }
                ]
            },
            {
                "name": "gaslightmq_field",
                "manifest_path": "/repo/crates/gaslightmq_field/Cargo.toml",
                "edition": "2021",
                "metadata": { "gaslightmq": { "sans_io_modules": ["logic", "logic::cluster"] }, "docs": { "rs": {} } },
                "dependencies": [
                    { "name": "gaslightmq_kernel", "kind": null },
                    { "name": "gaslightmq_clock", "kind": "build" },
                    { "name": "gaslightmq_selector", "kind": "dev" },
                    { "name": "serde", "kind": null },
                    {
                        "name": "rustls",
                        "rename": "tls_lib",
                        "kind": null,
                        "target": "cfg(unix)",
                        "uses_default_features": false,
                        "features": ["std"],
                        "optional": true
                    }
                ],
                "features": { "default": ["secure"], "secure": ["dep:tls_lib", "tls_lib/tls12"] }
            },
            {
                "name": "gaslightmq_clock",
                "manifest_path": "/repo/crates/gaslightmq_clock/Cargo.toml",
                "edition": "2024",
                "metadata": { "gaslightmq": { "internal": true } },
                "dependencies": []
            },
            {
                "name": "gaslightmq_selector",
                "manifest_path": "/repo/crates/gaslightmq_selector/Cargo.toml",
                "edition": "2024",
                "dependencies": []
            },
            {
                "name": "gaslightmq_selector_conformance",
                "manifest_path": "/repo/crates/gaslightmq_selector/conformance/Cargo.toml",
                "edition": "2024",
                "metadata": { "gaslightmq": { "test_support": true } },
                "dependencies": [
                    { "name": "gaslightmq_selector", "kind": null }
                ]
            }
        ]
    }"#;

    #[test]
    fn a_member_lives_in_a_directory_relative_to_the_root() {
        let workspace = Workspace::from_metadata(METADATA).unwrap();

        assert_eq!(workspace.root, PathBuf::from("/repo"));
        assert_eq!(workspace.members[1].dir, PathBuf::from("crates/gaslightmq_field"));
        assert_eq!(
            workspace.members[4].dir,
            PathBuf::from("crates/gaslightmq_selector/conformance")
        );
    }

    #[test]
    fn a_member_depends_on_the_workspace_crates_it_builds_with() {
        let workspace = Workspace::from_metadata(METADATA).unwrap();

        let field = &workspace.members[1];
        assert_eq!(field.name, "gaslightmq_field");
        assert_eq!(
            field.dependencies,
            BTreeSet::from(["gaslightmq_clock".to_owned(), "gaslightmq_kernel".to_owned()])
        );
    }

    #[test]
    fn a_member_names_the_packages_from_outside_the_workspace_it_builds_with() {
        let workspace = Workspace::from_metadata(METADATA).unwrap();

        let kernel = &workspace.members[0];
        assert_eq!(kernel.outside_dependencies, BTreeSet::from(["serde".to_owned()]));
    }

    #[test]
    fn a_member_names_the_packages_that_only_its_tests_need() {
        let workspace = Workspace::from_metadata(METADATA).unwrap();

        assert_eq!(
            workspace.members[0].dev_dependencies,
            BTreeSet::from(["serde_json".to_owned()])
        );
        assert_eq!(
            workspace.members[1].dev_dependencies,
            BTreeSet::from(["gaslightmq_selector".to_owned()])
        );
    }

    #[test]
    fn a_member_has_an_edition() {
        let workspace = Workspace::from_metadata(METADATA).unwrap();

        assert_eq!(workspace.members[0].edition, "2024");
        assert_eq!(workspace.members[1].edition, "2021");
    }

    #[test]
    fn a_member_declares_its_sans_io_modules_in_its_manifest() {
        let workspace = Workspace::from_metadata(METADATA).unwrap();

        assert_eq!(workspace.members[0].sans_io_modules, [""; 0]);
        assert_eq!(workspace.members[1].sans_io_modules, ["logic", "logic::cluster"]);
    }

    #[test]
    fn a_member_declares_in_its_manifest_that_it_is_internal() {
        let workspace = Workspace::from_metadata(METADATA).unwrap();

        let internal: Vec<bool> = workspace.members.iter().map(|member| member.internal).collect();
        assert_eq!(internal, [false, false, true, false, false]);
    }

    #[test]
    fn a_member_declares_in_its_manifest_that_it_is_test_support() {
        let workspace = Workspace::from_metadata(METADATA).unwrap();

        let test_support: Vec<bool> = workspace.members.iter().map(|member| member.test_support).collect();
        assert_eq!(test_support, [false, false, false, false, true]);
    }

    #[test]
    fn a_member_has_its_features() {
        let workspace = Workspace::from_metadata(METADATA).unwrap();

        let field = &workspace.members[1];
        assert_eq!(
            field.features,
            BTreeMap::from([
                ("default".to_owned(), vec!["secure".to_owned()]),
                (
                    "secure".to_owned(),
                    vec!["dep:tls_lib".to_owned(), "tls_lib/tls12".to_owned()]
                ),
            ])
        );
        assert_eq!(workspace.members[0].features, BTreeMap::new());
    }

    #[test]
    fn a_member_names_each_dependency_with_its_key_target_and_features() {
        let workspace = Workspace::from_metadata(METADATA).unwrap();

        let field = &workspace.members[1];
        assert_eq!(
            field.named_dependencies.last(),
            Some(&NamedDependency {
                package: "rustls".to_owned(),
                key: "tls_lib".to_owned(),
                kind: None,
                target: Some("cfg(unix)".to_owned()),
                default_features: false,
                features: vec!["std".to_owned()],
                optional: true,
            })
        );
    }

    #[test]
    fn a_dependency_that_says_nothing_has_its_package_as_key_and_its_defaults_on() {
        let workspace = Workspace::from_metadata(METADATA).unwrap();

        let kernel = &workspace.members[0];
        assert_eq!(
            kernel.named_dependencies[0],
            NamedDependency {
                package: "serde".to_owned(),
                key: "serde".to_owned(),
                kind: None,
                target: None,
                default_features: true,
                features: Vec::new(),
                optional: false,
            }
        );
        assert_eq!(kernel.named_dependencies[1].kind.as_deref(), Some("dev"));
    }

    #[test]
    fn a_declaration_that_the_checks_do_not_know_is_unreadable() {
        let json = METADATA.replace("sans_io_modules", "sans_io_module");

        let error = Workspace::from_metadata(&json).err().unwrap();

        assert!(matches!(error, WorkspaceError::Unreadable { .. }));
    }

    #[test]
    fn json_without_packages_is_unreadable() {
        let error = Workspace::from_metadata(r#"{ "workspace_root": "/repo" }"#)
            .err()
            .unwrap();

        assert!(matches!(error, WorkspaceError::Unreadable { .. }));
    }
}
