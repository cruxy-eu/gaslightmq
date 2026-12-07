//! `gmq start` and `gmq run` on a workspace that cannot start: they start nothing, and say why.
//!
//! The files are read before a proxy reaches for its cluster, so these tests need none.

use tokio::process::Command;

/// The binary under test.
const GMQ: &str = env!("CARGO_BIN_EXE_gmq");

/// A cluster that nothing reaches: the proxy never gets that far.
const NO_CLUSTER: &str = "127.0.0.1:9";

#[tokio::test]
async fn a_workspace_whose_files_do_not_read_names_each_of_them_on_a_line_of_its_own() -> anyhow::Result<()> {
    let workspace = tempfile::tempdir()?;
    // A selector with a key that no selector has, and a rule whose trigger fires zero times.
    std::fs::write(
        workspace.path().join("selectors.yaml"),
        "- name: order-producers\n  match:\n    api: Produce\n  colour: red\n",
    )?;
    std::fs::create_dir(workspace.path().join("rules"))?;
    std::fs::write(
        workspace.path().join("rules/orders.yaml"),
        "- name: refuse-orders\n  selector: order-producers\n  action:\n    lie: refusal\n    error: REQUEST_TIMED_OUT\n  trigger:\n    every: 0\n",
    )?;

    let gmq = Command::new(GMQ)
        .args(["start", "--upstream", NO_CLUSTER, "--no-control", "--workspace"])
        .arg(workspace.path())
        .output()
        .await?;

    // A line that says which workspace, and one for each file that does not read, with the path of its key.
    let printed = String::from_utf8(gmq.stderr)?;
    let printed: Vec<&str> = printed.lines().collect();
    assert!(!gmq.status.success());
    assert_eq!(
        printed,
        [
            format!(
                "the files of the workspace in {} do not read:",
                workspace.path().display()
            )
            .as_str(),
            "selectors.yaml: [0].colour: unknown field `colour`, expected one of name, title, include, match at line 4, \
             column 3",
            "rules/orders.yaml: [0].trigger.every: a count is at least one",
        ]
    );
    assert_eq!(gmq.stdout, b"");
    Ok(())
}

/// Writes the files of a workspace: each path below its directory, with its text.
fn workspace(files: &[(&str, &str)]) -> anyhow::Result<tempfile::TempDir> {
    let workspace = tempfile::tempdir()?;
    for (path, text) in files {
        let path = workspace.path().join(path);
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        std::fs::write(path, text)?;
    }
    Ok(workspace)
}

/// A saved environment in front of the cluster that nothing reaches.
const STAGING: (&str, &str) = (
    "environments/staging.yaml",
    "name: staging\nproxy:\n  upstream: { bootstrap: 127.0.0.1:9 }\n  listen: { bootstrap: 127.0.0.1:0, brokers: 127.0.0.1:0, advertise: localhost }\n",
);

/// Another saved environment in front of the cluster that nothing reaches.
const CHECKOUT: (&str, &str) = (
    "environments/checkout.yaml",
    "name: checkout\nproxy:\n  upstream: { bootstrap: 127.0.0.1:9 }\n  listen: { bootstrap: 127.0.0.1:0, brokers: 127.0.0.1:0, advertise: localhost }\n",
);

/// What `gmq` wrote on the standard error, once it ended with a failure and wrote nothing on the standard output.
fn refused(output: &std::process::Output) -> anyhow::Result<String> {
    assert!(!output.status.success());
    assert_eq!(output.stdout, b"");
    Ok(String::from_utf8(output.stderr.clone())?)
}

#[tokio::test]
async fn a_start_with_nothing_to_start_names_the_two_forms_and_the_setting() -> anyhow::Result<()> {
    let workspace = workspace(&[("gaslight.yaml", "# nothing yet\n")])?;

    let gmq = Command::new(GMQ)
        .arg("start")
        .current_dir(workspace.path())
        .output()
        .await?;

    // The process names the directory it runs in as the system names it.
    let directory = workspace.path().canonicalize()?;
    assert_eq!(
        refused(&gmq)?,
        format!(
            "nothing to start: name the saved environments to start, as `gmq start <environment>…`, or what stands \
             behind the proxy, as `gmq start --upstream <cluster>` or `gmq start --simulated`; `environments` of {} \
             names none\n",
            directory.join("gaslight.yaml").display()
        )
    );
    Ok(())
}

#[tokio::test]
async fn a_name_that_no_environment_of_the_workspace_has_starts_nothing() -> anyhow::Result<()> {
    let workspace = workspace(&[STAGING])?;

    let gmq = Command::new(GMQ)
        .args(["start", "staging", "checkout", "--no-control", "--workspace"])
        .arg(workspace.path())
        .output()
        .await?;

    assert_eq!(refused(&gmq)?, "the workspace has no environment named \"checkout\"\n");
    Ok(())
}

#[tokio::test]
async fn an_environment_whose_world_the_workspace_does_not_have_does_not_start() -> anyhow::Result<()> {
    let workspace = workspace(&[(
        "environments/orders-sim.yaml",
        "name: orders-sim\nbroker: { world: orders-world }\nproxy:\n  listen: { bootstrap: 127.0.0.1:0, brokers: 127.0.0.1:0, advertise: localhost }\n",
    )])?;

    let gmq = Command::new(GMQ)
        .args(["start", "orders-sim", "--no-control", "--workspace"])
        .arg(workspace.path())
        .output()
        .await?;

    assert_eq!(
        refused(&gmq)?,
        "environment \"orders-sim\" did not start: the workspace has no world \"orders-world\"\n"
    );
    Ok(())
}

#[tokio::test]
async fn a_gaslight_yaml_that_does_not_read_names_the_key_that_failed() -> anyhow::Result<()> {
    let workspace = workspace(&[STAGING, ("gaslight.yaml", "control:\n  listen: everywhere\n")])?;

    let gmq = Command::new(GMQ)
        .args(["start", "--upstream", NO_CLUSTER, "--no-control", "--workspace"])
        .arg(workspace.path())
        .output()
        .await?;

    let printed = refused(&gmq)?;
    let prefix = format!(
        "the settings of the workspace in {}: gaslight.yaml: control.listen: ",
        workspace.path().display()
    );
    assert!(printed.starts_with(&prefix), "{printed}");
    Ok(())
}

#[tokio::test]
async fn a_run_without_a_name_needs_one_environment_in_gaslight_yaml() -> anyhow::Result<()> {
    let workspace = workspace(&[
        STAGING,
        CHECKOUT,
        ("gaslight.yaml", "environments: [staging, checkout]\n"),
    ])?;

    let gmq = Command::new(GMQ)
        .args(["run", "--scenario", "flaky-orders", "--no-control", "--workspace"])
        .arg(workspace.path())
        .output()
        .await?;

    assert_eq!(
        refused(&gmq)?,
        "gmq run runs one environment, and `environments` of gaslight.yaml names \"staging\", \"checkout\": name \
         the one to run\n"
    );
    Ok(())
}

#[tokio::test]
async fn a_flag_of_one_environment_is_refused_on_a_start_of_several() -> anyhow::Result<()> {
    let workspace = workspace(&[STAGING, CHECKOUT])?;

    let gmq = Command::new(GMQ)
        .args([
            "start",
            "staging",
            "checkout",
            "--advertise",
            "gaslight.local",
            "--no-control",
        ])
        .arg("--workspace")
        .arg(workspace.path())
        .output()
        .await?;

    assert_eq!(
        refused(&gmq)?,
        "--advertise sets something of one environment, and the start has 2: \"staging\", \"checkout\"\n"
    );
    Ok(())
}

#[tokio::test]
async fn a_saved_environment_next_to_an_upstream_starts_nothing() -> anyhow::Result<()> {
    let workspace = workspace(&[STAGING])?;

    let gmq = Command::new(GMQ)
        .args(["start", "staging", "--upstream", NO_CLUSTER, "--workspace"])
        .arg(workspace.path())
        .output()
        .await?;

    let printed = refused(&gmq)?;
    assert!(printed.contains("--upstream"), "{printed}");
    Ok(())
}
