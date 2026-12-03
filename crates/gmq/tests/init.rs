//! `gmq init` creates the layout of a workspace, and refuses a directory that is a workspace already.

use std::path::Path;

use tokio::process::Command;

/// The binary under test.
const GMQ: &str = env!("CARGO_BIN_EXE_gmq");

#[tokio::test]
async fn init_creates_the_layout_of_a_workspace_that_a_start_reads() -> anyhow::Result<()> {
    let parent = tempfile::tempdir()?;
    let workspace = parent.path().join("gaslight");

    let gmq = Command::new(GMQ).arg("init").arg(&workspace).output().await?;

    assert!(gmq.status.success(), "{}", String::from_utf8_lossy(&gmq.stderr));
    let printed = String::from_utf8(gmq.stdout)?;
    let created: Vec<String> = [
        "environments",
        "rules",
        "scenarios",
        "layouts",
        "worlds",
        ".gitignore",
        "gaslight.yaml",
    ]
    .iter()
    .map(|below| format!("created {}", workspace.join(below).display()))
    .collect();
    assert_eq!(printed.lines().collect::<Vec<_>>(), created);
    assert_eq!(
        std::fs::read_to_string(workspace.join(".gitignore"))?,
        "/secrets/\n/recordings/\n/.gaslight/\n"
    );
    // The workspace holds no definition yet, so a start of it has nothing to start, and says which setting could
    // have named something.
    let start = Command::new(GMQ).arg("start").current_dir(&workspace).output().await?;
    assert!(!start.status.success());
    let refused = String::from_utf8(start.stderr)?;
    assert!(refused.starts_with("nothing to start: "), "{refused}");
    Ok(())
}

#[tokio::test]
async fn init_in_the_directory_it_runs_in_refuses_a_workspace() -> anyhow::Result<()> {
    let workspace = tempfile::tempdir()?;
    let settings = workspace.path().join("gaslight.yaml");
    std::fs::write(&settings, "seed: 1337\n")?;

    let gmq = Command::new(GMQ)
        .arg("init")
        .current_dir(workspace.path())
        .output()
        .await?;

    assert!(!gmq.status.success());
    assert_eq!(gmq.stdout, b"");
    assert_eq!(
        String::from_utf8(gmq.stderr)?,
        ". holds a gaslight.yaml already: it is a workspace\n"
    );
    assert_eq!(std::fs::read_to_string(&settings)?, "seed: 1337\n");
    assert!(!Path::new(workspace.path()).join("rules").exists());
    Ok(())
}
