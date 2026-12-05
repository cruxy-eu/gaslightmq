//! The worlds of a workspace in its files, and the templates, the schemas and the data files that they name.

use std::fs;
use std::path::{Path, PathBuf};

use gaslightmq_definition_api::prelude::*;
use gaslightmq_virtual_log::FilePath;
use gaslightmq_workspace::prelude::*;
use gaslightmq_workspace_fs::prelude::*;
use gaslightmq_world::prelude::*;

/// The examples of the repository, each a workspace of its own.
const EXAMPLES: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../examples");

/// The directory that example 11 keeps its workspace in, next to the files that deploy it.
const NESTED_WORKSPACE: &str = "gaslight";

/// The directory of the workspace of every example, in the order of their names.
fn example_workspaces() -> anyhow::Result<Vec<PathBuf>> {
    let mut examples: Vec<PathBuf> = fs::read_dir(EXAMPLES)?
        .map(|entry| entry.map(|entry| entry.path()))
        .collect::<Result<_, _>>()?;
    examples.retain(|path| path.is_dir());
    examples.sort();
    Ok(examples
        .into_iter()
        .map(|example| {
            let nested = example.join(NESTED_WORKSPACE);
            if nested.is_dir() { nested } else { example }
        })
        .collect())
}

#[tokio::test(flavor = "multi_thread")]
async fn every_world_of_the_examples_reads_with_its_files_into_the_start_of_a_world() -> anyhow::Result<()> {
    let mut worlds = Vec::new();
    for directory in example_workspaces()? {
        let stores = FileStores::open(&directory, Access::ReadOnly).await?;
        for world in stores.worlds().list().await? {
            let files = stores.worlds().files_of(&world).await?;
            let read = world
                .read(&files)
                .map_err(|error| anyhow::anyhow!("{}: {error}", directory.display()))?;
            assert!(!read.start().topics.is_empty(), "{}", directory.display());
            worlds.push(world.name().to_string());
        }
    }

    // Every example with a broker has its world: 01 to 08, 10 and 11.
    assert_eq!(worlds.len(), 10, "{worlds:?}");
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn the_store_hands_out_the_files_that_the_world_of_example_11_names() -> anyhow::Result<()> {
    let directory = Path::new(EXAMPLES)
        .join("11-complete-orders-setup")
        .join(NESTED_WORKSPACE);
    let stores = FileStores::open(&directory, Access::ReadOnly).await?;
    let world = stores
        .worlds()
        .get(&"orders-world".parse()?)
        .await?
        .expect("example 11 has the world orders-world");

    let files = stores.worlds().files_of(&world).await?;

    let paths: Vec<&str> = files.iter().map(|(path, _)| path.as_str()).collect();
    assert_eq!(
        paths,
        ["data/payments.jsonl", "schemas/order.avsc", "templates/order.json"]
    );
    assert_eq!(
        files
            .get(&FilePath::new("templates/order.json"))
            .map(|bytes| bytes.to_vec()),
        Some(fs::read(directory.join("templates/order.json"))?)
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_world_file_that_does_not_read_names_itself_and_the_key_that_failed() -> anyhow::Result<()> {
    let workspace = tempfile::tempdir()?;
    fs::create_dir(workspace.path().join("worlds"))?;
    fs::write(
        workspace.path().join("worlds").join("orders-world.yaml"),
        "\
name: orders-world
topics:
  - name: orders
    configs:
      cleanup.policy: compact
      retention.minutes: 10
",
    )?;

    let error = FileStores::open(workspace.path(), Access::ReadWrite)
        .await
        .expect_err("Kafka knows no `retention.minutes`");

    assert_eq!(
        error.errors,
        [FileError {
            file: Path::new("worlds").join("orders-world.yaml"),
            reason: "topics[0].configs: Unknown topic config name: retention.minutes".to_owned(),
        }]
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_path_that_leaves_the_workspace_names_no_file_of_it() -> anyhow::Result<()> {
    let workspaces = tempfile::tempdir()?;
    let workspace = workspaces.path().join("gaslight");
    fs::create_dir(&workspace)?;
    fs::write(workspaces.path().join("secret.txt"), "not of the workspace")?;
    fs::write(workspace.join("inside.json"), "{}")?;
    let stores = FileStores::open(&workspace, Access::ReadOnly).await?;

    assert_eq!(stores.worlds().file(&FilePath::new("../secret.txt")).await?, None);
    let absolute = workspaces.path().join("secret.txt");
    assert_eq!(
        stores.worlds().file(&FilePath::new(absolute.to_string_lossy())).await?,
        None
    );
    assert!(stores.worlds().file(&FilePath::new("./inside.json")).await?.is_some());
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_world_that_the_store_writes_keeps_the_number_text_of_its_template() -> anyhow::Result<()> {
    let workspace = tempfile::tempdir()?;
    fs::create_dir(workspace.path().join("worlds"))?;
    let text = "\
name: orders-world
topics:
  - name: orders
    records:
      template:
        amount: 5.00
      existing: 10
";
    fs::write(workspace.path().join("worlds").join("orders-world.yaml"), text)?;
    let stores = FileStores::open(workspace.path(), Access::ReadWrite).await?;
    let name: WorldName = "orders-world".parse()?;
    let world = stores.worlds().get(&name).await?.expect("the world");

    // A title changes the file, and the template keeps its text through the write and the next reading.
    stores
        .worlds()
        .update(world.clone().with_title("The orders".parse()?))
        .await?;
    let reopened = FileStores::open(workspace.path(), Access::ReadOnly).await?;
    let read = reopened.worlds().get(&name).await?.expect("the world");

    let written = fs::read_to_string(workspace.path().join("worlds").join("orders-world.yaml"))?;
    assert!(written.contains("5.00"), "{written}");
    assert_eq!(read, world.with_title("The orders".parse()?));
    Ok(())
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn a_symbolic_link_that_leads_out_of_the_workspace_names_no_file_of_it() -> anyhow::Result<()> {
    let workspaces = tempfile::tempdir()?;
    let workspace = workspaces.path().join("gaslight");
    fs::create_dir_all(workspace.join("templates"))?;
    fs::write(workspaces.path().join("secret.txt"), "not of the workspace")?;
    fs::write(workspace.join("templates").join("order.json"), "{}")?;
    // A link to a file outside, a link to a directory outside, and a link that stays inside.
    std::os::unix::fs::symlink(
        workspaces.path().join("secret.txt"),
        workspace.join("templates").join("secret.json"),
    )?;
    std::os::unix::fs::symlink(workspaces.path(), workspace.join("outside"))?;
    std::os::unix::fs::symlink(
        workspace.join("templates").join("order.json"),
        workspace.join("order.json"),
    )?;
    let stores = FileStores::open(&workspace, Access::ReadOnly).await?;

    assert_eq!(
        stores.worlds().file(&FilePath::new("templates/secret.json")).await?,
        None
    );
    assert_eq!(stores.worlds().file(&FilePath::new("outside/secret.txt")).await?, None);
    assert_eq!(
        stores
            .worlds()
            .file(&FilePath::new("order.json"))
            .await?
            .map(|bytes| bytes.to_vec()),
        Some(b"{}".to_vec())
    );
    Ok(())
}
