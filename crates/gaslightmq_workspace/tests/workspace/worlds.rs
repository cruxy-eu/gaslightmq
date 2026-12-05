//! The worlds of a workspace: an environment names its world, a world that an environment names stays, and a world
//! reads with the files that it names.

use futures::executor::block_on;
use gaslightmq_definition_api::prelude::*;
use gaslightmq_virtual_log::{FilePath, Records, Source, TemplateSource, VirtualRecords};
use gaslightmq_workspace::prelude::*;
use gaslightmq_world::prelude::*;

use crate::support::OrderDesk;

/// The world `orders-sim`, whose template is the file `templates/order.json`.
fn world_of_a_template_file() -> WorldDefinition {
    let records = VirtualRecords::new(1000, None)
        .unwrap()
        .with_template(TemplateSource::File(FilePath::new("templates/order.json")));
    WorldDefinition::new("orders-sim".parse().unwrap()).with_topic(
        TopicDefinition::new("orders".parse().unwrap()).with_records(Records::new(Source::Virtual(records)).unwrap()),
    )
}

#[test]
fn an_environment_names_a_world_that_exists() -> anyhow::Result<()> {
    let mut workspace = Workspace::new(MemoryContext::new());

    block_on(async {
        let error = workspace.create(OrderDesk::environment()).await.unwrap_err();
        assert_eq!(
            error.to_string(),
            "environment \"orders-sim\" does not fit the workspace: \
             environment \"orders-sim\" refers to world \"orders-sim\", which does not exist"
        );

        workspace.create(OrderDesk::world()).await?;
        workspace.create(OrderDesk::environment()).await?;
        assert_eq!(workspace.validate().await, Ok(()));
        Ok(())
    })
}

#[test]
fn a_world_that_an_environment_names_is_not_deleted() -> anyhow::Result<()> {
    let mut workspace = Workspace::new(MemoryContext::new());

    block_on(async {
        workspace.create(OrderDesk::world()).await?;
        workspace.create(OrderDesk::environment()).await?;

        let error = workspace
            .delete(OrderDesk::world().name().clone(), None)
            .await
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            "world \"orders-sim\" is used by environment \"orders-sim\""
        );

        workspace.delete(OrderDesk::environment().name().clone(), None).await?;
        workspace.delete(OrderDesk::world().name().clone(), None).await?;
        assert_eq!(workspace.stores().worlds().list().await?, []);
        Ok(())
    })
}

#[test]
fn a_world_is_created_only_when_it_reads_with_the_files_that_it_names() -> anyhow::Result<()> {
    let files = WorldFiles::new().with(FilePath::new("templates/order.json"), r#"{"id": "order-{{seq}}"}"#);
    let mut without = Workspace::new(MemoryContext::new());
    let mut with = Workspace::new(MemoryContext::over(MemoryStores::holding(files)));

    block_on(async {
        let error = without.create(world_of_a_template_file()).await.unwrap_err();
        assert_eq!(
            error.to_string(),
            "world \"orders-sim\" does not fit the workspace: world \"orders-sim\": the world does not read: \
             topics[0].records.template: the file `templates/order.json` is not in the workspace"
        );
        assert_eq!(without.stores().worlds().list().await?, []);

        with.create(world_of_a_template_file()).await?;
        assert_eq!(with.validate().await, Ok(()));
        Ok(())
    })
}

#[test]
fn a_world_that_does_not_read_is_invalid_and_holds_up_no_other_change() -> anyhow::Result<()> {
    let mut workspace = Workspace::new(MemoryContext::new());

    block_on(async {
        // Someone wrote a world whose template is not in the workspace.
        workspace.stores().worlds().create(world_of_a_template_file()).await?;

        let error = workspace.validate().await.unwrap_err();
        assert!(
            matches!(&error, ValidationError::Invalid { errors } if matches!(
                errors.as_slice(),
                [WorkspaceError::UnreadableWorld { world, .. }] if world.as_str() == "orders-sim"
            )),
            "{error}"
        );

        // A change of another definition does not read the worlds.
        workspace.create(OrderDesk::environment()).await?;
        // An update of the world reads it again.
        let updated = world_of_a_template_file().with_title("Orders".parse()?);
        let refused = workspace.update(updated, None).await.unwrap_err();
        assert!(matches!(refused, UpdateError::DoesNotFit { .. }), "{refused}");
        Ok(())
    })
}

#[test]
fn a_reload_reads_every_world_with_its_files() -> anyhow::Result<()> {
    let mut workspace = Workspace::new(MemoryContext::new());

    block_on(async {
        workspace.stores().worlds().create(world_of_a_template_file()).await?;

        let error = workspace.reload().await.unwrap_err();
        assert!(
            matches!(&error, ReloadError::Invalid { errors } if matches!(
                errors.as_slice(),
                [WorkspaceError::UnreadableWorld { .. }]
            )),
            "{error}"
        );
        Ok(())
    })
}
