//! The workspace of a test, whose worlds find the files that the worlds of a handed-over directory name.
//!
//! A world names its templates, its schemas and its data files by their paths, and the store of the worlds hands
//! them out. The workspace of a test gets the worlds of a directory as definitions, and its store of the worlds knows
//! nothing of that directory. The context of this module stands in front of the context of the test for that alone:
//! every store is the store of the test, and the store of the worlds hands out the files of the directory too, which
//! the crate read once.

use bytes::Bytes;
use gaslightmq_definition_api::{Store, StoreChangeError, StoreCreateError, StoreReadError, StoreSaveError, WriteBack};
use gaslightmq_virtual_log::FilePath;
use gaslightmq_workspace::{Stores, WorkspaceContext};
use gaslightmq_world::{WorldDefinition, WorldFiles, WorldName, WorldStore};

/// The context of the test, whose store of the worlds hands out the files of the handed-over directory too.
pub(crate) struct WithWorldFiles<C> {
    stores: StoresWithWorldFiles<C>,
}

impl<C: WorkspaceContext> WithWorldFiles<C> {
    /// The context of the test, with the files that the worlds of the handed-over directory name.
    pub(crate) fn new(context: C, files: WorldFiles) -> Self {
        Self {
            stores: StoresWithWorldFiles {
                worlds: WorldsWithFiles { context, files },
            },
        }
    }
}

impl<C: WorkspaceContext> WorkspaceContext for WithWorldFiles<C> {
    type Stores = StoresWithWorldFiles<C>;

    fn stores(&self) -> &Self::Stores {
        &self.stores
    }
}

/// The stores of the context of the test, each as it is, but for the store of the worlds.
pub(crate) struct StoresWithWorldFiles<C> {
    worlds: WorldsWithFiles<C>,
}

impl<C: WorkspaceContext> StoresWithWorldFiles<C> {
    /// The stores of the test.
    fn of_the_test(&self) -> &C::Stores {
        self.worlds.context.stores()
    }
}

impl<C: WorkspaceContext> Stores for StoresWithWorldFiles<C> {
    type Selectors = <C::Stores as Stores>::Selectors;
    type Presets = <C::Stores as Stores>::Presets;
    type Rules = <C::Stores as Stores>::Rules;
    type Scenarios = <C::Stores as Stores>::Scenarios;
    type Layouts = <C::Stores as Stores>::Layouts;
    type Environments = <C::Stores as Stores>::Environments;
    type Worlds = WorldsWithFiles<C>;

    fn selectors(&self) -> &Self::Selectors {
        self.of_the_test().selectors()
    }

    fn presets(&self) -> &Self::Presets {
        self.of_the_test().presets()
    }

    fn rules(&self) -> &Self::Rules {
        self.of_the_test().rules()
    }

    fn scenarios(&self) -> &Self::Scenarios {
        self.of_the_test().scenarios()
    }

    fn layouts(&self) -> &Self::Layouts {
        self.of_the_test().layouts()
    }

    fn environments(&self) -> &Self::Environments {
        self.of_the_test().environments()
    }

    fn worlds(&self) -> &Self::Worlds {
        &self.worlds
    }
}

/// The store of the worlds of the test, which hands out the files of the handed-over directory too.
///
/// It holds the context of the test, so the stores above reach every other store through it.
/// Every method of the store contract is the one of the store of the test: this store keeps no world.
pub(crate) struct WorldsWithFiles<C> {
    context: C,
    files: WorldFiles,
}

impl<C: WorkspaceContext> WorldsWithFiles<C> {
    /// The store of the worlds of the test.
    fn of_the_test(&self) -> &<C::Stores as Stores>::Worlds {
        self.context.stores().worlds()
    }
}

impl<C: WorkspaceContext> Store<WorldDefinition> for WorldsWithFiles<C> {
    async fn list(&self) -> Result<Vec<WorldDefinition>, StoreReadError> {
        self.of_the_test().list().await
    }

    async fn get(&self, name: &WorldName) -> Result<Option<WorldDefinition>, StoreReadError> {
        self.of_the_test().get(name).await
    }

    async fn create(&self, definition: WorldDefinition) -> Result<(), StoreCreateError> {
        self.of_the_test().create(definition).await
    }

    async fn update(&self, definition: WorldDefinition) -> Result<(), StoreChangeError> {
        self.of_the_test().update(definition).await
    }

    async fn delete(&self, name: &WorldName) -> Result<(), StoreChangeError> {
        self.of_the_test().delete(name).await
    }

    async fn would_lose_comment(&self, name: &WorldName) -> Result<bool, StoreReadError> {
        self.of_the_test().would_lose_comment(name).await
    }

    fn read_only(&self) -> bool {
        self.of_the_test().read_only()
    }

    fn write_back(&self) -> WriteBack {
        self.of_the_test().write_back()
    }

    async fn unsaved(&self) -> Vec<WorldName> {
        self.of_the_test().unsaved().await
    }

    async fn check_unsaved(&self) -> Result<(), StoreSaveError> {
        self.of_the_test().check_unsaved().await
    }

    async fn stage_unsaved(&self) -> Result<(), StoreSaveError> {
        self.of_the_test().stage_unsaved().await
    }

    async fn commit_staged(&self) -> Result<(), StoreSaveError> {
        self.of_the_test().commit_staged().await
    }

    async fn drop_staged(&self) {
        self.of_the_test().drop_staged().await;
    }

    async fn read_again(&self) -> Result<Option<Vec<WorldDefinition>>, StoreReadError> {
        self.of_the_test().read_again().await
    }

    async fn take_reading(&self) {
        self.of_the_test().take_reading().await;
    }
}

impl<C: WorkspaceContext> WorldStore for WorldsWithFiles<C> {
    /// The file of the store of the test, or the one of the handed-over directory when that store holds none.
    async fn file(&self, path: &FilePath) -> Result<Option<Bytes>, StoreReadError> {
        match self.of_the_test().file(path).await? {
            Some(bytes) => Ok(Some(bytes)),
            None => Ok(self.files.get(path).cloned()),
        }
    }
}

#[cfg(test)]
mod tests {
    use gaslightmq_workspace::{MemoryContext, MemoryStores};

    use super::*;

    /// The paths that the worlds of a test name a template and a schema by, and what each file holds, in the context
    /// of the test and in the handed-over directory.
    const ORDER_TEMPLATE: &str = "templates/order.json";
    const ORDER_SCHEMA: &str = "schemas/order.avsc";
    const OF_THE_CONTEXT: &str = r#"{"id": "order-{{seq}}"}"#;
    const OF_THE_DIRECTORY: &str = r#"{"id": "order-{{offset}}"}"#;
    const SCHEMA_OF_THE_DIRECTORY: &str = r#"{"type": "record", "name": "Order", "fields": []}"#;

    #[tokio::test]
    async fn the_worlds_find_the_files_of_the_directory_where_the_context_holds_none() {
        let template = FilePath::new(ORDER_TEMPLATE);
        let schema = FilePath::new(ORDER_SCHEMA);
        let of_the_context = WorldFiles::new().with(template.clone(), OF_THE_CONTEXT);
        let of_the_directory = WorldFiles::new()
            .with(template.clone(), OF_THE_DIRECTORY)
            .with(schema.clone(), SCHEMA_OF_THE_DIRECTORY);
        let context = WithWorldFiles::new(
            MemoryContext::over(MemoryStores::holding(of_the_context)),
            of_the_directory,
        );
        let worlds = context.stores().worlds();

        let found_template = worlds.file(&template).await;
        let found_schema = worlds.file(&schema).await;
        let missing = worlds.file(&FilePath::new("data/payments.jsonl")).await;

        // The context of the test holds the template, so its file is the one. The schema is the one of the directory.
        assert_eq!(found_template, Ok(Some(Bytes::from(OF_THE_CONTEXT))));
        assert_eq!(found_schema, Ok(Some(Bytes::from(SCHEMA_OF_THE_DIRECTORY))));
        assert_eq!(missing, Ok(None));
    }

    #[tokio::test]
    async fn a_world_goes_to_the_store_of_the_test() {
        let context = WithWorldFiles::new(MemoryContext::new(), WorldFiles::new());
        let orders_world = WorldDefinition::new("orders-world".parse().expect("a world name"));

        let created = context.stores().worlds().create(orders_world.clone()).await;
        let held = context.stores.worlds.context.stores().worlds().list().await;

        assert_eq!(created, Ok(()));
        assert_eq!(held, Ok(vec![orders_world]));
    }
}
