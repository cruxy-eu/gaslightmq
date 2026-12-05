//! Where worlds are kept: the store of the worlds, which also hands out the files that a world names.

use bytes::Bytes;
use gaslightmq_definition_api::{Definition, Store, StoreReadError};
use gaslightmq_virtual_log::FilePath;

use crate::{WorldDefinition, WorldFiles, WorldName};

/// A world is a definition: a store holds it under its [`WorldName`].
impl Definition for WorldDefinition {
    type Name = WorldName;

    const LABEL: &'static str = "world";

    fn name(&self) -> &WorldName {
        WorldDefinition::name(self)
    }
}

/// What keeps the worlds: the files of a workspace, memory, or anything else.
///
/// A store of worlds keeps the [store contract](Store), and it hands out one thing more: the bytes of a file that
/// a world names, a template, a schema or a data file, by the path that the world names it with.
///
/// - **A store holds the files next to the worlds.**
///   A store of files reads one below the directory of the workspace, and a store in memory holds the files that
///   it was handed.
/// - **A store checks nothing in a file.**
///   [Reading a world](WorldDefinition::read) with its files checks them.
/// - **A store never writes a file that a world names.**
///   People write templates, schemas and data files. A create, an update or a delete of a world leaves every
///   file as it is.
///
/// [`files_of`](WorldStore::files_of) gathers the files of one world, over [`file`](WorldStore::file).
///
/// ```
/// use gaslightmq_definition_api::prelude::*;
/// use gaslightmq_world::prelude::*;
///
/// /// The world of that name, read with its files, or `None` when the store holds no such world.
/// async fn read(worlds: &impl WorldStore, name: &WorldName) -> Result<Option<String>, StoreReadError> {
///     let Some(world) = worlds.get(name).await? else { return Ok(None) };
///     let files = worlds.files_of(&world).await?;
///     Ok(Some(match world.read(&files) {
///         Ok(read) => format!("{} topics", read.start().topics.len()),
///         Err(error) => error.to_string(),
///     }))
/// }
/// ```
pub trait WorldStore: Store<WorldDefinition> {
    /// The bytes of the file of that path, relative to the directory of the workspace, or `None` when the store
    /// holds no such file.
    ///
    /// # Errors
    ///
    /// [`StoreReadError`] when the store could not look.
    fn file(&self, path: &FilePath) -> impl Future<Output = Result<Option<Bytes>, StoreReadError>> + Send;

    /// The files that the world names and the store holds: [`file`](WorldStore::file) of every path of
    /// [`WorldDefinition::files`].
    ///
    /// A file that the store does not hold is not among them, and reading the world says so, with the key that
    /// names it.
    ///
    /// # Errors
    ///
    /// [`StoreReadError`] when the store could not look for one of them.
    fn files_of(&self, world: &WorldDefinition) -> impl Future<Output = Result<WorldFiles, StoreReadError>> + Send {
        async move {
            let mut files = WorldFiles::new();
            for path in world.files() {
                if let Some(bytes) = self.file(&path).await? {
                    files.insert(path, bytes);
                }
            }
            Ok(files)
        }
    }
}

#[cfg(feature = "memory")]
pub use memory::MemoryWorldStore;

#[cfg(feature = "memory")]
mod memory {
    use bytes::Bytes;
    use gaslightmq_definition_api::{Store, StoreChangeError, StoreCreateError, StoreReadError};
    use gaslightmq_definition_memory::MemoryStore;
    use gaslightmq_virtual_log::FilePath;

    use super::WorldStore;
    use crate::{WorldDefinition, WorldFiles, WorldName};

    /// The worlds, kept in memory, with the files that the store was handed.
    ///
    /// It keeps the worlds as [`MemoryStore`] keeps any definition, and the files as it got them:
    /// nothing changes a file, and a world names them by their paths.
    /// A test that writes its templates and its schemas inside its worlds hands it no file.
    ///
    /// ```
    /// use futures::executor::block_on;
    /// use gaslightmq_definition_api::prelude::*;
    /// use gaslightmq_virtual_log::FilePath;
    /// use gaslightmq_world::prelude::*;
    ///
    /// let order = FilePath::new("templates/order.json");
    /// let worlds = MemoryWorldStore::holding(WorldFiles::new().with(order.clone(), r#"{"id": "order-{{seq}}"}"#));
    ///
    /// block_on(worlds.create(WorldDefinition::new("orders-world".parse().expect("a world name"))))?;
    /// assert_eq!(block_on(worlds.file(&order)).expect("memory reads").map(|bytes| bytes.len()), Some(23));
    /// # Ok::<(), StoreCreateError>(())
    /// ```
    #[derive(Debug, Default)]
    pub struct MemoryWorldStore {
        worlds: MemoryStore<WorldDefinition>,
        files: WorldFiles,
    }

    impl MemoryWorldStore {
        /// A store that holds no world and no file.
        pub fn new() -> Self {
            Self::default()
        }

        /// A store that holds no world, and these files.
        pub fn holding(files: WorldFiles) -> Self {
            Self {
                worlds: MemoryStore::new(),
                files,
            }
        }
    }

    impl Store<WorldDefinition> for MemoryWorldStore {
        async fn list(&self) -> Result<Vec<WorldDefinition>, StoreReadError> {
            self.worlds.list().await
        }

        async fn get(&self, name: &WorldName) -> Result<Option<WorldDefinition>, StoreReadError> {
            self.worlds.get(name).await
        }

        async fn create(&self, definition: WorldDefinition) -> Result<(), StoreCreateError> {
            self.worlds.create(definition).await
        }

        async fn update(&self, definition: WorldDefinition) -> Result<(), StoreChangeError> {
            self.worlds.update(definition).await
        }

        async fn delete(&self, name: &WorldName) -> Result<(), StoreChangeError> {
            self.worlds.delete(name).await
        }
    }

    #[expect(
        clippy::unused_async_trait_impl,
        reason = "the contract is async, and a store in memory has nothing to wait for"
    )]
    impl WorldStore for MemoryWorldStore {
        async fn file(&self, path: &FilePath) -> Result<Option<Bytes>, StoreReadError> {
            Ok(self.files.get(path).cloned())
        }
    }
}
