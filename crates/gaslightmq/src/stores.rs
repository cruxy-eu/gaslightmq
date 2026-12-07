//! The stores of the workspace of a process: the files of a directory, or memory.

use std::marker::PhantomData;
use std::sync::Arc;

use bytes::Bytes;
use gaslightmq_control_api::environment::{Environment, EnvironmentStore};
use gaslightmq_control_api::rule::{Preset, PresetStore, Rule, RuleStore};
use gaslightmq_control_api::scenario::{Scenario, ScenarioStore};
use gaslightmq_control_api::selector::{Selector, SelectorStore};
use gaslightmq_control_api::surface::{LayoutStore, PadLayout};
use gaslightmq_definition_api::{
    Definition, Store, StoreChangeError, StoreCreateError, StoreReadError, StoreSaveError, WriteBack,
};
use gaslightmq_virtual_log::FilePath;
use gaslightmq_workspace::{MemoryStores, Stores, WorkspaceContext};
use gaslightmq_workspace_fs::FileStores;
use gaslightmq_world::{WorldDefinition, WorldStore};

/// The stores of the workspace of a process, one for each kind of definition: the files of a directory, or memory.
///
/// A [`Proxy`](crate::Proxy), a [`Broker`](crate::Broker) and a [`Host`](crate::Host) hold their workspace over
/// these stores, whichever the program picked, so the host that each hands out is one type:
/// `gaslightmq::host::Host<WorkspaceStores>`.
/// A process that names the [files of a workspace](crate::WorkspaceFiles) keeps its definitions there, and one that
/// names none keeps them in memory, where they go with the process.
///
/// The stores are the context of their workspace too: a workspace is handed nothing else.
///
/// ```no_run
/// use gaslightmq::definition_api::Store;
/// use gaslightmq::workspace::Stores;
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> Result<(), gaslightmq::HostStartError> {
/// let host = gaslightmq::Host::in_workspace("gaslight")
///     .await
///     .expect("the settings of the workspace read")
///     .start()
///     .await?;
///
/// // The environments that the files of the workspace describe.
/// let workspace = host.host().workspace().await;
/// let saved = workspace.stores().environments().list().await.expect("the files were read at the start");
/// # let _ = saved;
/// # Ok(())
/// # }
/// ```
#[derive(Debug)]
pub struct WorkspaceStores {
    selectors: DefinitionStore<Selector>,
    presets: DefinitionStore<Preset>,
    rules: DefinitionStore<Rule>,
    scenarios: DefinitionStore<Scenario>,
    layouts: DefinitionStore<PadLayout>,
    environments: DefinitionStore<Environment>,
    worlds: DefinitionStore<WorldDefinition>,
}

impl WorkspaceStores {
    /// The stores in the files of a workspace, which were opened.
    pub(crate) fn in_files(files: FileStores) -> Self {
        Self::holding(Held::Files(files))
    }

    /// Stores in memory, which hold nothing.
    pub(crate) fn in_memory() -> Self {
        Self::holding(Held::Memory(Box::default()))
    }

    fn holding(held: Held) -> Self {
        let held = Arc::new(held);
        Self {
            selectors: DefinitionStore::of(&held),
            presets: DefinitionStore::of(&held),
            rules: DefinitionStore::of(&held),
            scenarios: DefinitionStore::of(&held),
            layouts: DefinitionStore::of(&held),
            environments: DefinitionStore::of(&held),
            worlds: DefinitionStore::of(&held),
        }
    }
}

impl Stores for WorkspaceStores {
    type Selectors = DefinitionStore<Selector>;
    type Presets = DefinitionStore<Preset>;
    type Rules = DefinitionStore<Rule>;
    type Scenarios = DefinitionStore<Scenario>;
    type Layouts = DefinitionStore<PadLayout>;
    type Environments = DefinitionStore<Environment>;
    type Worlds = DefinitionStore<WorldDefinition>;

    fn selectors(&self) -> &DefinitionStore<Selector> {
        &self.selectors
    }

    fn presets(&self) -> &DefinitionStore<Preset> {
        &self.presets
    }

    fn rules(&self) -> &DefinitionStore<Rule> {
        &self.rules
    }

    fn scenarios(&self) -> &DefinitionStore<Scenario> {
        &self.scenarios
    }

    fn layouts(&self) -> &DefinitionStore<PadLayout> {
        &self.layouts
    }

    fn environments(&self) -> &DefinitionStore<Environment> {
        &self.environments
    }

    fn worlds(&self) -> &DefinitionStore<WorldDefinition> {
        &self.worlds
    }
}

impl WorkspaceContext for WorkspaceStores {
    type Stores = Self;

    fn stores(&self) -> &Self {
        self
    }
}

/// What holds the definitions of a process.
#[derive(Debug)]
enum Held {
    Files(FileStores),
    Memory(Box<MemoryStores>),
}

/// The store of one kind of definition of the workspace of a process: in the files of a directory, or in memory.
///
/// It keeps the store contract as the store behind it does: a store of files checks a file before it writes it and
/// reads it again on a reload, and a store in memory has nothing to read again.
/// [`WorkspaceStores`] hands out one for each kind.
///
/// ```
/// use gaslightmq::definition_api::{Store, StoreReadError};
/// use gaslightmq::rule::{Rule, RuleName};
/// use gaslightmq::DefinitionStore;
///
/// /// The names of the rules of a workspace, whether its files hold them or memory does.
/// async fn rule_names(rules: &DefinitionStore<Rule>) -> Result<Vec<RuleName>, StoreReadError> {
///     let rules = rules.list().await?;
///     Ok(rules.iter().map(|rule| rule.name().clone()).collect())
/// }
/// ```
pub struct DefinitionStore<D> {
    held: Arc<Held>,
    kind: PhantomData<fn() -> D>,
}

impl<D> DefinitionStore<D> {
    fn of(held: &Arc<Held>) -> Self {
        Self {
            held: Arc::clone(held),
            kind: PhantomData,
        }
    }
}

impl<D> std::fmt::Debug for DefinitionStore<D> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let held = match &*self.held {
            Held::Files(_) => "files",
            Held::Memory(_) => "memory",
        };
        f.debug_struct("DefinitionStore").field("held", &held).finish()
    }
}

/// Asks the store behind a [`DefinitionStore`], whichever it is: the store of `$stores` in files, or in memory.
macro_rules! held {
    ($store:ident, $stores:ident, |$behind:ident| $ask:expr) => {
        match &*$store.held {
            Held::Files(files) => {
                let $behind = files.$stores();
                $ask
            }
            Held::Memory(memory) => {
                let $behind = memory.$stores();
                $ask
            }
        }
    };
}

/// Keeps the store contract for one kind of definition, as the store behind it keeps it: `$stores` names that store
/// in each set of stores.
macro_rules! store_of {
    ($definition:ty, $stores:ident) => {
        impl Store<$definition> for DefinitionStore<$definition> {
            async fn list(&self) -> Result<Vec<$definition>, StoreReadError> {
                held!(self, $stores, |store| store.list().await)
            }

            async fn get(
                &self,
                name: &<$definition as Definition>::Name,
            ) -> Result<Option<$definition>, StoreReadError> {
                held!(self, $stores, |store| store.get(name).await)
            }

            async fn create(&self, definition: $definition) -> Result<(), StoreCreateError> {
                held!(self, $stores, |store| store.create(definition).await)
            }

            async fn update(&self, definition: $definition) -> Result<(), StoreChangeError> {
                held!(self, $stores, |store| store.update(definition).await)
            }

            async fn delete(&self, name: &<$definition as Definition>::Name) -> Result<(), StoreChangeError> {
                held!(self, $stores, |store| store.delete(name).await)
            }

            async fn would_lose_comment(
                &self,
                name: &<$definition as Definition>::Name,
            ) -> Result<bool, StoreReadError> {
                held!(self, $stores, |store| store.would_lose_comment(name).await)
            }

            fn read_only(&self) -> bool {
                held!(self, $stores, |store| store.read_only())
            }

            fn write_back(&self) -> WriteBack {
                held!(self, $stores, |store| store.write_back())
            }

            async fn unsaved(&self) -> Vec<<$definition as Definition>::Name> {
                held!(self, $stores, |store| store.unsaved().await)
            }

            async fn check_unsaved(&self) -> Result<(), StoreSaveError> {
                held!(self, $stores, |store| store.check_unsaved().await)
            }

            async fn stage_unsaved(&self) -> Result<(), StoreSaveError> {
                held!(self, $stores, |store| store.stage_unsaved().await)
            }

            async fn commit_staged(&self) -> Result<(), StoreSaveError> {
                held!(self, $stores, |store| store.commit_staged().await)
            }

            async fn drop_staged(&self) {
                held!(self, $stores, |store| store.drop_staged().await);
            }

            async fn read_again(&self) -> Result<Option<Vec<$definition>>, StoreReadError> {
                held!(self, $stores, |store| store.read_again().await)
            }

            async fn take_reading(&self) {
                held!(self, $stores, |store| store.take_reading().await);
            }
        }
    };
}

store_of!(Selector, selectors);
store_of!(Preset, presets);
store_of!(Rule, rules);
store_of!(Scenario, scenarios);
store_of!(PadLayout, layouts);
store_of!(Environment, environments);
store_of!(WorldDefinition, worlds);

impl SelectorStore for DefinitionStore<Selector> {}

impl PresetStore for DefinitionStore<Preset> {}

impl RuleStore for DefinitionStore<Rule> {}

impl ScenarioStore for DefinitionStore<Scenario> {}

impl LayoutStore for DefinitionStore<PadLayout> {}

impl EnvironmentStore for DefinitionStore<Environment> {}

/// The files that a world names are below the directory of the workspace, or the files that the store in memory was
/// handed: none, for a process without a workspace.
impl WorldStore for DefinitionStore<WorldDefinition> {
    async fn file(&self, path: &FilePath) -> Result<Option<Bytes>, StoreReadError> {
        held!(self, worlds, |store| store.file(path).await)
    }
}
