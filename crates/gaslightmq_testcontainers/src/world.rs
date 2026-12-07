//! The world that the broker of a container starts from, as the process in the container finds it: a world of its
//! workspace, by its name.
//!
//! `gmq start --simulated --world <world>` names a world of the workspace, and the control plane carries no world
//! definition. A world that the test wrote is therefore a file of the copy of the workspace in the container:
//! `worlds/<name>.yaml`, under the name `world` when the test gave it none. The process reads it as it reads every
//! file of the workspace, so what does not read there names the file and the path of its key.

use gaslightmq_control_api::environment::WorldName;
use gaslightmq_control_client::{DefinitionText, ReadDefinitionError, WorldText, WorldToStartFrom};

/// The name of a world that a test wrote without one.
const UNNAMED_WORLD: &str = "world";

/// The directory of the worlds, below the directory of a workspace.
const WORLDS: &str = "worlds";

/// The key of the map of a world that holds its name.
const NAME: &str = "name";

/// The world that the broker of a container starts from, which the workspace in the container holds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum WorldInTheContainer {
    /// A world of the workspace that the test hands over, by its name.
    OfTheWorkspace(WorldName),
    /// A world that the test wrote, which the copy of the workspace gets as a file.
    Written(WorldFile),
}

impl WorldInTheContainer {
    /// The world that the test declared, as the workspace in the container holds it.
    ///
    /// # Errors
    ///
    /// [`ReadDefinitionError`] when the text of a world that the test wrote is no map of YAML, or names its world
    /// with something that is no world name.
    pub(crate) fn declared(world: &WorldToStartFrom) -> Result<Self, ReadDefinitionError> {
        match world {
            WorldToStartFrom::Named(name) => Ok(Self::OfTheWorkspace(name.clone())),
            WorldToStartFrom::Written(text) => WorldFile::holding(text).map(Self::Written),
        }
    }

    /// The name of the world, which `--world` names.
    pub(crate) fn name(&self) -> &WorldName {
        match self {
            Self::OfTheWorkspace(name) => name,
            Self::Written(file) => &file.name,
        }
    }

    /// The file that the copy of the workspace gets, for a world that the test wrote.
    pub(crate) fn file(&self) -> Option<&WorldFile> {
        match self {
            Self::OfTheWorkspace(_) => None,
            Self::Written(file) => Some(file),
        }
    }
}

/// The file of a world that a test wrote: its text as the test wrote it when the text names its world, and the map of
/// its text with the name `world` in it otherwise.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct WorldFile {
    name: WorldName,
    text: String,
}

impl WorldFile {
    /// The file that holds the world of `text`, under the name `world` when the text names none.
    ///
    /// A text that names its world is the file as it stands. A text without a name is no file of a workspace, which
    /// names its world inside, so the file then holds the map of the text with the name in it, in the flow form of
    /// YAML, as [`world!`](gaslightmq_control_client::world) writes it.
    /// This crate reads the name of the world and nothing else of it: the process in the container reads the rest.
    fn holding(text: &WorldText) -> Result<Self, ReadDefinitionError> {
        let mut map: serde_json::Map<String, serde_json::Value> = DefinitionText::new(text.as_str()).read()?;
        let Some(written) = map.get(NAME) else {
            map.insert(NAME.to_owned(), UNNAMED_WORLD.into());
            return Ok(Self {
                name: WorldName::new(UNNAMED_WORLD).expect("`world` is a world name"),
                text: serde_json::Value::Object(map).to_string(),
            });
        };
        // The name reads as the name of every world does, so an error says what a world name is.
        let name = DefinitionText::<WorldName>::new(written.to_string())
            .read()
            .map_err(|error| ReadDefinitionError {
                path: Some(NAME.to_owned()),
                reason: error.reason,
            })?;
        Ok(Self {
            name,
            text: text.as_str().to_owned(),
        })
    }

    /// Where the file is, below the directory of a workspace: `worlds/world.yaml`.
    pub(crate) fn path(&self) -> String {
        format!("{WORLDS}/{}.yaml", self.name)
    }

    /// What the file holds.
    pub(crate) fn text(&self) -> &str {
        &self.text
    }
}

#[cfg(test)]
mod tests {
    use gaslightmq_control_client::world;

    use super::*;

    /// The broker nodes of the world of a test, and the name that a test gives its world.
    const BROKER_NODES: u16 = 3;
    const ORDERS_WORLD: &str = "orders-world";

    /// A world of that name, as its file holds it.
    const ORDERS_WORLD_FILE: &str = "name: orders-world\nbrokers: 3\n";

    /// The world of a test that names none, as the file of the container holds it, and where that file is.
    const UNNAMED_WORLD_IN_THE_CONTAINER: &str = r#"{"brokers":3,"name":"world","topics":[{"name":"orders"}]}"#;
    const FILE_OF_THE_UNNAMED_WORLD: &str = "worlds/world.yaml";
    const FILE_OF_THE_ORDERS_WORLD: &str = "worlds/orders-world.yaml";

    /// A name that breaks the rule for names, and a text that is YAML and no map.
    const NO_WORLD_NAME: &str = "Orders World";
    const A_LIST_OF_TOPICS: &str = "- orders\n- payments\n";

    #[test]
    fn a_world_that_a_test_wrote_without_a_name_is_the_file_of_the_world_named_world() {
        let written = WorldToStartFrom::from(world! { brokers: (BROKER_NODES), topics: [{ name: orders }] });

        let world = WorldInTheContainer::declared(&written).unwrap();

        assert_eq!(world.name().as_str(), UNNAMED_WORLD);
        let file = world.file().expect("a world that the test wrote is a file");
        assert_eq!(file.path(), FILE_OF_THE_UNNAMED_WORLD);
        assert_eq!(file.text(), UNNAMED_WORLD_IN_THE_CONTAINER);
    }

    #[test]
    fn a_world_that_names_itself_is_the_file_of_its_name() {
        let pasted = WorldToStartFrom::from(ORDERS_WORLD_FILE);

        let world = WorldInTheContainer::declared(&pasted).unwrap();

        assert_eq!(world.name().as_str(), ORDERS_WORLD);
        let file = world.file().expect("a world that the test wrote is a file");
        assert_eq!(file.path(), FILE_OF_THE_ORDERS_WORLD);
        // The text names its world, so it is the file as the test wrote it.
        assert_eq!(file.text(), ORDERS_WORLD_FILE);
    }

    #[test]
    fn a_world_of_the_workspace_is_no_file_of_the_crate() {
        let named = WorldToStartFrom::from(ORDERS_WORLD);

        let world = WorldInTheContainer::declared(&named).unwrap();

        assert_eq!(world.name().as_str(), ORDERS_WORLD);
        assert_eq!(world.file(), None);
    }

    #[test]
    fn a_world_whose_name_is_no_world_name_does_not_read_and_the_error_names_its_key() {
        let shouting = WorldToStartFrom::from(world! { name: (NO_WORLD_NAME), brokers: (BROKER_NODES) });

        let error = WorldInTheContainer::declared(&shouting).unwrap_err();

        assert_eq!(error.path.as_deref(), Some(NAME));
    }

    #[test]
    fn a_text_that_is_no_map_is_no_world() {
        let list = WorldToStartFrom::from(A_LIST_OF_TOPICS);

        let error = WorldInTheContainer::declared(&list).unwrap_err();

        // The text as a whole is no world, so the error names no key of it.
        assert_eq!(error.path, None);
    }
}
