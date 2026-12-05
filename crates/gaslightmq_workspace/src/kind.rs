//! The kinds of definitions that a workspace holds, and what it needs of each.

use gaslightmq_definition_api::Definition;
use gaslightmq_environment::Environment;
use gaslightmq_rule::{Preset, Rule};
use gaslightmq_scenario::Scenario;
use gaslightmq_selector::Selector;
use gaslightmq_surface::PadLayout;
use gaslightmq_world::{WorldDefinition, WorldName};

use crate::DefinitionName;

/// A definition of a kind that a [`Workspace`](crate::Workspace) holds:
/// a selector, a preset, a rule, a scenario, a pad layout, an environment or a world.
///
/// Whoever creates or updates a definition hands the definition itself over, with the type of its own crate.
/// The workspace knows from that type which store the definition belongs to,
/// and the name of the definition is a [`DefinitionName`] of its kind.
/// Nothing outside this crate implements the trait.
///
/// ```
/// use gaslightmq_rule::prelude::*;
/// use gaslightmq_selector::prelude::*;
/// use gaslightmq_workspace::prelude::*;
///
/// fn held_by_a_workspace<D: WorkspaceDefinition>() {}
///
/// held_by_a_workspace::<Selector>();
/// held_by_a_workspace::<Rule>();
/// ```
pub trait WorkspaceDefinition: Definition<Name: Into<DefinitionName>> + Kind {}

/// What a workspace needs of a kind, next to its name: its place among the other kinds.
pub trait Kind: Sized {
    /// The definition, as one of any kind.
    fn into_any(self) -> AnyDefinition;

    /// The definition of this kind that `definition` is, or `None` when it is one of another kind.
    fn of(definition: &AnyDefinition) -> Option<&Self>;
}

/// One definition of a workspace, of any kind.
///
/// Each kind keeps the type of its own crate, and this type only says which kind it is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AnyDefinition {
    Selector(Selector),
    Preset(Preset),
    Rule(Rule),
    Scenario(Scenario),
    Layout(PadLayout),
    Environment(Environment),
    World(WorldDefinition),
}

/// Makes a definition type a kind of the workspace: the variant it has.
macro_rules! kind {
    ($($definition:ident => $variant:ident;)*) => {
        $(
            impl WorkspaceDefinition for $definition {}

            impl Kind for $definition {
                fn into_any(self) -> AnyDefinition {
                    AnyDefinition::$variant(self)
                }

                fn of(definition: &AnyDefinition) -> Option<&Self> {
                    match definition {
                        AnyDefinition::$variant(definition) => Some(definition),
                        _ => None,
                    }
                }
            }
        )*

        impl AnyDefinition {
            /// The name of the definition, with its kind.
            pub(crate) fn name(&self) -> DefinitionName {
                match self {
                    $(AnyDefinition::$variant(definition) => definition.name().clone().into(),)*
                }
            }
        }
    };
}

kind! {
    Selector => Selector;
    Preset => Preset;
    Rule => Rule;
    Scenario => Scenario;
    PadLayout => Layout;
    Environment => Environment;
    WorldDefinition => World;
}

impl AnyDefinition {
    /// The definitions that this one refers to by name.
    ///
    /// A scenario refers to the rules of the workspace that it names, and to the selectors and the presets that
    /// the rules it owns and the conditions of its steps name. A rule that it owns is its own, and no reference.
    ///
    /// An environment refers to the world that its broker starts from, when it names one. `environment` holds the
    /// name that a broker names, and `world` the name that a world has: the two are compared as their text.
    pub(crate) fn references(&self) -> Vec<DefinitionName> {
        match self {
            AnyDefinition::Selector(selector) => selector.include().cloned().map(Into::into).into_iter().collect(),
            AnyDefinition::Rule(rule) => {
                let selector = rule.selector().name().cloned().map(DefinitionName::from);
                let preset = rule.action().preset().cloned().map(DefinitionName::from);
                selector.into_iter().chain(preset).collect()
            }
            AnyDefinition::Scenario(scenario) => {
                let rules = scenario
                    .rule_references()
                    .into_iter()
                    .cloned()
                    .map(DefinitionName::from);
                let selectors = scenario
                    .selector_references()
                    .into_iter()
                    .cloned()
                    .map(DefinitionName::from);
                let presets = scenario
                    .preset_references()
                    .into_iter()
                    .cloned()
                    .map(DefinitionName::from);
                rules.chain(selectors).chain(presets).collect()
            }
            AnyDefinition::Layout(layout) => {
                let rows = layout.rows().iter().cloned().map(DefinitionName::from);
                let columns = layout.columns().iter().cloned().map(DefinitionName::from);
                rows.chain(columns).collect()
            }
            AnyDefinition::Environment(environment) => environment
                .world()
                .map(|world| DefinitionName::World(world_named(world.as_str())))
                .into_iter()
                .collect(),
            AnyDefinition::Preset(_) | AnyDefinition::World(_) => Vec::new(),
        }
    }
}

/// The name of a world that an environment names, as a world has it.
///
/// Both follow the one rule for names, so the text of the one is always the other.
pub(crate) fn world_named(text: &str) -> WorldName {
    match WorldName::new(text) {
        Ok(name) => name,
        Err(error) => unreachable!("the name of a world that an environment names is the name of a world: {error}"),
    }
}
