//! Whether a name that someone types can name a new definition of the workspace, and why not.

use std::fmt::Display;
use std::str::FromStr;

use gaslightmq_control_api::prelude::*;

/// Whether a name that someone typed can name a new definition, such as a scenario or a selector.
///
/// ```
/// use gaslightmq_control_api::prelude::*;
/// use gaslightmq_control_api::selector::SelectorName;
/// use gaslightmq_ui::names::NameCheck;
///
/// let saved: SelectorName = "order-producers".parse().expect("a selector name");
/// let check = NameCheck::of("order-producers", |name: &SelectorName| name == &saved);
///
/// assert_eq!(check, NameCheck::Taken(DefinitionRef::from(saved)));
/// assert_eq!(
///     check.problem().as_deref(),
///     Some("The workspace has selector \"order-producers\" already")
/// );
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NameCheck<N> {
    /// No definition of the kind has the name, and it is one.
    Free(N),
    /// Nothing is typed.
    Missing,
    /// The text is no name of the kind.
    Invalid {
        /// Why it is none.
        reason: String,
    },
    /// The definition of the workspace that has the name already.
    Taken(DefinitionRef),
}

impl<N> NameCheck<N>
where
    N: FromStr + Clone + Into<DefinitionRef>,
    N::Err: Display,
{
    /// Checks `typed`, white space around it aside, as the name of a new definition, which `taken` says the
    /// workspace has already.
    pub fn of(typed: &str, taken: impl FnOnce(&N) -> bool) -> Self {
        let typed = typed.trim();
        if typed.is_empty() {
            return NameCheck::Missing;
        }
        match typed.parse::<N>() {
            Err(error) => NameCheck::Invalid {
                reason: error.to_string(),
            },
            Ok(name) if taken(&name) => NameCheck::Taken(name.into()),
            Ok(name) => NameCheck::Free(name),
        }
    }
}

impl<N> NameCheck<N> {
    /// The name, when it can name a new definition.
    pub fn free(&self) -> Option<&N> {
        match self {
            NameCheck::Free(name) => Some(name),
            _ => None,
        }
    }

    /// Why the name cannot name a new definition, when it cannot.
    pub fn problem(&self) -> Option<String> {
        match self {
            NameCheck::Free(_) => None,
            NameCheck::Missing => Some("A name is needed".to_owned()),
            NameCheck::Invalid { reason } => Some(reason.clone()),
            NameCheck::Taken(holder) => Some(format!("The workspace has {holder} already")),
        }
    }
}
