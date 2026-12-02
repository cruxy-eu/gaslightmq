//! The selectors that someone saves from what they filtered: the name a new selector starts with, and whether the
//! name someone types can name it.

use gaslightmq_control_api::field::Field;
use gaslightmq_control_api::selector::{Condition, Conditions, Selector, SelectorName, ValueSet};

use crate::names::NameCheck;

/// The names that the selectors of the workspace take, against which someone names a new one.
///
/// A new selector starts with a name made of what its conditions test, such as `produce-for-order-ingest` for the
/// calls of `order-ingest` to `Produce`, so the name says what it selects. A name that a selector has already takes the
/// first free number: `produce-for-order-ingest-2`.
///
/// ```
/// use gaslightmq_control_api::field::FieldValue;
/// use gaslightmq_control_api::kernel::{ApiKey, ClientId};
/// use gaslightmq_control_api::selector::{Condition, Conditions};
/// use gaslightmq_ui::selectors::SelectorNames;
///
/// let mut conditions = Conditions::new();
/// conditions.insert(Condition::Is(FieldValue::from(ClientId::new("order-ingest").expect("a client ID"))));
/// conditions.insert(Condition::Is(FieldValue::from(ApiKey::PRODUCE)));
///
/// assert_eq!(SelectorNames::new(&[]).name_for(&conditions), "produce-for-order-ingest");
/// ```
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct SelectorNames<'a> {
    selectors: &'a [Selector],
}

impl<'a> SelectorNames<'a> {
    /// What a name starts with when the conditions test nothing that a name can say.
    const FALLBACK: &'static str = "selector";

    /// The names of `selectors`, the selectors of the workspace.
    pub const fn new(selectors: &'a [Selector]) -> Self {
        Self { selectors }
    }

    /// The first free name made of what `conditions` test.
    ///
    /// The words come in the order in which ⌘K and a rule without a name say the calls of a rule: the APIs, the
    /// topics, the group and every other condition by its field, then the clients after `for` and the brokers after
    /// `at`. So a selector saved from a filter reads like the calls of a rule that ⌘K names.
    pub fn name_for(&self, conditions: &Conditions) -> SelectorName {
        let slug = Self::slug(&Self::phrase(conditions));
        let base = if slug.is_empty() {
            Self::FALLBACK.to_owned()
        } else {
            slug
        };
        // The selectors of the workspace are fewer than the numbers, so a number is free.
        let mut number: usize = 1;
        loop {
            let suffix = if number == 1 {
                String::new()
            } else {
                format!("-{number}")
            };
            let room = SelectorName::MAX_LENGTH.saturating_sub(suffix.len());
            let stem: String = base.chars().take(room).collect();
            if let Ok(name) = format!("{}{suffix}", stem.trim_end_matches('-')).parse::<SelectorName>()
                && !self.is_taken(&name)
            {
                return name;
            }
            number += 1;
        }
    }

    /// Whether `typed` names a new selector, and why not when it does not.
    pub fn check(&self, typed: &str) -> NameCheck<SelectorName> {
        NameCheck::of(typed, |name| self.is_taken(name))
    }

    fn is_taken(&self, name: &SelectorName) -> bool {
        self.selectors.iter().any(|selector| selector.name() == name)
    }

    /// The calls of `conditions` in words: `Produce orders.* group etl for order-ingest at broker 2`.
    fn phrase(conditions: &Conditions) -> String {
        let mut words: Vec<String> = [Field::Api, Field::Topic]
            .iter()
            .filter_map(|field| conditions.get(*field))
            .map(Self::values)
            .collect();
        if let Some(group) = conditions.get(Field::Group) {
            words.push(format!("group {}", Self::values(group)));
        }
        let said = [Field::Api, Field::Topic, Field::Group, Field::ClientId, Field::Endpoint];
        words.extend(
            conditions
                .iter()
                .filter(|condition| !said.contains(&condition.field()))
                .map(|condition| format!("{} {}", condition.field(), Self::values(condition))),
        );
        if let Some(clients) = conditions.get(Field::ClientId) {
            words.push(format!("for {}", Self::values(clients)));
        }
        if let Some(endpoints) = conditions.get(Field::Endpoint) {
            words.push(format!("at {}", Self::values(endpoints)));
        }
        words.join(" ")
    }

    /// What a condition tests, in words: its value, its values, its pattern, or the values it excludes.
    fn values(condition: &Condition) -> String {
        let any_of = |values: &ValueSet| values.iter().map(ToString::to_string).collect::<Vec<_>>().join(" + ");
        match condition {
            Condition::Is(value) => value.to_string(),
            Condition::IsAnyOf(values) => any_of(values),
            Condition::Matches(_, pattern) => pattern.to_string(),
            Condition::IsNot(values) => format!("not {}", any_of(values)),
        }
    }

    /// `text` as a slug: lowercase letters and digits, with one hyphen for every run of anything else.
    fn slug(text: &str) -> String {
        let mut slug = String::new();
        for character in text.chars() {
            if character.is_ascii_alphanumeric() {
                slug.push(character.to_ascii_lowercase());
            } else if !slug.is_empty() && !slug.ends_with('-') {
                slug.push('-');
            }
        }
        slug.trim_end_matches('-').to_owned()
    }
}
