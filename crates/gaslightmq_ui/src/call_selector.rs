//! A selector built from one call: the fields of the call, and the ones someone ticks.
//!
//! What the selector matches is the engine's to say: Live traffic follows its conditions, and a query of a recording
//! asks with them.

use gaslightmq_control_api::call::Call;
use gaslightmq_control_api::field::{Field, FieldValue};
use gaslightmq_control_api::selector::{Condition, Conditions, Glob, ValueSet};

use crate::text::values;

/// A selector that someone builds from one call, by ticking the fields that make calls like it.
///
/// Every value of every field of the call is a field someone can tick. Ticking one adds a condition with the value of
/// the call. A text value with a part that varies, such as the region of `orders.eu`, can be generalised into a
/// pattern, `orders.*`, which then stands for the field. The first value of the fields that the caller names starts
/// ticked: the API, the client ID and the topic, as the UI is configured by default.
///
/// ```
/// use gaslightmq_control_api::call::{Call, CallId, CallTiming, Delivered, Explanation, RuleExplanation};
/// use gaslightmq_control_api::clock::Instant;
/// use gaslightmq_control_api::field::{ConnectionNumber, Field, FieldValue, Fields};
/// use gaslightmq_control_api::kernel::{ApiKey, ClientId};
/// use gaslightmq_control_api::selector::{Condition, Conditions};
/// use gaslightmq_ui::call_selector::SelectorFromCall;
///
/// let fields = Fields::new()
///     .with(ConnectionNumber::new(7))
///     .with(ClientId::new("order-ingest").expect("a client ID"))
///     .with(ApiKey::PRODUCE)
///     .without_truth();
/// let explanation = Explanation::new(Vec::<RuleExplanation>::new()).expect("an explanation without rules");
/// let timing = CallTiming::arrived(Instant::ZERO);
/// let call = Call::new(CallId::new(1).expect("a call ID"), fields, Delivered::Nothing, explanation, timing)
///     .expect("a call");
///
/// let mut building = SelectorFromCall::new(call, &[Field::Api, Field::ClientId], &['.', '-', '_']);
/// building.tick(&FieldValue::from(ClientId::new("order-ingest").expect("a client ID")));
///
/// // The client ID is no longer ticked: the API alone is left.
/// assert_eq!(building.conditions(), Conditions::new().with(Condition::is(ApiKey::PRODUCE)));
/// ```
#[derive(Debug, Clone, PartialEq)]
pub struct SelectorFromCall {
    call: Call,
    fields: Vec<CallField>,
}

impl SelectorFromCall {
    /// Starts a selector from `call`, with the first value of each field of `ticked_first` ticked. A value
    /// generalises into a pattern behind its last `separators`.
    pub fn new(call: Call, ticked_first: &[Field], separators: &[char]) -> Self {
        let mut fields = Vec::new();
        for field in Field::ALL {
            for (place, value) in values(&call, field).into_iter().enumerate() {
                fields.push(CallField {
                    pattern: CallField::pattern_of(&value, separators),
                    ticked: place == 0 && ticked_first.contains(&field),
                    generalised: false,
                    value,
                });
            }
        }
        Self { call, fields }
    }

    /// The call the selector starts from.
    pub fn call(&self) -> &Call {
        &self.call
    }

    /// Every value of every field of the call, in the order of the fields.
    pub fn fields(&self) -> &[CallField] {
        &self.fields
    }

    /// Ticks the field with `value`, or unticks it. A value that someone ticks beside a pattern of its field takes the
    /// place of the pattern, since a condition is either values or a pattern.
    pub fn tick(&mut self, value: &FieldValue) {
        let Some(ticking) = self
            .fields
            .iter()
            .find(|held| &held.value == value)
            .map(|held| !held.ticked)
        else {
            return;
        };
        for held in &mut self.fields {
            if &held.value == value {
                held.ticked = ticking;
                held.generalised = false;
            } else if ticking && held.value.field() == value.field() && held.generalised {
                held.ticked = false;
                held.generalised = false;
            }
        }
    }

    /// Generalises the field with `value` into its pattern, and ticks it, or turns the pattern back into the value.
    /// The pattern stands for the field alone: the other values of the field are unticked.
    pub fn generalise(&mut self, value: &FieldValue) {
        let Some(generalising) = self
            .fields
            .iter()
            .find(|held| &held.value == value && held.pattern.is_some())
            .map(|held| !held.generalised)
        else {
            return;
        };
        for held in &mut self.fields {
            if &held.value == value {
                held.generalised = generalising;
                held.ticked = true;
            } else if generalising && held.value.field() == value.field() {
                held.ticked = false;
                held.generalised = false;
            }
        }
    }

    /// The conditions of what is ticked: per field the pattern, the value, or any of the values.
    pub fn conditions(&self) -> Conditions {
        let mut conditions = Conditions::new();
        for field in Field::ALL {
            let ticked: Vec<&CallField> = self
                .fields
                .iter()
                .filter(|held| held.ticked && held.value.field() == field)
                .collect();
            let pattern = ticked
                .iter()
                .find(|held| held.generalised)
                .and_then(|held| held.pattern.clone());
            let condition = match (pattern, ticked.as_slice()) {
                (Some(pattern), _) => Some(Condition::matches(field, pattern)),
                (None, []) => None,
                (None, [only]) => Some(Condition::Is(only.value.clone())),
                (None, several) => ValueSet::new(several.iter().map(|held| held.value.clone()))
                    .ok()
                    .map(Condition::IsAnyOf),
            };
            if let Some(condition) = condition {
                conditions.insert(condition);
            }
        }
        conditions
    }
}

/// One value of a field of the call, which someone ticks to make it a condition of the selector.
#[derive(Debug, Clone, PartialEq)]
pub struct CallField {
    value: FieldValue,
    /// The pattern that the value generalises into, when its text has a part that varies.
    pattern: Option<Glob>,
    ticked: bool,
    generalised: bool,
}

impl CallField {
    /// The field and the value the call has of it.
    pub fn value(&self) -> &FieldValue {
        &self.value
    }

    /// The field.
    pub fn field(&self) -> Field {
        self.value.field()
    }

    /// The pattern that the value generalises into, when it has one: `orders.*` for `orders.eu`.
    pub fn pattern(&self) -> Option<&Glob> {
        self.pattern.as_ref()
    }

    /// Whether the value is a condition of the selector.
    pub fn is_ticked(&self) -> bool {
        self.ticked
    }

    /// Whether the pattern of the value stands for the field in the selector.
    pub fn is_generalised(&self) -> bool {
        self.generalised
    }

    /// The text of `value` up to its last of `separators`, and a wildcard after it, when something stays and
    /// something varies. A text that holds a wildcard itself has none, since a pattern has no escape character: the
    /// index of a recording suggests the same.
    fn pattern_of(value: &FieldValue, separators: &[char]) -> Option<Glob> {
        let text = value.to_string();
        if text.contains(Glob::WILDCARDS) {
            return None;
        }
        let cut = text.rfind(separators)?;
        let (stays, varies) = text.split_at(cut + 1);
        if cut == 0 || varies.is_empty() {
            return None;
        }
        Glob::new(format!("{stays}*")).ok()
    }
}
