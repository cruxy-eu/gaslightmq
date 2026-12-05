//! What every record of a template can hold, known without making one, and whether a schema allows all of it.

use crate::schema::{Misfit, Schema};
use crate::value::{Number, Value};

/// What a value can be at one place of a record, known without making the record.
///
/// A template says it: a string that is one placeholder has the type of the placeholder, a string with more is
/// text, and the rest of the template is JSON that every record holds as it is.
///
/// ```
/// use gaslightmq_schema::{Number, Schema, SchemaError, ValueType};
///
/// let order = Schema::json(r#"{"type": "object", "properties": {"amount": {"type": "integer", "maximum": 100}}}"#)?;
/// let amounts = |high: &str| {
///     ValueType::Object(vec![(
///         "amount".to_owned(),
///         ValueType::Number { low: Number::from(5), high: high.parse().expect("a number") },
///     )])
/// };
///
/// assert_eq!(order.fits_every(&amounts("100")), Ok(()));
/// let misfit = order.fits_every(&amounts("500")).expect_err("500 lies above the maximum");
/// assert_eq!(misfit.path.as_str(), "/amount");
/// # Ok::<(), SchemaError>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ValueType {
    /// This value, in every record.
    Exactly(Value),
    /// A number from `low` to `high`, both included: whole when both bounds are whole, and with the decimals of
    /// the bound that has the most otherwise.
    Number {
        /// The lowest number.
        low: Number,
        /// The highest number.
        high: Number,
    },
    /// Text of a form that only its template knows, such as `order-{{seq}}`. `example` is one text of that form,
    /// for a schema that asks for a pattern or a length.
    Text {
        /// One text of the form.
        example: String,
    },
    /// A UUID, written as text in lower-case hexadecimal, as `8-4-4-4-12` digits.
    Uuid,
    /// One of these values, which a record picks from.
    OneOf(Vec<Value>),
    /// A list, with the type of each item.
    List(Vec<ValueType>),
    /// An object, with the type of each field, in their order.
    Object(Vec<(String, ValueType)>),
}

/// The UUID that stands for every UUID: its version and its variant are those of the deriving function.
const A_UUID: &str = "00000000-0000-4000-8000-000000000000";

impl ValueType {
    /// The values that stand for every value of the type: its bounds, every value it picks from, or one text of
    /// its form. Each list holds at least one value, and comes in the order of the places of the type.
    fn witnesses(&self, into: &mut Vec<Vec<Value>>) {
        match self {
            Self::Exactly(value) => into.push(vec![value.clone()]),
            Self::Number { low, high } => {
                let mut bounds = vec![Value::from(low.clone())];
                if high != low {
                    bounds.push(Value::from(high.clone()));
                }
                into.push(bounds);
            }
            Self::Text { example } => into.push(vec![Value::from(example.as_str())]),
            Self::Uuid => into.push(vec![Value::from(A_UUID)]),
            Self::OneOf(values) => into.push(if values.is_empty() {
                vec![Value::Null]
            } else {
                values.clone()
            }),
            Self::List(items) => items.iter().for_each(|item| item.witnesses(into)),
            Self::Object(fields) => fields.iter().for_each(|(_, field)| field.witnesses(into)),
        }
    }

    /// The value with the witness that `chosen` names at each place, counted from `place`.
    fn value(&self, witnesses: &[Vec<Value>], chosen: &[usize], place: &mut usize) -> Value {
        match self {
            Self::List(items) => Value::List(items.iter().map(|item| item.value(witnesses, chosen, place)).collect()),
            Self::Object(fields) => Value::Object(
                fields
                    .iter()
                    .map(|(name, field)| (name.clone(), field.value(witnesses, chosen, place)))
                    .collect(),
            ),
            _ => {
                let value = witnesses[*place][chosen[*place]].clone();
                *place += 1;
                value
            }
        }
    }
}

impl Schema {
    /// Checks that every value of the type fits the schema, without making a record.
    ///
    /// A schema checks each place on its own: the type, the range of a number, the values of a set, and the
    /// pattern or the length of text. So the check takes, at one place at a time, each value that stands for all
    /// the values of that place: both bounds of a number, every value that a record picks from, one text of a
    /// form and one UUID. Every other place holds its first such value meanwhile.
    /// A whole number fits a field that holds decimals.
    ///
    /// # Errors
    ///
    /// A [`Misfit`] that names the first field of which a value does not fit.
    pub fn fits_every(&self, of: &ValueType) -> Result<(), Misfit> {
        let mut witnesses = Vec::new();
        of.witnesses(&mut witnesses);
        let mut chosen = vec![0; witnesses.len()];
        self.fits(&of.value(&witnesses, &chosen, &mut 0))?;
        for place in 0..witnesses.len() {
            for witness in 1..witnesses[place].len() {
                chosen[place] = witness;
                self.fits(&of.value(&witnesses, &chosen, &mut 0))?;
            }
            chosen[place] = 0;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn number(text: &str) -> Number {
        text.parse().unwrap()
    }

    #[test]
    fn every_bound_and_every_pick_is_checked_at_its_place() {
        let schema = Schema::json(
            r#"{"type": "object", "properties": {
                "amount": {"type": "number", "minimum": 5},
                "customer": {"enum": ["acme", "globex"]}
            }}"#,
        )
        .unwrap();
        let order = |low: &str, customers: &[&str]| {
            ValueType::Object(vec![
                (
                    "amount".to_owned(),
                    ValueType::Number {
                        low: number(low),
                        high: number("500.00"),
                    },
                ),
                (
                    "customer".to_owned(),
                    ValueType::OneOf(customers.iter().map(|customer| Value::from(*customer)).collect()),
                ),
            ])
        };

        assert_eq!(schema.fits_every(&order("5.00", &["acme", "globex"])), Ok(()));
        assert_eq!(
            schema.fits_every(&order("4.99", &["acme"])).unwrap_err().path.as_str(),
            "/amount"
        );
        assert_eq!(
            schema
                .fits_every(&order("5", &["acme", "initech"]))
                .unwrap_err()
                .path
                .as_str(),
            "/customer"
        );
    }

    #[test]
    fn text_is_checked_with_its_example_and_a_uuid_with_a_uuid() {
        let schema = Schema::json(
            r#"{"type": "object", "properties": {
                "id": {"type": "string", "pattern": "^order-[0-9]+$"},
                "ref": {"type": "string", "format": "uuid", "maxLength": 36}
            }}"#,
        )
        .unwrap();
        let order = |example: &str| {
            ValueType::Object(vec![
                (
                    "id".to_owned(),
                    ValueType::Text {
                        example: example.to_owned(),
                    },
                ),
                ("ref".to_owned(), ValueType::Uuid),
            ])
        };

        assert_eq!(schema.fits_every(&order("order-0")), Ok(()));
        assert_eq!(schema.fits_every(&order("payment-0")).unwrap_err().path.as_str(), "/id");
    }

    #[test]
    fn what_a_record_holds_as_it_is_is_checked_once() {
        let schema = Schema::json(r#"{"type": "array", "items": {"type": "integer"}}"#).unwrap();

        assert_eq!(
            schema.fits_every(&ValueType::List(vec![
                ValueType::Exactly(Value::from(Number::from(1))),
                ValueType::Number {
                    low: number("0"),
                    high: number("9223372036854775807"),
                },
            ])),
            Ok(())
        );
        assert_eq!(
            schema
                .fits_every(&ValueType::List(vec![ValueType::Exactly(Value::from("one"))]))
                .unwrap_err()
                .path
                .as_str(),
            "/0"
        );
    }
}
