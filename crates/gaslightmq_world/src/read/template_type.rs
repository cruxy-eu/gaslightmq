//! The types of a template, known without making a record: each placeholder has its type, and the rest is JSON.

use std::num::NonZeroU32;

use gaslightmq_schema::{Number, Value, ValueType};
use gaslightmq_virtual_log::{Lists, Placeholder, Template, TemplateText};

/// The highest offset, `{{seq}}` and timestamp that a record can have: those of a log, whose offsets are signed
/// numbers of 64 bits.
const HIGHEST: i64 = i64::MAX;

/// The text that stands for every UUID in an example of text.
const A_UUID: &str = "00000000-0000-4000-8000-000000000000";

/// What every record of the template holds at each place, for a topic of that many partitions.
///
/// # Errors
///
/// What is wrong when a `{{pick}}` names a list that the world does not have.
pub(super) fn of(template: &Template, lists: &Lists, partitions: NonZeroU32) -> Result<ValueType, String> {
    value_type(template.as_value(), &Place { lists, partitions }, "")
}

struct Place<'a> {
    lists: &'a Lists,
    partitions: NonZeroU32,
}

fn value_type(value: &Value, place: &Place<'_>, path: &str) -> Result<ValueType, String> {
    match value {
        Value::Text(text) => {
            let Ok(text) = TemplateText::new(text.clone()) else {
                return Ok(ValueType::Exactly(value.clone()));
            };
            match text.only_placeholder() {
                Some(placeholder) => placeholder_type(placeholder, place, path),
                None if text.placeholders().next().is_none() => Ok(ValueType::Exactly(value.clone())),
                None => Ok(ValueType::Text {
                    example: example(&text, place, path)?,
                }),
            }
        }
        Value::List(items) => items
            .iter()
            .enumerate()
            .map(|(index, item)| value_type(item, place, &format!("{path}/{index}")))
            .collect::<Result<Vec<_>, _>>()
            .map(ValueType::List),
        Value::Object(fields) => fields
            .iter()
            .map(|(name, field)| Ok((name.clone(), value_type(field, place, &format!("{path}/{name}"))?)))
            .collect::<Result<Vec<_>, String>>()
            .map(ValueType::Object),
        _ => Ok(ValueType::Exactly(value.clone())),
    }
}

/// The type of a value that is one placeholder.
fn placeholder_type(placeholder: &Placeholder, place: &Place<'_>, path: &str) -> Result<ValueType, String> {
    let from_zero = |high: i64| ValueType::Number {
        low: Number::from(0),
        high: Number::from(high),
    };
    Ok(match placeholder {
        Placeholder::Offset | Placeholder::Seq | Placeholder::Timestamp => from_zero(HIGHEST),
        Placeholder::Partition => from_zero(i64::from(place.partitions.get()) - 1),
        Placeholder::Uuid => ValueType::Uuid,
        Placeholder::Pick { list } => {
            let items = place
                .lists
                .get(list)
                .ok_or_else(|| format!("{path}: `{{{{pick {list}}}}}` names a list that the world does not have"))?;
            ValueType::OneOf(items.items().to_vec())
        }
        Placeholder::Number { low, high } => ValueType::Number {
            low: low.clone(),
            high: high.clone(),
        },
    })
}

/// One text of the form of a string with placeholders: each placeholder at the first value that it takes.
fn example(text: &TemplateText, place: &Place<'_>, path: &str) -> Result<String, String> {
    let written = text.as_str();
    let mut example = String::new();
    let mut rest = 0;
    let mut placeholders = text.placeholders();
    while let Some(found) = written[rest..].find("{{") {
        let at = rest + found;
        example.push_str(&written[rest..at]);
        let Some(length) = written[at..].find("}}") else {
            break;
        };
        if let Some(placeholder) = placeholders.next() {
            example.push_str(&first_value(placeholder, place, path)?);
        }
        rest = at + length + 2;
    }
    example.push_str(&written[rest..]);
    Ok(example)
}

/// The first value that a placeholder takes, as text.
fn first_value(placeholder: &Placeholder, place: &Place<'_>, path: &str) -> Result<String, String> {
    Ok(match placeholder_type(placeholder, place, path)? {
        ValueType::Number { low, .. } => low.to_string(),
        ValueType::Uuid => A_UUID.to_owned(),
        ValueType::OneOf(items) => match items.first() {
            Some(Value::Text(text)) => text.clone(),
            Some(Value::Number(number)) => number.to_string(),
            _ => String::new(),
        },
        _ => String::new(),
    })
}

#[cfg(test)]
mod tests {
    use gaslightmq_virtual_log::{List, ListName};

    use super::*;

    #[test]
    fn a_placeholder_alone_has_its_type_and_a_string_with_more_is_text() {
        let template = Template::from_json(
            r#"{"id": "order-{{seq}}", "customer": "{{pick customers}}", "amount": "{{number 5 500}}",
                "ref": "{{uuid}}", "partition": "{{partition}}", "kind": "order", "items": [1]}"#,
        )
        .unwrap();
        let customers = List::new([Value::from("acme"), Value::from("globex")]).unwrap();
        let lists = Lists::new([(ListName::new("customers").unwrap(), customers)]).unwrap();

        assert_eq!(
            of(&template, &lists, NonZeroU32::new(3).unwrap()),
            Ok(ValueType::Object(vec![
                (
                    "id".to_owned(),
                    ValueType::Text {
                        example: "order-0".to_owned()
                    }
                ),
                (
                    "customer".to_owned(),
                    ValueType::OneOf(vec![Value::from("acme"), Value::from("globex")])
                ),
                (
                    "amount".to_owned(),
                    ValueType::Number {
                        low: Number::from(5),
                        high: Number::from(500)
                    }
                ),
                ("ref".to_owned(), ValueType::Uuid),
                (
                    "partition".to_owned(),
                    ValueType::Number {
                        low: Number::from(0),
                        high: Number::from(2)
                    }
                ),
                ("kind".to_owned(), ValueType::Exactly(Value::from("order"))),
                (
                    "items".to_owned(),
                    ValueType::List(vec![ValueType::Exactly(Value::from(Number::from(1)))])
                ),
            ]))
        );
    }

    #[test]
    fn a_pick_from_a_list_that_the_world_does_not_name_says_where_it_stands() {
        let template = Template::from_json(r#"{"customer": "{{pick customers}}"}"#).unwrap();

        assert_eq!(
            of(&template, &Lists::default(), NonZeroU32::MIN),
            Err("/customer: `{{pick customers}}` names a list that the world does not have".to_owned())
        );
    }
}
