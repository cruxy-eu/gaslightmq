//! The number text of a template that a world holds itself: `5.00` stays `5.00`, when it reads and when it writes.
//!
//! A template that stands in a world as YAML reads through the types of the world, and a number of YAML reaches them
//! as a floating-point number: `5.00` would come out as `5`. A template keeps the text of its numbers, so the world
//! reads its file a second time, with the place of each number of an inline template, and takes the number text from
//! there. A write puts each inline template in as its JSON text, which is YAML too, and keeps its numbers as they are.

use gaslightmq_schema::{Number, Value};
use gaslightmq_virtual_log::{FilePath, Records, Source, Template, TemplateSource};
use gaslightmq_world::WorldDefinition;
use serde::Deserialize;
use serde::de::{self, Deserializer, MapAccess, SeqAccess, Visitor};
use serde_saphyr::Spanned;

/// The world of `text`, whose inline templates keep the text of their numbers as `text` writes them.
///
/// A template whose numbers YAML writes in a form that JSON does not, such as `0x1F` or `1_000`, stays as the world
/// read it.
pub(crate) fn kept(world: WorldDefinition, text: &str) -> WorldDefinition {
    let Ok(placed) = serde_saphyr::from_str::<PlacedWorld>(text) else {
        return world;
    };
    let topics: Vec<_> = world
        .topics()
        .iter()
        .enumerate()
        .map(|(index, topic)| {
            let template = placed
                .topics
                .get(index)
                .and_then(|placed| placed.records.as_ref())
                .and_then(|records| records.template.as_ref())
                .and_then(|node| value_of(node, text))
                .and_then(|value| Template::new(value).ok());
            match (topic.records(), template) {
                (Some(records), Some(template)) => match with_template(records, TemplateSource::Inline(template)) {
                    Some(records) => topic.clone().with_records(records),
                    None => topic.clone(),
                },
                _ => topic.clone(),
            }
        })
        .collect();
    world.with_topics(topics)
}

/// The one written form of a world, whose inline templates stand in it as their JSON text, with their numbers as the
/// templates write them: `template: {"amount":5.00}`.
///
/// # Errors
///
/// What the writer said, when it could not write the world.
pub(crate) fn written(world: &WorldDefinition) -> Result<String, String> {
    let mut templates = Vec::new();
    let topics: Vec<_> = world
        .topics()
        .iter()
        .enumerate()
        .map(|(index, topic)| {
            let inline = topic.records().and_then(|records| match records.source() {
                Source::Virtual(virtual_records) => match virtual_records.template() {
                    Some(TemplateSource::Inline(template)) => Some((records, template)),
                    _ => None,
                },
                _ => None,
            });
            let Some((records, template)) = inline else {
                return topic.clone();
            };
            let stand_in = format!("gaslightmq-inline-template-{index}");
            match with_template(records, TemplateSource::File(FilePath::new(stand_in.clone()))) {
                Some(records) => {
                    templates.push((stand_in, template.as_value().to_json()));
                    topic.clone().with_records(records)
                }
                None => topic.clone(),
            }
        })
        .collect();
    let plain = || serde_saphyr::to_string(world).map_err(|error| error.to_string());
    let mut text = serde_saphyr::to_string(&world.clone().with_topics(topics)).map_err(|error| error.to_string())?;
    for (stand_in, json) in templates {
        if text.matches(&stand_in).count() != 1 {
            return plain();
        }
        text = text.replacen(&stand_in, &json, 1);
    }
    Ok(text)
}

/// The same records with that template, when they are virtual records with a template of their own.
fn with_template(records: &Records, template: TemplateSource) -> Option<Records> {
    let Source::Virtual(virtual_records) = records.source() else {
        return None;
    };
    if !matches!(virtual_records.template(), Some(TemplateSource::Inline(_))) {
        return None;
    }
    let source = Source::Virtual(virtual_records.clone().with_template(template));
    let mut kept = Records::with_schema_of(
        source,
        records.format(),
        records.schema().cloned(),
        records.message().map(ToOwned::to_owned),
    )
    .ok()?
    .with_batch(records.batch());
    if let Some(subject) = records.subject() {
        kept = kept.with_subject(subject.clone());
    }
    Some(kept)
}

/// The keys of a world that lead to its inline templates. Every other key stays unread.
#[derive(Deserialize)]
struct PlacedWorld {
    #[serde(default)]
    topics: Vec<PlacedTopic>,
}

#[derive(Deserialize)]
struct PlacedTopic {
    #[serde(default)]
    records: Option<PlacedRecords>,
}

#[derive(Deserialize)]
struct PlacedRecords {
    #[serde(default)]
    template: Option<Spanned<Node>>,
}

/// A value of YAML, with the place of each part of it in the text.
enum Node {
    Null,
    Boolean(bool),
    /// A number, whose text stands at the place of its node.
    Number,
    Text(String),
    List(Vec<Spanned<Node>>),
    Object(Vec<(String, Spanned<Node>)>),
}

/// The value of a node, with each number as `text` writes it, or `None` for a number that is no number of JSON.
fn value_of(node: &Spanned<Node>, text: &str) -> Option<Value> {
    Some(match &node.value {
        Node::Null => Value::Null,
        Node::Boolean(boolean) => Value::Boolean(*boolean),
        Node::Text(text) => Value::Text(text.clone()),
        Node::Number => {
            let span = node.referenced.span();
            let start = usize::try_from(span.byte_offset()?).ok()?;
            let length = usize::try_from(span.byte_len()?).ok()?;
            let written = text.get(start..start.checked_add(length)?)?;
            Value::Number(Number::new(written.trim()).ok()?)
        }
        Node::List(items) => Value::List(
            items
                .iter()
                .map(|item| value_of(item, text))
                .collect::<Option<Vec<_>>>()?,
        ),
        Node::Object(fields) => Value::Object(
            fields
                .iter()
                .map(|(name, field)| Some((name.clone(), value_of(field, text)?)))
                .collect::<Option<Vec<_>>>()?,
        ),
    })
}

impl<'de> Deserialize<'de> for Node {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct AnyNode;

        impl<'de> Visitor<'de> for AnyNode {
            type Value = Node;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a value of YAML")
            }

            fn visit_unit<E: de::Error>(self) -> Result<Node, E> {
                Ok(Node::Null)
            }

            fn visit_none<E: de::Error>(self) -> Result<Node, E> {
                Ok(Node::Null)
            }

            fn visit_bool<E: de::Error>(self, boolean: bool) -> Result<Node, E> {
                Ok(Node::Boolean(boolean))
            }

            fn visit_u64<E: de::Error>(self, _: u64) -> Result<Node, E> {
                Ok(Node::Number)
            }

            fn visit_i64<E: de::Error>(self, _: i64) -> Result<Node, E> {
                Ok(Node::Number)
            }

            fn visit_f64<E: de::Error>(self, _: f64) -> Result<Node, E> {
                Ok(Node::Number)
            }

            fn visit_str<E: de::Error>(self, text: &str) -> Result<Node, E> {
                Ok(Node::Text(text.to_owned()))
            }

            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Node, A::Error> {
                let mut items = Vec::new();
                while let Some(item) = seq.next_element()? {
                    items.push(item);
                }
                Ok(Node::List(items))
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Node, A::Error> {
                let mut fields = Vec::new();
                while let Some(field) = map.next_entry()? {
                    fields.push(field);
                }
                Ok(Node::Object(fields))
            }
        }

        deserializer.deserialize_any(AnyNode)
    }
}

#[cfg(test)]
mod tests {
    use gaslightmq_definition_text::DefinitionText;

    use super::*;

    fn template_of(world: &WorldDefinition) -> &Value {
        let Some(Source::Virtual(records)) = world.topics()[0].records().map(Records::source) else {
            panic!("virtual records");
        };
        let Some(TemplateSource::Inline(template)) = records.template() else {
            panic!("an inline template");
        };
        template.as_value()
    }

    #[test]
    fn a_number_of_an_inline_template_keeps_its_text() {
        let text = "\
name: orders
topics:
  - name: orders
    records:
      template:
        amount: 5.00
        rate: 1e3
        items: [1, 2.50, { price: 0.10 }]
        id: \"order-{{seq}}\"
      existing: 10
";
        let read: WorldDefinition = DefinitionText::new(text).read().expect("the world reads");

        let world = kept(read, text);

        assert_eq!(
            template_of(&world).to_json(),
            r#"{"amount":5.00,"rate":1e3,"items":[1,2.50,{"price":0.10}],"id":"order-{{seq}}"}"#
        );
    }

    #[test]
    fn a_world_writes_its_inline_template_as_json_with_its_numbers_as_they_are() {
        let text = "name: orders\ntopics:\n  - name: orders\n    records:\n      template: { amount: 5.00 }\n      existing: 1\n";
        let read: WorldDefinition = DefinitionText::new(text).read().expect("the world reads");
        let world = kept(read, text);

        let written = written(&world).expect("the world writes");

        assert!(written.contains(r#"template: {"amount":5.00}"#), "{written}");
        let again: WorldDefinition = DefinitionText::new(&written).read().expect("the written world reads");
        assert_eq!(kept(again, &written), world);
    }

    #[test]
    fn a_template_in_a_flow_map_keeps_its_number_text_too() {
        let text = "name: orders\ntopics: [{ name: orders, records: { template: { amount: 129.50 }, existing: 1 } }]\n";
        let read: WorldDefinition = DefinitionText::new(text).read().expect("the world reads");

        assert_eq!(template_of(&kept(read, text)).to_json(), r#"{"amount":129.50}"#);
    }
}
