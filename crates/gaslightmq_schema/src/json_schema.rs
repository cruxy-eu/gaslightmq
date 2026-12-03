//! The format `json` with a JSON Schema.

use crate::frame::Format;
use crate::made_up::{self, Draws};
use crate::schema::{Misfit, ReadSchema, Schema, SchemaError};
use crate::value::{Number, Value, ValuePath};

impl Schema {
    /// Reads a JSON Schema from its text.
    ///
    /// The schema follows the draft that its `$schema` names, and 2020-12 when it names none.
    /// A schema is one document: a `$ref` points into the schema itself, and to no other file or URL.
    ///
    /// ```
    /// use gaslightmq_schema::{Schema, SchemaError, Value};
    ///
    /// let order = Schema::json(r#"{"type": "object", "properties": {"amount": {"type": "integer"}}}"#)?;
    /// let fits = Value::object([("amount", Value::from(493))]);
    /// assert_eq!(order.encode(&fits).ok(), Some(br#"{"amount":493}"#.to_vec()));
    ///
    /// let misfit = order.fits(&Value::object([("amount", Value::from("lots"))])).unwrap_err();
    /// assert_eq!(misfit.path.as_str(), "/amount");
    /// # Ok::<(), SchemaError>(())
    /// ```
    ///
    /// # Errors
    ///
    /// A [`SchemaError`] when the text is no JSON, or no JSON Schema.
    pub fn json(text: &str) -> Result<Self, SchemaError> {
        let error = |reason: String| SchemaError {
            format: Format::Json,
            reason,
        };
        let document = Value::from_json(text).map_err(|json| error(json.to_string()))?;
        if !matches!(document, Value::Object(_) | Value::Boolean(_)) {
            return Err(error("a JSON Schema is an object or a boolean".to_owned()));
        }
        let validator =
            jsonschema::validator_for(&to_checked(&document)).map_err(|invalid| error(invalid.to_string()))?;
        let canonical = sorted(&document).to_json();
        Ok(Self::new(
            text,
            JsonSchema {
                document,
                canonical,
                validator,
            },
        ))
    }
}

struct JsonSchema {
    document: Value,
    canonical: String,
    validator: jsonschema::Validator,
}

impl ReadSchema for JsonSchema {
    fn format(&self) -> Format {
        Format::Json
    }

    fn canonical(&self) -> &str {
        &self.canonical
    }

    fn misfit(&self, value: &Value) -> Option<(ValuePath, String)> {
        let checked = to_checked(value);
        let first = self.validator.iter_errors(&checked).next()?;
        Some((
            ValuePath::from_pointer(first.instance_path().to_string()),
            first.to_string(),
        ))
    }

    fn encode(&self, value: &Value) -> Vec<u8> {
        value.to_json().into_bytes()
    }

    fn decode(&self, body: &[u8]) -> Result<Value, String> {
        let text = std::str::from_utf8(body).map_err(|invalid| format!("the bytes are no UTF-8: {invalid}"))?;
        Value::from_json(text).map_err(|json| json.to_string())
    }

    fn make_up(&self, draws: &dyn Draws) -> Result<Value, Misfit> {
        let mut making = MakingUp {
            root: &self.document,
            draws,
            references: Vec::new(),
        };
        let value = making.value(&self.document, &ValuePath::root(), "", Presence::Required)?;
        Ok(value.unwrap_or(Value::Null))
    }
}

/// The value as the library that checks it reads it.
fn to_checked(value: &Value) -> serde_json::Value {
    match value {
        Value::Null => serde_json::Value::Null,
        Value::Boolean(boolean) => serde_json::Value::Bool(*boolean),
        Value::Number(number) => to_checked_number(number),
        Value::Text(text) => serde_json::Value::String(text.clone()),
        Value::Bytes(bytes) => serde_json::Value::String(bytes.iter().map(|&byte| char::from(byte)).collect()),
        Value::List(items) => serde_json::Value::Array(items.iter().map(to_checked).collect()),
        Value::Object(fields) => serde_json::Value::Object(
            fields
                .iter()
                .map(|(name, field)| (name.clone(), to_checked(field)))
                .collect(),
        ),
    }
}

fn to_checked_number(number: &Number) -> serde_json::Value {
    if number.is_whole() {
        if let Ok(whole) = number.as_str().parse::<i64>() {
            return serde_json::Value::from(whole);
        }
        if let Ok(whole) = number.as_str().parse::<u64>() {
            return serde_json::Value::from(whole);
        }
    }
    serde_json::Number::from_f64(number.to_f64()).map_or(serde_json::Value::Null, serde_json::Value::Number)
}

/// The document with the keys of every object in the order of their bytes.
fn sorted(value: &Value) -> Value {
    match value {
        Value::List(items) => Value::List(items.iter().map(sorted).collect()),
        Value::Object(fields) => {
            let mut fields: Vec<(String, Value)> = fields
                .iter()
                .map(|(name, field)| (name.clone(), sorted(field)))
                .collect();
            fields.sort_by(|(left, _), (right, _)| left.cmp(right));
            Value::Object(fields)
        }
        other => other.clone(),
    }
}

/// Whether a field may be absent from its object.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Presence {
    Required,
    Optional,
}

/// Making up one value from a JSON Schema.
struct MakingUp<'a> {
    root: &'a Value,
    draws: &'a dyn Draws,
    /// The references that the value being made up stands inside, to make a type that holds itself once.
    references: Vec<&'a str>,
}

impl<'a> MakingUp<'a> {
    /// The value of the schema at that place, under the name of its field, and `None` for a field left out.
    fn value(
        &mut self,
        schema: &'a Value,
        path: &ValuePath,
        name: &str,
        presence: Presence,
    ) -> Result<Option<Value>, Misfit> {
        let misfit = |reason: &str| Misfit {
            path: path.clone(),
            reason: reason.to_owned(),
        };
        let keywords = match schema {
            Value::Boolean(true) => return Ok(Some(Value::Null)),
            Value::Object(_) => schema,
            _ => return Err(misfit("the schema allows no value here")),
        };
        if let Some(Value::Text(reference)) = keywords.field("$ref") {
            return self.reference(reference, path, name, presence);
        }
        if let Some(constant) = keywords.field("const") {
            return Ok(Some(constant.clone()));
        }
        if let Some(Value::List(values)) = keywords.field("enum") {
            let value = made_up::one_of(values, self.draws.draw(path));
            return value
                .map(Some)
                .ok_or_else(|| misfit("the schema allows no value of its empty `enum`"));
        }
        for choice in ["anyOf", "oneOf", "allOf"] {
            if let Some(Value::List(schemas)) = keywords.field(choice) {
                let first = schemas
                    .iter()
                    .find(|schema| !allows_only_null(schema))
                    .or(schemas.first());
                if let Some(first) = first {
                    return self.value(first, path, name, presence);
                }
            }
        }
        let draws = self.draws;
        let draw = || draws.draw(path);
        let made = match type_of(keywords) {
            "boolean" => made_up::boolean(draw()),
            "integer" => bounded(keywords, draw(), made_up::whole(draw())),
            "number" => bounded(keywords, draw(), made_up::decimal(draw())),
            "string" => match keywords.field("format") {
                Some(Value::Text(format)) if format == "date-time" => made_up::date_time(draws.timestamp()),
                Some(Value::Text(format)) if format == "date" => made_up::date(draws.timestamp()),
                Some(Value::Text(format)) if format == "time" => made_up::time(draws.timestamp()),
                Some(Value::Text(format)) if format == "uuid" => made_up::uuid(draws, draw()),
                _ => made_up::text(name, draw()),
            },
            "array" => self.list(keywords, path, name)?,
            "object" => self.object(keywords, path)?,
            // `null`, and a type that JSON Schema does not have.
            _ => Value::Null,
        };
        Ok(Some(made))
    }

    fn reference(
        &mut self,
        reference: &'a str,
        path: &ValuePath,
        name: &str,
        presence: Presence,
    ) -> Result<Option<Value>, Misfit> {
        let misfit = |reason: String| Misfit {
            path: path.clone(),
            reason,
        };
        let target = reference
            .strip_prefix('#')
            .and_then(|pointer| pointed(self.root, pointer))
            .ok_or_else(|| misfit(format!("the reference {reference:?} points nowhere in the schema")))?;
        if self.references.contains(&reference) {
            return if presence == Presence::Optional {
                Ok(None)
            } else if !matches!(target, Value::Object(_)) || allows_null(target) {
                Ok(Some(Value::Null))
            } else if type_of(target) == "array" {
                Ok(Some(Value::List(Vec::new())))
            } else {
                Err(misfit(format!(
                    "the schema holds itself through {reference:?}, and allows no null, no absence and no empty value here"
                )))
            };
        }
        self.references.push(reference);
        let value = self.value(target, path, name, presence);
        self.references.pop();
        value
    }

    fn list(&mut self, keywords: &'a Value, path: &ValuePath, name: &str) -> Result<Value, Misfit> {
        if let Some(Value::List(prefix)) = keywords.field("prefixItems") {
            let mut items = Vec::new();
            for (index, item) in prefix.iter().enumerate() {
                items.extend(self.value(item, &path.item(index), name, Presence::Required)?);
            }
            return Ok(Value::List(items));
        }
        let item = keywords.field("items").unwrap_or(&Value::Boolean(true));
        let item = match item {
            // An array of schemas is the form of `items` before 2020-12.
            Value::List(schemas) => schemas.first().unwrap_or(&Value::Boolean(true)),
            schema => schema,
        };
        Ok(Value::List(
            self.value(item, &path.item(0), name, Presence::Optional)?
                .into_iter()
                .collect(),
        ))
    }

    fn object(&mut self, keywords: &'a Value, path: &ValuePath) -> Result<Value, Misfit> {
        let required: Vec<&str> = match keywords.field("required") {
            Some(Value::List(names)) => names
                .iter()
                .filter_map(|name| match name {
                    Value::Text(name) => Some(name.as_str()),
                    _ => None,
                })
                .collect(),
            _ => Vec::new(),
        };
        let mut fields = Vec::new();
        match (keywords.field("properties"), keywords.field("additionalProperties")) {
            (Some(Value::Object(properties)), _) if !properties.is_empty() => {
                for (field, schema) in properties {
                    let presence = if required.contains(&field.as_str()) {
                        Presence::Required
                    } else {
                        Presence::Optional
                    };
                    if let Some(value) = self.value(schema, &path.field(field), field, presence)? {
                        fields.push((field.clone(), value));
                    }
                }
            }
            (_, Some(schema @ Value::Object(_))) => {
                if let Some(value) = self.value(schema, &path.field("key"), "key", Presence::Optional)? {
                    fields.push(("key".to_owned(), value));
                }
            }
            _ => {}
        }
        Ok(Value::Object(fields))
    }
}

/// The type that a schema makes up: the first of its `type` that is not `null`, or the one its keywords imply.
fn type_of(keywords: &Value) -> &str {
    match keywords.field("type") {
        Some(Value::Text(name)) => return name,
        Some(Value::List(names)) => {
            let names = names.iter().filter_map(|name| match name {
                Value::Text(name) => Some(name.as_str()),
                _ => None,
            });
            let mut first = "null";
            for name in names {
                if name != "null" {
                    return name;
                }
                first = name;
            }
            return first;
        }
        _ => {}
    }
    let has = |names: &[&str]| names.iter().any(|name| keywords.field(name).is_some());
    if has(&["properties", "additionalProperties", "required"]) {
        "object"
    } else if has(&["items", "prefixItems"]) {
        "array"
    } else if has(&["minimum", "maximum", "multipleOf"]) {
        "number"
    } else if has(&["minLength", "maxLength", "pattern", "format"]) {
        "string"
    } else {
        "null"
    }
}

/// Whether the schema allows the value null.
fn allows_null(schema: &Value) -> bool {
    match schema.field("type") {
        Some(Value::Text(name)) => name == "null",
        Some(Value::List(names)) => names.iter().any(|name| *name == Value::from("null")),
        _ => matches!(schema, Value::Boolean(true)) || schema.field("const") == Some(&Value::Null),
    }
}

/// Whether the schema allows null and nothing else.
fn allows_only_null(schema: &Value) -> bool {
    schema.field("const") == Some(&Value::Null) || schema.field("type") == Some(&Value::from("null"))
}

/// A number within the bounds of the schema: `minimum + draw mod (maximum − minimum + 1)` with both,
/// `minimum + made` or `maximum − made` with one, and the number made without bounds with none.
fn bounded(keywords: &Value, draw: u64, made: Value) -> Value {
    let within = match (keywords.field("minimum"), keywords.field("maximum"), &made) {
        (Some(Value::Number(low)), Some(Value::Number(high)), _) => made_up::between(low, high, draw),
        (Some(Value::Number(low)), None, Value::Number(made)) => made_up::above(low, made),
        (None, Some(Value::Number(high)), Value::Number(made)) => made_up::below(high, made),
        _ => None,
    };
    within.unwrap_or(made)
}

/// The value at a JSON pointer into the document, with its escapes.
fn pointed<'a>(document: &'a Value, pointer: &str) -> Option<&'a Value> {
    if pointer.is_empty() {
        return Some(document);
    }
    let mut at = document;
    for token in pointer.strip_prefix('/')?.split('/') {
        let token = token.replace("~1", "/").replace("~0", "~");
        at = match at {
            Value::Object(_) => at.field(&token)?,
            Value::List(items) => items.get(token.parse::<usize>().ok()?)?,
            _ => return None,
        };
    }
    Some(at)
}
