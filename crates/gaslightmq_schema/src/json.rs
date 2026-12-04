//! JSON text: read into a [`Value`] and written from one.
//!
//! The crate reads JSON itself, because a value keeps what a JSON library drops:
//! the text of a number, such as the two decimals of `5.00`, and the order of the keys of an object.

use std::fmt::Write;

use crate::value::{Number, Value};

/// What JSON text a value reads from: how deep its arrays and objects nest.
///
/// A value is read, written and dropped by functions that call themselves, so a text that nests deeper than the
/// stack holds would end the process. A limit refuses such a text before it is read.
///
/// ```
/// use gaslightmq_schema::{JsonLimits, Value};
///
/// let shallow = JsonLimits { nesting: 1 };
/// assert!(Value::from_json_within("[1, 2]", shallow).is_ok());
/// assert!(Value::from_json_within("[[1], 2]", shallow).is_err());
/// assert_eq!(JsonLimits::default().nesting, 128);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct JsonLimits {
    /// How many arrays and objects nest inside each other at most. 128 until someone sets it, as `serde_json` reads.
    pub nesting: usize,
}

impl Default for JsonLimits {
    fn default() -> Self {
        Self { nesting: 128 }
    }
}

/// Text that is no JSON, or no JSON that a value holds.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("not JSON at byte {at}: {problem}")]
pub struct JsonError {
    /// The byte of the text at which it stops being JSON, counted from zero.
    pub at: usize,
    /// What is wrong there.
    pub problem: String,
}

pub(crate) fn read(text: &str, limits: JsonLimits) -> Result<Value, JsonError> {
    let mut reader = Reader {
        bytes: text.as_bytes(),
        at: 0,
        nesting: limits.nesting,
    };
    reader.skip_space();
    let value = reader.value(0)?;
    reader.skip_space();
    if reader.at < reader.bytes.len() {
        return Err(reader.error("there is text after the value"));
    }
    Ok(value)
}

/// Whether the whole text is a number as JSON writes one.
pub(crate) fn is_number(text: &str) -> bool {
    let mut reader = Reader {
        bytes: text.as_bytes(),
        at: 0,
        nesting: 0,
    };
    reader.number_end().is_some_and(|end| end == text.len())
}

struct Reader<'a> {
    bytes: &'a [u8],
    at: usize,
    /// How deep arrays and objects nest at most.
    nesting: usize,
}

impl Reader<'_> {
    fn error(&self, problem: &str) -> JsonError {
        JsonError {
            at: self.at,
            problem: problem.to_owned(),
        }
    }

    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.at).copied()
    }

    fn skip_space(&mut self) {
        while matches!(self.peek(), Some(b' ' | b'\t' | b'\n' | b'\r')) {
            self.at += 1;
        }
    }

    fn expect(&mut self, byte: u8, problem: &str) -> Result<(), JsonError> {
        if self.peek() == Some(byte) {
            self.at += 1;
            Ok(())
        } else {
            Err(self.error(problem))
        }
    }

    fn word(&mut self, word: &str, value: Value) -> Result<Value, JsonError> {
        if self.bytes[self.at..].starts_with(word.as_bytes()) {
            self.at += word.len();
            Ok(value)
        } else {
            Err(self.error("no value starts here"))
        }
    }

    fn value(&mut self, depth: usize) -> Result<Value, JsonError> {
        match self.peek() {
            Some(b'{') => self.object(depth + 1),
            Some(b'[') => self.list(depth + 1),
            Some(b'"') => Ok(Value::Text(self.string()?)),
            Some(b't') => self.word("true", Value::Boolean(true)),
            Some(b'f') => self.word("false", Value::Boolean(false)),
            Some(b'n') => self.word("null", Value::Null),
            Some(b'-' | b'0'..=b'9') => {
                let start = self.at;
                let end = self.number_end().ok_or_else(|| self.error("no number starts here"))?;
                let text = String::from_utf8_lossy(&self.bytes[start..end]);
                Ok(Value::Number(
                    Number::new(text).map_err(|_| self.error("no number starts here"))?,
                ))
            }
            Some(_) => Err(self.error("no value starts here")),
            None => Err(self.error("the text ends before a value")),
        }
    }

    fn nest(&self, depth: usize) -> Result<(), JsonError> {
        if depth > self.nesting {
            Err(self.error(&format!("arrays and objects nest deeper than {}", self.nesting)))
        } else {
            Ok(())
        }
    }

    fn object(&mut self, depth: usize) -> Result<Value, JsonError> {
        self.nest(depth)?;
        self.at += 1;
        let mut fields: Vec<(String, Value)> = Vec::new();
        self.skip_space();
        if self.peek() == Some(b'}') {
            self.at += 1;
            return Ok(Value::Object(fields));
        }
        loop {
            self.skip_space();
            if self.peek() != Some(b'"') {
                return Err(self.error("a key is not in quotes"));
            }
            let key_at = self.at;
            let key = self.string()?;
            if fields.iter().any(|(own, _)| *own == key) {
                return Err(JsonError {
                    at: key_at,
                    problem: format!("the key {key:?} appears twice"),
                });
            }
            self.skip_space();
            self.expect(b':', "no colon follows the key")?;
            self.skip_space();
            let value = self.value(depth)?;
            fields.push((key, value));
            self.skip_space();
            match self.peek() {
                Some(b',') => self.at += 1,
                Some(b'}') => {
                    self.at += 1;
                    return Ok(Value::Object(fields));
                }
                _ => return Err(self.error("neither a comma nor the end of the object follows")),
            }
        }
    }

    fn list(&mut self, depth: usize) -> Result<Value, JsonError> {
        self.nest(depth)?;
        self.at += 1;
        let mut items = Vec::new();
        self.skip_space();
        if self.peek() == Some(b']') {
            self.at += 1;
            return Ok(Value::List(items));
        }
        loop {
            self.skip_space();
            items.push(self.value(depth)?);
            self.skip_space();
            match self.peek() {
                Some(b',') => self.at += 1,
                Some(b']') => {
                    self.at += 1;
                    return Ok(Value::List(items));
                }
                _ => return Err(self.error("neither a comma nor the end of the array follows")),
            }
        }
    }

    /// Reads a string from its opening quote on.
    fn string(&mut self) -> Result<String, JsonError> {
        self.at += 1;
        let mut text = String::new();
        loop {
            let start = self.at;
            while let Some(byte) = self.peek() {
                if byte == b'"' || byte == b'\\' || byte < 0x20 {
                    break;
                }
                self.at += 1;
            }
            // The text came in as `str`, and a run stops only at an ASCII byte, so the run is whole UTF-8.
            text.push_str(&String::from_utf8_lossy(&self.bytes[start..self.at]));
            match self.peek() {
                Some(b'"') => {
                    self.at += 1;
                    return Ok(text);
                }
                Some(b'\\') => {
                    self.at += 1;
                    text.push(self.escape()?);
                }
                Some(_) => return Err(self.error("a control character stands inside a string")),
                None => return Err(self.error("the text ends inside a string")),
            }
        }
    }

    fn escape(&mut self) -> Result<char, JsonError> {
        let escaped = match self.peek() {
            Some(b'"') => '"',
            Some(b'\\') => '\\',
            Some(b'/') => '/',
            Some(b'b') => '\u{8}',
            Some(b'f') => '\u{c}',
            Some(b'n') => '\n',
            Some(b'r') => '\r',
            Some(b't') => '\t',
            Some(b'u') => {
                self.at += 1;
                let first = self.hex()?;
                if (0xD800..0xDC00).contains(&first) {
                    if !self.bytes[self.at..].starts_with(b"\\u") {
                        return Err(self.error("half a surrogate pair stands alone"));
                    }
                    self.at += 2;
                    let second = self.hex()?;
                    if !(0xDC00..0xE000).contains(&second) {
                        return Err(self.error("half a surrogate pair stands alone"));
                    }
                    let code = 0x10000 + ((first - 0xD800) << 10) + (second - 0xDC00);
                    return char::from_u32(code).ok_or_else(|| self.error("the escape is no character"));
                }
                return char::from_u32(first).ok_or_else(|| self.error("half a surrogate pair stands alone"));
            }
            _ => return Err(self.error("JSON has no such escape")),
        };
        self.at += 1;
        Ok(escaped)
    }

    fn hex(&mut self) -> Result<u32, JsonError> {
        let digits = self
            .bytes
            .get(self.at..self.at + 4)
            .ok_or_else(|| self.error("four hexadecimal digits do not follow"))?;
        let digits = std::str::from_utf8(digits).map_err(|_| self.error("four hexadecimal digits do not follow"))?;
        let code = u32::from_str_radix(digits, 16).map_err(|_| self.error("four hexadecimal digits do not follow"))?;
        if !digits.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            return Err(self.error("four hexadecimal digits do not follow"));
        }
        self.at += 4;
        Ok(code)
    }

    /// The end of the number that starts here: `-?(0|[1-9][0-9]*)(\.[0-9]+)?([eE][+-]?[0-9]+)?`.
    fn number_end(&mut self) -> Option<usize> {
        let mut at = self.at;
        let digit = |at: usize| self.bytes.get(at).is_some_and(u8::is_ascii_digit);
        let digits = |mut at: usize| {
            let start = at;
            while digit(at) {
                at += 1;
            }
            (at > start).then_some(at)
        };
        if self.bytes.get(at) == Some(&b'-') {
            at += 1;
        }
        at = if self.bytes.get(at) == Some(&b'0') {
            at + 1
        } else {
            digits(at)?
        };
        if self.bytes.get(at) == Some(&b'.') {
            at = digits(at + 1)?;
        }
        if matches!(self.bytes.get(at), Some(b'e' | b'E')) {
            at += 1;
            if matches!(self.bytes.get(at), Some(b'+' | b'-')) {
                at += 1;
            }
            at = digits(at)?;
        }
        self.at = at;
        Some(at)
    }
}

/// The document with the keys of every object in the order of their bytes.
#[cfg(any(feature = "json", feature = "avro"))]
pub(crate) fn sorted(value: &Value) -> Value {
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

pub(crate) fn write(value: &Value) -> String {
    let mut out = String::new();
    write_value(value, &mut out);
    out
}

fn write_value(value: &Value, out: &mut String) {
    match value {
        Value::Null => out.push_str("null"),
        Value::Boolean(true) => out.push_str("true"),
        Value::Boolean(false) => out.push_str("false"),
        Value::Number(number) => out.push_str(number.as_str()),
        Value::Text(text) => write_string(text.chars(), out),
        Value::Bytes(bytes) => write_string(bytes.iter().map(|&byte| char::from(byte)), out),
        Value::List(items) => {
            out.push('[');
            for (index, item) in items.iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                write_value(item, out);
            }
            out.push(']');
        }
        Value::Object(fields) => {
            out.push('{');
            for (index, (name, field)) in fields.iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                write_string(name.chars(), out);
                out.push(':');
                write_value(field, out);
            }
            out.push('}');
        }
    }
}

fn write_string(characters: impl Iterator<Item = char>, out: &mut String) {
    out.push('"');
    for character in characters {
        match character {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\u{8}' => out.push_str("\\b"),
            '\u{c}' => out.push_str("\\f"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            control if u32::from(control) < 0x20 => {
                let _ = write!(out, "\\u{:04x}", u32::from(control));
            }
            other => out.push(other),
        }
    }
    out.push('"');
}
