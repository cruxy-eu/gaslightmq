//! The named lists of a world definition, which `{{pick}}` takes from.

use std::fmt;
use std::str::FromStr;

use gaslightmq_schema::{Number, Value};
use serde::de::{Error as _, MapAccess, SeqAccess, Visitor};
use serde::ser::{SerializeMap, SerializeSeq};

/// The name of a list of a world definition: one word, which `{{pick customers}}` names.
///
/// ```
/// use gaslightmq_virtual_log::{ListName, ListNameError};
///
/// let customers: ListName = "customers".parse()?;
/// assert_eq!(customers.as_str(), "customers");
/// assert!("two words".parse::<ListName>().is_err());
/// # Ok::<(), ListNameError>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct ListName(String);

impl ListName {
    /// Checks that the name is one word.
    ///
    /// # Errors
    ///
    /// [`ListNameError::Empty`] for no text, and [`ListNameError::NotOneWord`] for a name with white space in it.
    pub fn new(name: impl Into<String>) -> Result<Self, ListNameError> {
        let name = name.into();
        if name.is_empty() {
            return Err(ListNameError::Empty);
        }
        if name.chars().any(char::is_whitespace) {
            return Err(ListNameError::NotOneWord { name });
        }
        Ok(Self(name))
    }

    /// The name.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for ListName {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl FromStr for ListName {
    type Err = ListNameError;

    fn from_str(name: &str) -> Result<Self, Self::Err> {
        Self::new(name)
    }
}

impl TryFrom<String> for ListName {
    type Error = ListNameError;

    fn try_from(name: String) -> Result<Self, Self::Error> {
        Self::new(name)
    }
}

impl From<ListName> for String {
    fn from(name: ListName) -> Self {
        name.0
    }
}

/// What is wrong with a [`ListName`].
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ListNameError {
    /// The name has no text.
    #[error("the name of a list is empty")]
    Empty,
    /// The name has white space in it, so a placeholder cannot name it.
    #[error("the name of a list is one word, and {name:?} is not")]
    NotOneWord {
        /// The name.
        name: String,
    },
}

/// The items of a list, which `{{pick}}` takes one of: text or numbers, not both, and at least one.
///
/// ```
/// use gaslightmq_schema::Value;
/// use gaslightmq_virtual_log::{List, ListError};
///
/// let customers = List::new([Value::from("acme"), Value::from("globex")])?;
/// assert_eq!(customers.items().len(), 2);
/// assert_eq!(List::new([Value::from("acme"), Value::from(7)]), Err(ListError::Mixed));
/// # Ok::<(), ListError>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct List(Vec<Value>);

impl List {
    /// Checks the items.
    ///
    /// # Errors
    ///
    /// [`ListError::Empty`] without items, [`ListError::NeitherTextNorNumber`] for an item of another kind, and
    /// [`ListError::Mixed`] for a list of text and numbers.
    pub fn new(items: impl IntoIterator<Item = Value>) -> Result<Self, ListError> {
        let items: Vec<Value> = items.into_iter().collect();
        if items.is_empty() {
            return Err(ListError::Empty);
        }
        if let Some(index) = items
            .iter()
            .position(|item| !matches!(item, Value::Text(_) | Value::Number(_)))
        {
            return Err(ListError::NeitherTextNorNumber { index });
        }
        let texts = items.iter().filter(|item| matches!(item, Value::Text(_))).count();
        if texts != 0 && texts != items.len() {
            return Err(ListError::Mixed);
        }
        Ok(Self(items))
    }

    /// The items, in their order.
    pub fn items(&self) -> &[Value] {
        &self.0
    }
}

/// What is wrong with a [`List`].
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ListError {
    /// The list has no item.
    #[error("a list has at least one item")]
    Empty,
    /// An item is neither text nor a number.
    #[error("item {index} of the list is neither text nor a number")]
    NeitherTextNorNumber {
        /// The place of the item, counted from zero.
        index: usize,
    },
    /// The list holds text and numbers.
    #[error("a list holds text or numbers, and not both")]
    Mixed,
}

/// The named lists of a world definition: its key `lists`.
///
/// It reads from a map of names to lists, in the order of the map:
///
/// ```yaml
/// lists:
///   customers: [acme, globex, initech]
///   amounts: [5, 10, 20]
/// ```
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Lists(Vec<(ListName, List)>);

impl Lists {
    /// The lists, in their order.
    ///
    /// # Errors
    ///
    /// [`ListsError`] when two lists have one name.
    pub fn new(lists: impl IntoIterator<Item = (ListName, List)>) -> Result<Self, ListsError> {
        let mut named: Vec<(ListName, List)> = Vec::new();
        for (name, list) in lists {
            if named.iter().any(|(earlier, _)| *earlier == name) {
                return Err(ListsError { name });
            }
            named.push((name, list));
        }
        Ok(Self(named))
    }

    /// The list of that name.
    pub fn get(&self, name: &ListName) -> Option<&List> {
        self.0.iter().find(|(own, _)| own == name).map(|(_, list)| list)
    }

    /// The names and their lists, in their order.
    pub fn iter(&self) -> impl Iterator<Item = (&ListName, &List)> {
        self.0.iter().map(|(name, list)| (name, list))
    }

    /// Whether there is no list.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

/// Two lists with one name.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("two lists have the name {name}")]
pub struct ListsError {
    /// The name.
    pub name: ListName,
}

impl serde::Serialize for List {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut seq = serializer.serialize_seq(Some(self.0.len()))?;
        for item in &self.0 {
            seq.serialize_element(&crate::value_serde::Written(item))?;
        }
        seq.end()
    }
}

impl<'de> serde::Deserialize<'de> for List {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Items;

        impl<'de> Visitor<'de> for Items {
            type Value = List;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a list of text or of numbers")
            }

            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<List, A::Error> {
                let mut items = Vec::new();
                while let Some(item) = seq.next_element::<Item>()? {
                    items.push(item.0);
                }
                List::new(items).map_err(A::Error::custom)
            }
        }

        deserializer.deserialize_seq(Items)
    }
}

/// One item of a list as a definition writes it: text or a number.
struct Item(Value);

impl<'de> serde::Deserialize<'de> for Item {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct TextOrNumber;

        impl Visitor<'_> for TextOrNumber {
            type Value = Item;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("text or a number")
            }

            fn visit_str<E: serde::de::Error>(self, text: &str) -> Result<Item, E> {
                Ok(Item(Value::from(text)))
            }

            fn visit_i64<E: serde::de::Error>(self, number: i64) -> Result<Item, E> {
                Ok(Item(Value::from(number)))
            }

            fn visit_u64<E: serde::de::Error>(self, number: u64) -> Result<Item, E> {
                Ok(Item(Value::from(number)))
            }

            fn visit_f64<E: serde::de::Error>(self, number: f64) -> Result<Item, E> {
                Number::try_from(number)
                    .map(|number| Item(Value::from(number)))
                    .map_err(E::custom)
            }
        }

        deserializer.deserialize_any(TextOrNumber)
    }
}

impl serde::Serialize for Lists {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(self.0.len()))?;
        for (name, list) in &self.0 {
            map.serialize_entry(name, list)?;
        }
        map.end()
    }
}

impl<'de> serde::Deserialize<'de> for Lists {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Named;

        impl<'de> Visitor<'de> for Named {
            type Value = Lists;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a map of names to lists")
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Lists, A::Error> {
                let mut lists = Vec::new();
                while let Some((name, list)) = map.next_entry::<ListName, List>()? {
                    lists.push((name, list));
                }
                Lists::new(lists).map_err(A::Error::custom)
            }
        }

        deserializer.deserialize_map(Named)
    }
}
