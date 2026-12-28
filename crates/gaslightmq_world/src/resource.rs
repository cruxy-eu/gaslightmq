//! The name of a resource that is a broker, as `DescribeConfigs` of Kafka reads it.

use std::str::FromStr;

use crate::number::int_of;

/// The name of a resource that is a broker: the ID of the broker, as Kafka reads it from the text of the name.
///
/// Kafka reads the ID as Java reads a whole number: a sign or none, and then digits of any script, as `١٢` is 12.
/// It reads no white space around the number. The ID may be one that no broker has.
///
/// ```
/// use gaslightmq_world::{BrokerResourceName, BrokerResourceNameError};
///
/// assert_eq!(BrokerResourceName::new("+12")?.id(), 12);
/// assert_eq!(BrokerResourceName::new("١٢")?.id(), 12);
/// assert_eq!(
///     BrokerResourceName::new(" 12").map_err(|error| error.to_string()),
///     Err("Broker id must be an integer, but it is:  12".to_owned()),
/// );
/// # Ok::<(), BrokerResourceNameError>(())
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct BrokerResourceName(i32);

impl BrokerResourceName {
    /// Read the ID of a broker from `name`.
    ///
    /// # Errors
    ///
    /// [`BrokerResourceNameError::NotAnInteger`] for a text that Kafka reads no ID from.
    pub fn new(name: &str) -> Result<Self, BrokerResourceNameError> {
        int_of(name)
            .map(Self)
            .ok_or_else(|| BrokerResourceNameError::NotAnInteger { input: name.to_owned() })
    }

    /// The ID that the name writes. It may be below zero, which the ID of no broker is.
    pub fn id(self) -> i32 {
        self.0
    }
}

impl FromStr for BrokerResourceName {
    type Err = BrokerResourceNameError;

    fn from_str(name: &str) -> Result<Self, Self::Err> {
        Self::new(name)
    }
}

/// Why a text is no name of a resource that is a broker, in the words of Kafka.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum BrokerResourceNameError {
    /// The text is no whole number as Kafka reads one, or a number that is too large for an ID.
    #[error("Broker id must be an integer, but it is: {input}")]
    NotAnInteger { input: String },
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_name_is_an_id_as_java_reads_a_whole_number() {
        for (name, id) in [
            ("1", 1),
            ("+1", 1),
            ("-1", -1),
            ("007", 7),
            ("١٢", 12),
            ("2147483647", i32::MAX),
        ] {
            assert_eq!(
                BrokerResourceName::new(name).map(BrokerResourceName::id),
                Ok(id),
                "{name}"
            );
        }
        assert_eq!("9".parse::<BrokerResourceName>().map(BrokerResourceName::id), Ok(9));
    }

    #[test]
    fn a_text_that_java_reads_no_whole_number_from_is_no_name() {
        for name in ["", "one", " 1", "1 ", "1.0", "+", "2147483648"] {
            assert_eq!(
                BrokerResourceName::new(name),
                Err(BrokerResourceNameError::NotAnInteger { input: name.to_owned() }),
                "{name:?}"
            );
        }
    }
}
