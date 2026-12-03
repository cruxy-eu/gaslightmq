use crate::number::{number_sentinel, number_value};
use std::fmt;
use std::str::FromStr;

use crate::text::text_form;
use crate::uuid_text::{self, TEXT_FORM, UuidTextFault};

number_value! {
    /// The ID of a broker: the node ID that the cluster knows it by.
    ///
    /// A broker ID is between zero and [`i32::MAX`].
    ///
    /// Kafka writes "no broker" as `-1`: a partition without a leader, or a cluster without a controller.
    /// That number is not a `BrokerId`: [`from_wire`](Self::from_wire) reads it as `None`.
    ///
    /// ```
    /// use gaslightmq_kernel::prelude::*;
    ///
    /// let leader = BrokerId::from_wire(2)?;
    /// assert_eq!(leader, Some(BrokerId::from(2)));
    /// assert_eq!(BrokerId::from_wire(-1)?, None);
    /// # Ok::<(), BrokerIdError>(())
    /// ```
    BrokerId, BrokerIdError, "broker ID", value: u32, wire: i32, small: u16
}

number_sentinel!(BrokerId, BrokerIdError, "broker ID", wire: i32, none: "\"no broker\"");

number_value! {
    /// The epoch of a partition's leader.
    ///
    /// Every election of a leader gives the partition the next epoch.
    /// A leader epoch is between zero and [`i32::MAX`].
    ///
    /// Kafka writes "unknown epoch" as `-1`.
    /// That number is not a `LeaderEpoch`: [`from_wire`](Self::from_wire) reads it as `None`.
    ///
    /// ```
    /// use gaslightmq_kernel::prelude::*;
    ///
    /// let epoch = LeaderEpoch::from(7);
    /// assert_eq!(epoch.checked_next(), Some(LeaderEpoch::from(8)));
    /// assert_eq!(LeaderEpoch::from_wire(-1)?, None);
    /// # Ok::<(), LeaderEpochError>(())
    /// ```
    LeaderEpoch, LeaderEpochError, "leader epoch", value: u32, wire: i32, small: u16
}

number_sentinel!(LeaderEpoch, LeaderEpochError, "leader epoch", wire: i32, none: "\"unknown epoch\"");

impl LeaderEpoch {
    /// The epoch after this one, or `None` when this is the highest epoch.
    pub fn checked_next(self) -> Option<Self> {
        self.0.checked_add(1).and_then(|value| Self::new(value).ok())
    }
}

/// The ID of a cluster: the UUID that Kafka gives a cluster, as `Metadata` and `DescribeCluster` answer with it.
///
/// The text form is the one Kafka's own tools print: 22 characters of URL-safe base64, as a [`TopicId`](crate::TopicId)
/// has it.
///
/// ```
/// use gaslightmq_kernel::prelude::*;
///
/// let cluster: ClusterId = "Zm9vYmFyYmF6cXV4MTIzNA".parse()?;
/// assert_eq!(cluster.as_bytes(), b"foobarbazqux1234");
/// assert_eq!(cluster, ClusterId::from_bytes(*b"foobarbazqux1234"));
/// assert_eq!(cluster.to_string(), "Zm9vYmFyYmF6cXV4MTIzNA");
/// assert!("orders-cluster".parse::<ClusterId>().is_err());
/// # Ok::<(), ClusterIdError>(())
/// ```
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ClusterId([u8; 16]);

impl ClusterId {
    /// The cluster ID of these 16 bytes, in the order Kafka writes them.
    pub const fn from_bytes(bytes: [u8; 16]) -> Self {
        Self(bytes)
    }

    /// The 16 bytes of the UUID, in the order Kafka writes them.
    pub const fn as_bytes(&self) -> &[u8; 16] {
        &self.0
    }
}

impl From<[u8; 16]> for ClusterId {
    fn from(bytes: [u8; 16]) -> Self {
        Self(bytes)
    }
}

impl From<ClusterId> for [u8; 16] {
    fn from(id: ClusterId) -> Self {
        id.0
    }
}

/// Reads the text form: 22 characters of URL-safe base64 without padding.
impl FromStr for ClusterId {
    type Err = ClusterIdError;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        uuid_text::read(text).map(Self).map_err(|fault| match fault {
            UuidTextFault::Empty => ClusterIdError::Empty,
            UuidTextFault::InvalidCharacter { character, position } => ClusterIdError::InvalidCharacter {
                input: text.to_owned(),
                character,
                position,
            },
            UuidTextFault::Malformed => ClusterIdError::Malformed { input: text.to_owned() },
        })
    }
}

/// Writes the text form: 22 characters of URL-safe base64 without padding.
impl fmt::Display for ClusterId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        uuid_text::write(&self.0, f)
    }
}

impl fmt::Debug for ClusterId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ClusterId({self})")
    }
}

text_form!(ClusterId, ClusterIdError);

/// Why a text is not a [`ClusterId`].
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ClusterIdError {
    /// The text has no characters.
    #[error("cluster ID is empty")]
    Empty,
    /// The text has a character that URL-safe base64 does not have.
    /// `position` counts characters from zero.
    #[error("cluster ID {input:?} has the invalid character {character:?} at position {position}")]
    InvalidCharacter {
        input: String,
        character: char,
        position: usize,
    },
    /// The text is not 22 characters of URL-safe base64 that stand for 16 bytes.
    #[error("cluster ID {input:?} does not have the form {TEXT_FORM}")]
    Malformed { input: String },
}

#[cfg(test)]
mod tests {
    use super::*;

    const MAX: u32 = i32::MAX as u32;

    #[test]
    fn a_broker_id_is_between_zero_and_the_highest_i32() {
        assert_eq!(BrokerId::new(0).map(BrokerId::value), Ok(0));
        assert_eq!(BrokerId::new(MAX).map(BrokerId::value), Ok(MAX));
        assert_eq!(
            BrokerId::new(MAX + 1),
            Err(BrokerIdError::TooLarge {
                value: u64::from(MAX) + 1,
                max: u64::from(MAX)
            })
        );
    }

    #[test]
    fn a_broker_id_converts_from_and_to_every_raw_type() {
        let broker = BrokerId::new(2).unwrap();

        assert_eq!(BrokerId::from(2_u16), broker);
        assert_eq!(BrokerId::try_from(2_u32), Ok(broker));
        assert_eq!(BrokerId::try_from(2_i32), Ok(broker));
        assert_eq!(BrokerId::try_from(-1_i32), Err(BrokerIdError::Negative { value: -1 }));
        assert!(BrokerId::try_from(u32::MAX).is_err());
        assert_eq!(broker.value(), 2);
        assert_eq!(u32::from(broker), 2);
        assert_eq!(i32::from(broker), 2);
        assert_eq!(i32::from(BrokerId::new(MAX).unwrap()), i32::MAX);
    }

    #[test]
    fn the_wire_writes_no_broker_as_minus_one() {
        assert_eq!(BrokerId::from_wire(-1), Ok(None));
        assert_eq!(BrokerId::from_wire(0), Ok(Some(BrokerId::from(0))));
        assert_eq!(BrokerId::from_wire(-2), Err(BrokerIdError::Negative { value: -2 }));
        assert_eq!(BrokerId::to_wire(None), -1);
        assert_eq!(BrokerId::to_wire(Some(BrokerId::from(2))), 2);
    }

    #[test]
    fn a_broker_id_reads_and_prints_decimal_digits() {
        assert_eq!("2".parse::<BrokerId>(), Ok(BrokerId::from(2)));
        assert_eq!(BrokerId::from(2).to_string(), "2");
        assert_eq!(
            "broker 2".parse::<BrokerId>(),
            Err(BrokerIdError::NotANumber {
                input: "broker 2".into()
            })
        );
        assert_eq!(
            "2147483648".parse::<BrokerId>(),
            Err(BrokerIdError::TooLarge {
                value: 2_147_483_648,
                max: 2_147_483_647
            })
        );
    }

    #[test]
    fn a_leader_epoch_is_between_zero_and_the_highest_i32() {
        assert_eq!(LeaderEpoch::new(MAX).map(LeaderEpoch::value), Ok(MAX));
        assert_eq!(
            LeaderEpoch::new(MAX + 1),
            Err(LeaderEpochError::TooLarge {
                value: u64::from(MAX) + 1,
                max: u64::from(MAX)
            })
        );
    }

    #[test]
    fn a_leader_epoch_converts_from_and_to_every_raw_type() {
        let epoch = LeaderEpoch::new(7).unwrap();

        assert_eq!(LeaderEpoch::from(7_u16), epoch);
        assert_eq!(LeaderEpoch::try_from(7_u32), Ok(epoch));
        assert_eq!(LeaderEpoch::try_from(7_i32), Ok(epoch));
        assert_eq!(
            LeaderEpoch::try_from(-1_i32),
            Err(LeaderEpochError::Negative { value: -1 })
        );
        assert_eq!(u32::from(epoch), 7);
        assert_eq!(i32::from(epoch), 7);
    }

    #[test]
    fn the_wire_writes_an_unknown_epoch_as_minus_one() {
        assert_eq!(LeaderEpoch::from_wire(-1), Ok(None));
        assert_eq!(LeaderEpoch::from_wire(7), Ok(Some(LeaderEpoch::from(7))));
        assert_eq!(
            LeaderEpoch::from_wire(-7),
            Err(LeaderEpochError::Negative { value: -7 })
        );
        assert_eq!(LeaderEpoch::to_wire(None), -1);
        assert_eq!(LeaderEpoch::to_wire(Some(LeaderEpoch::from(7))), 7);
    }

    #[test]
    fn a_leader_epoch_reads_and_prints_decimal_digits() {
        assert_eq!("7".parse::<LeaderEpoch>(), Ok(LeaderEpoch::from(7)));
        assert_eq!(LeaderEpoch::from(7).to_string(), "7");
    }

    #[test]
    fn a_leader_epoch_has_a_next_one_until_the_highest() {
        assert_eq!(LeaderEpoch::from(0).checked_next(), Some(LeaderEpoch::from(1)));
        assert_eq!(LeaderEpoch::new(MAX).unwrap().checked_next(), None);
        assert!(LeaderEpoch::from(7) < LeaderEpoch::from(8));
    }

    #[test]
    fn a_cluster_id_reads_and_writes_the_text_that_kafka_prints() {
        for text in [
            "IIRwvEHWSnmOoTQDJ1KZNw",
            "BdoTmaWXRK-i_lgFwYKMMg",
            "AAAAAAAAAAAAAAAAAAAAAA",
        ] {
            let cluster: ClusterId = text.parse().unwrap();
            assert_eq!(cluster.to_string(), text);
            assert_eq!(ClusterId::from_bytes(*cluster.as_bytes()), cluster);
        }
        let spec: ClusterId = "IIRwvEHWSnmOoTQDJ1KZNw".parse().unwrap();
        assert_eq!(
            u128::from_be_bytes(spec.into()),
            0x2084_70bc_41d6_4a79_8ea1_3403_2752_9937
        );
    }

    #[test]
    fn a_text_that_is_no_cluster_id_says_why() {
        let input = |text: &str| text.to_owned();
        assert_eq!("".parse::<ClusterId>(), Err(ClusterIdError::Empty));
        assert_eq!(
            "IIRwvEHWSnmOoTQDJ1KZN+".parse::<ClusterId>(),
            Err(ClusterIdError::InvalidCharacter {
                input: input("IIRwvEHWSnmOoTQDJ1KZN+"),
                character: '+',
                position: 21
            })
        );
        for text in [
            "IIRwvEHWSnmOoTQDJ1KZN",
            "IIRwvEHWSnmOoTQDJ1KZNwA",
            "IIRwvEHWSnmOoTQDJ1KZNx",
        ] {
            assert_eq!(
                text.parse::<ClusterId>(),
                Err(ClusterIdError::Malformed { input: input(text) }),
                "{text}"
            );
        }
        assert_eq!(
            "orders".parse::<ClusterId>().unwrap_err().to_string(),
            "cluster ID \"orders\" does not have the form 22 characters of URL-safe base64"
        );
    }
}
