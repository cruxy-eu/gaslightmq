//! The deriving function: every value of a World that looks random comes from it.
//!
//! It is frozen. People keep the data that it gives, so a change of a single bit here changes their records.
//! The golden vectors of `world.md` hold it to its definition.

use std::fmt;

use gaslightmq_kernel::prelude::*;
use gaslightmq_schema::ValuePath;

/// One step of the `SplitMix64` generator: `mix(x)` of the deriving function.
///
/// Every sum and product wraps around.
pub(crate) const fn mix(x: u64) -> u64 {
    let mut z = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

/// FNV-1a at 64 bits over the bytes of the text in UTF-8: `hash(text)` of the deriving function.
pub(crate) fn hash(text: &str) -> u64 {
    text.bytes().fold(0xCBF2_9CE4_8422_2325, |hash, byte| {
        (hash ^ u64::from(byte)).wrapping_mul(0x0000_0100_0000_01B3)
    })
}

/// `derive(a, b, c, …)` of the deriving function: `mix` of the first number, and then `mix` of the result xor each
/// next one.
pub(crate) fn derive(first: u64, rest: &[u64]) -> u64 {
    rest.iter().fold(mix(first), |derived, next| mix(derived ^ next))
}

/// The seed of a World: the `seed` of its definition, from which everything that it makes up derives.
///
/// The seed of a World is its own, so the seed of a scenario does not change the data.
/// A definition without one has the seed 0.
///
/// ```
/// use gaslightmq_kernel::prelude::*;
/// use gaslightmq_virtual_log::Seed;
///
/// let orders = TopicName::new("orders").expect("a topic name");
/// let record = Seed::new(7).record(&orders, PartitionNumber::from(0), Offset::ZERO);
/// assert_eq!(record.value(), 0x0082_48fe_4115_e614);
/// ```
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
#[serde(transparent)]
pub struct Seed(u64);

impl Seed {
    /// The seed of that number.
    pub const fn new(seed: u64) -> Self {
        Self(seed)
    }

    /// The number of the seed.
    pub const fn value(self) -> u64 {
        self.0
    }

    /// The number of the record at that offset of that partition of the topic:
    /// `derive(seed, hash(topic), partition, offset)`.
    pub fn record(self, topic: &TopicName, partition: PartitionNumber, offset: Offset) -> RecordNumber {
        RecordNumber(derive(
            self.0,
            &[hash(topic.as_str()), u64::from(partition.value()), offset.value()],
        ))
    }

    /// The ID of a topic of that name, when the World had `earlier` topics of that name before this one:
    /// sixteen bytes from `derive(seed, hash("topic-id"), hash(name), earlier)`, as `{{uuid}}` writes them.
    ///
    /// `None` in the one case out of 2¹²² in which the sixteen bytes are all zero, which Kafka reads as no topic ID.
    pub fn topic_id(self, topic: &TopicName, earlier: u64) -> Option<TopicId> {
        let draw = derive(self.0, &[hash("topic-id"), hash(topic.as_str()), earlier]);
        TopicId::from_wire(uuid_bytes(draw))
    }

    /// The ID of the cluster of the world of that name, or of a world without a name:
    /// `derive(seed, hash("cluster-id"), hash(name))`, as `{{uuid}}` writes them, with the empty text for no name.
    ///
    /// Kafka writes them in base64 for URLs, without padding.
    pub fn cluster_id(self, world: Option<&str>) -> ClusterId {
        ClusterId::from_bytes(uuid_bytes(derive(
            self.0,
            &[hash("cluster-id"), hash(world.unwrap_or(""))],
        )))
    }
}

impl From<u64> for Seed {
    fn from(seed: u64) -> Self {
        Self(seed)
    }
}

impl fmt::Display for Seed {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}", self.0)
    }
}

/// The number of one record of a topic, from which every value of the record draws:
/// `record` of the deriving function.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct RecordNumber(u64);

impl RecordNumber {
    /// The number.
    pub const fn value(self) -> u64 {
        self.0
    }

    /// The draw of a placeholder at the place `path` of the record, as the `ordinal` placeholder of its string,
    /// counted from zero: `derive(record xor hash(path), ordinal)`.
    ///
    /// The path of the key is `key`, and that of a template that is one string is the empty text.
    pub fn draw(self, path: &ValuePath, ordinal: u64) -> u64 {
        derive(self.0 ^ hash(path.as_str()), &[ordinal])
    }
}

/// Sixteen bytes, `draw` and then `mix(draw)`, each with its highest byte first, with the version 4 and the variant
/// of RFC 4122.
pub(crate) fn uuid_bytes(draw: u64) -> [u8; 16] {
    let mut bytes = [0_u8; 16];
    bytes[..8].copy_from_slice(&draw.to_be_bytes());
    bytes[8..].copy_from_slice(&mix(draw).to_be_bytes());
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    bytes
}

/// The sixteen bytes of [`uuid_bytes`] in lower-case hexadecimal, as `8-4-4-4-12` digits.
pub(crate) fn uuid_text(draw: u64) -> String {
    let bytes = uuid_bytes(draw);
    let mut text = String::with_capacity(36);
    for (index, byte) in bytes.iter().enumerate() {
        if matches!(index, 4 | 6 | 8 | 10) {
            text.push('-');
        }
        text.push(char::from(HEX[usize::from(byte >> 4)]));
        text.push(char::from(HEX[usize::from(byte & 0x0f)]));
    }
    text
}

const HEX: &[u8; 16] = b"0123456789abcdef";

#[cfg(test)]
mod tests {
    use super::*;

    /// The golden vectors of `mix` and `hash` in `world.md` § Golden vectors.
    #[test]
    fn mix_and_hash_give_their_golden_values() {
        assert_eq!(mix(0), 0xe220_a839_7b1d_cdaf);
        assert_eq!(mix(7), 0x63cb_e1e4_5932_0dd7);
        assert_eq!(hash(""), 0xcbf2_9ce4_8422_2325);
        assert_eq!(hash("a"), 0xaf63_dc4c_8601_ec8c);
        assert_eq!(hash("orders"), 0x0012_5d92_50be_8b4c);
        assert_eq!(hash("/customer"), 0x6928_8b51_82c7_d486);
        assert_eq!(hash("/amount"), 0x50fa_8430_56a7_cde2);
        assert_eq!(hash("key"), 0x3dc9_4a19_365b_10ec);
        assert_eq!(
            mix(0x1348_35d8_ae1b_e024),
            0x8013_15df_79dd_153b,
            "mix of the draw of `/ref`"
        );
    }

    #[test]
    fn derive_mixes_each_next_number_in() {
        assert_eq!(derive(7, &[]), mix(7));
        assert_eq!(derive(7, &[2, 3]), mix(mix(mix(7) ^ 2) ^ 3));
    }
}
