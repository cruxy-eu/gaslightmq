//! The configuration of a broker.

use std::num::NonZeroU32;

/// How a broker behaves, beyond the properties of the cluster that its World holds.
///
/// Each field is a property of a broker of Kafka, with its name, its meaning, its unit and its default.
/// [`Default`] gives every property its default.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BrokerConfiguration {
    /// `max.request.partition.size.limit`: the most partitions that one `DescribeTopicPartitions` response holds.
    /// A client that asks for more gets this many, and a cursor to ask for the rest.
    pub max_request_partition_size_limit: NonZeroU32,
}

impl Default for BrokerConfiguration {
    fn default() -> Self {
        Self {
            max_request_partition_size_limit: NonZeroU32::new(2000).unwrap_or(NonZeroU32::MIN),
        }
    }
}
