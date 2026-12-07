//! The World of an environment with a broker, as the control plane shows it.
//!
//! The host hands out a World as the crate of the World has it, with the world definition that it started from, and
//! the records of a partition as a consumer reads them. The control plane has a view of its own of both, which a
//! browser builds too, and this module makes that view from what the host hands out.

use gaslightmq_control_api::clock::UtcInstant;
use gaslightmq_control_api::environment::{ListenAddress, WorldName, WorldTitle};
use gaslightmq_control_api::kernel::{BrokerId, GroupId, Offset, PartitionNumber, TopicName};
use gaslightmq_control_api::prelude::*;
use gaslightmq_schema::Format;
use gaslightmq_virtual_log::{Rate, Records, Source};
use gaslightmq_world::{Group, GroupMembers, NodeState, Partition, RecordSource, Topic, World, WorldDefinition};

/// The state of a World as the control plane shows it: the world that it started from by its name, its cluster, its
/// clock, its topics and its groups.
///
/// The World says the topics with their partitions and their logs, and the groups. The definition says where the
/// records of each topic come from, and a topic that a client created is in the World alone.
pub(crate) fn world_state(state: &gaslightmq_host::WorldState) -> WorldState {
    let world = &state.world;
    let definition = state.definition.as_deref();
    WorldState {
        world: definition.map(|definition| world_name(definition.name())),
        cluster: world.cluster_id(),
        clock: clock_state(state.clock),
        topics: world
            .topics()
            .iter()
            .map(|(name, topic)| topic_state(name, topic, definition))
            .collect(),
        groups: world
            .groups()
            .iter()
            .map(|(id, group)| group_state(id, group))
            .collect(),
    }
}

/// The clock of an environment as the control plane shows it.
pub(crate) const fn clock_state(clock: gaslightmq_host::ClockState) -> ClockState {
    ClockState {
        now: clock.now,
        at: clock.at,
        speed: clock.speed,
    }
}

/// The broker nodes of a World as the backend of its environment lists them, in the order of their IDs.
///
/// `listener` says where the endpoint of a broker listens, while it has a listener. A node of a World has no
/// address in a real cluster.
pub(crate) fn brokers(world: &World, listener: impl Fn(BrokerId) -> Option<ListenAddress>) -> Vec<BrokerStatus> {
    world
        .nodes()
        .iter()
        .map(|node| BrokerStatus {
            broker: node.id(),
            state: match node.state() {
                NodeState::Live => BrokerState::Live,
                NodeState::Unresponsive => BrokerState::Unresponsive,
                NodeState::Down => BrokerState::Down,
            },
            listener: listener(node.id()),
            address: None,
        })
        .collect()
}

/// The records of a preview as the control plane shows them: each with its key, its value and its headers decoded
/// where they can be.
pub(crate) fn previewed_records(previewed: gaslightmq_host::PreviewedRecords) -> PreviewedRecords {
    PreviewedRecords {
        log_start: previewed.log_start,
        end: previewed.end,
        records: previewed.records.into_iter().filter_map(previewed_record).collect(),
    }
}

/// The name of a world of the workspace, as the control plane holds it.
///
/// A world has a name of its own in the workspace, and both follow the rule of every name, so the text of the one is
/// always the other.
pub(crate) fn world_name(of_the_workspace: &gaslightmq_world::WorldName) -> WorldName {
    match of_the_workspace.as_str().parse() {
        Ok(name) => name,
        Err(error) => unreachable!("the name of a world is a name that the control plane carries: {error}"),
    }
}

/// The name that a request gives a new world, as the workspace holds the name of a world.
///
/// Both follow the rule of every name, so the text of the one is always the other.
pub(crate) fn world_of_the_workspace(of_the_control_plane: &WorldName) -> gaslightmq_world::WorldName {
    match of_the_control_plane.as_str().parse() {
        Ok(name) => name,
        Err(error) => unreachable!("the name of a world is a name that the workspace holds: {error}"),
    }
}

/// The title that a request gives a new world, as the workspace holds the title of a world.
///
/// Both follow the rule of every title, so the text of the one is always the other.
pub(crate) fn title_of_the_workspace(of_the_control_plane: &WorldTitle) -> gaslightmq_world::WorldTitle {
    match of_the_control_plane.as_str().parse() {
        Ok(title) => title,
        Err(error) => unreachable!("the title of a world is a title that the workspace holds: {error}"),
    }
}

/// A topic of a World: its ID, where its records come from, and its partitions in the order of their numbers.
fn topic_state(name: &TopicName, topic: &Topic, definition: Option<&WorldDefinition>) -> TopicState {
    let defined = definition
        .and_then(|definition| definition.topics().iter().find(|defined| defined.name() == name))
        .and_then(|defined| defined.records());
    // A partition number is at most `i32::MAX`, and a topic never has more partitions than there are numbers.
    let numbers = (0..).map_while(|number: u32| PartitionNumber::new(number).ok());
    TopicState {
        topic: name.clone(),
        id: topic.id(),
        records: topic_records(topic, defined),
        partitions: numbers
            .zip(topic.partitions())
            .map(|(number, partition)| partition_state(number, partition))
            .collect(),
    }
}

/// Where the records of a topic come from: what the definition says of it, when the topic is the one of the
/// definition.
///
/// A topic that a client created holds what clients produce, also under the name of a topic of the definition
/// that is gone.
fn topic_records(topic: &Topic, defined: Option<&Records>) -> TopicRecords {
    let Some(records) = defined.filter(|_| topic.source() != RecordSource::Produced) else {
        return TopicRecords::Produced;
    };
    let format = record_format(records.format());
    match records.source() {
        Source::Produced => TopicRecords::Produced,
        Source::File(file) => TopicRecords::File {
            file: file.as_str().to_owned(),
            format,
        },
        Source::Recording(recording) => TopicRecords::Recording {
            recording: recording.clone(),
        },
        Source::Virtual(made_up) => TopicRecords::Virtual {
            existing: made_up.existing(),
            arriving: made_up.arriving().map(arrival_rate),
            format,
        },
    }
}

/// How a record of a topic is written, as the control plane says it.
const fn record_format(format: Format) -> RecordFormat {
    match format {
        Format::Json => RecordFormat::Json,
        Format::Avro => RecordFormat::Avro,
        Format::Protobuf => RecordFormat::Protobuf,
    }
}

/// How many records arrive in a topic, as the control plane says it.
///
/// A world definition and the control plane write a rate the same way, `50/s`, so the text of the one is always the
/// other.
fn arrival_rate(rate: Rate) -> ArrivalRate {
    match rate.to_string().parse() {
        Ok(rate) => rate,
        Err(error) => unreachable!("the rate of a world is a rate that the control plane carries: {error}"),
    }
}

/// A partition of a topic: who leads it, its replicas, and where its log starts and ends.
fn partition_state(number: PartitionNumber, partition: &Partition) -> PartitionState {
    let log = partition.log();
    PartitionState {
        partition: number,
        leader: partition.leader(),
        epoch: partition.leader_epoch(),
        replicas: partition.replicas().to_vec(),
        in_sync: partition.in_sync_replicas().to_vec(),
        log_start: log.log_start(),
        end: log.high_watermark(),
    }
}

/// A consumer group of a World: its protocol, with the generation or the group epoch of that protocol, how many
/// members it has, its coordinator and its committed offsets.
fn group_state(id: &GroupId, group: &Group) -> GroupState {
    let (protocol, epoch, members) = match group.members() {
        None => (None, 0, 0),
        Some(GroupMembers::Classic(classic)) => (
            Some(GroupProtocol::Classic),
            classic.generation.0,
            classic.members.len(),
        ),
        Some(GroupMembers::Consumer(consumer)) => {
            (Some(GroupProtocol::Consumer), consumer.epoch.0, consumer.members.len())
        }
    };
    GroupState {
        group: id.clone(),
        protocol,
        epoch,
        members: u32::try_from(members).unwrap_or(u32::MAX),
        coordinator: group.coordinator(),
        committed: group
            .committed()
            .iter()
            .map(|(partition, committed)| CommittedOffset {
                partition: partition.clone(),
                offset: committed.offset,
            })
            .collect(),
    }
}

/// One record of a preview, or `None` for a record without an offset, which no log holds.
///
/// The value is the JSON that the format of its topic decoded it to. A value that the host did not decode, a key and
/// the value of a header are text when they are UTF-8, and their bytes otherwise.
fn previewed_record(found: gaslightmq_host::PreviewedRecord) -> Option<PreviewedRecord> {
    let record = &found.record;
    let offset = Offset::new(record.offset?.value()).ok()?;
    let decoded = found
        .decoded
        .and_then(|value| serde_json::from_str(&value.to_json()).ok())
        .map(RecordData::Json);
    Some(PreviewedRecord {
        offset,
        timestamp: record_time(record.timestamp),
        made_up: found.made_up,
        key: record.key.as_deref().map(record_data),
        value: decoded.or_else(|| record.value.as_deref().map(record_data)),
        headers: record
            .headers
            .iter()
            .map(|header| RecordHeader {
                key: header.key.clone(),
                value: header.value.as_deref().map(record_data),
            })
            .collect(),
    })
}

/// Data of a record that no format decoded: text when it is UTF-8, and its bytes otherwise.
fn record_data(bytes: &[u8]) -> RecordData {
    match std::str::from_utf8(bytes) {
        Ok(text) => RecordData::Json(text.into()),
        Err(_) => RecordData::Bytes(bytes.to_vec()),
    }
}

/// The timestamp of a record, in milliseconds since 1970, as an instant in UTC.
///
/// A client writes any timestamp it likes. One before 1970 is given as the first instant that the text of an
/// instant writes, and one after the year 9999 as the last.
fn record_time(timestamp: Option<i64>) -> UtcInstant {
    let unix_millis = u64::try_from(timestamp.unwrap_or_default()).unwrap_or_default();
    UtcInstant::new(unix_millis).unwrap_or(UtcInstant::LAST)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A timestamp that a producer of 2023 wrote, in milliseconds since 1970, and the instant that it is.
    const PLACED_AT: i64 = 1_700_000_000_000;
    const PLACED_AT_IN_UTC: &str = "2023-11-14T22:13:20.000Z";

    /// A timestamp before 1970, which Kafka writes for a record without one.
    const NO_TIMESTAMP: i64 = -1;

    /// The first instant that the text of an instant writes.
    const START_OF_1970: &str = "1970-01-01T00:00:00.000Z";

    /// The key of an order, which is text, and bytes that are no UTF-8.
    const ORDER_KEY: &str = "order-7";
    const NO_UTF8: [u8; 2] = [0xff, 0x00];

    /// The rates of two topics, as a world definition writes them, with their counts.
    const FIFTY_A_SECOND: &str = "50/s";
    const A_THOUSAND_AN_HOUR: &str = "1000/h";
    const FIFTY: u64 = 50;
    const A_THOUSAND: u64 = 1000;

    #[test]
    fn the_timestamp_of_a_record_is_an_instant_and_one_that_no_instant_writes_is_the_nearest() {
        assert_eq!(record_time(Some(PLACED_AT)).to_string(), PLACED_AT_IN_UTC);
        assert_eq!(record_time(Some(NO_TIMESTAMP)).to_string(), START_OF_1970);
        assert_eq!(record_time(None).to_string(), START_OF_1970);
        assert_eq!(record_time(Some(i64::MAX)), UtcInstant::LAST);
    }

    #[test]
    fn data_that_no_format_decoded_is_text_when_it_is_utf8_and_bytes_otherwise() {
        assert_eq!(record_data(ORDER_KEY.as_bytes()), RecordData::Json(ORDER_KEY.into()));
        assert_eq!(record_data(&NO_UTF8), RecordData::Bytes(NO_UTF8.to_vec()));
    }

    #[test]
    fn a_rate_of_a_world_is_the_rate_of_the_control_plane() {
        let fifty_a_second: Rate = FIFTY_A_SECOND.parse().expect("a rate");
        let a_thousand_an_hour: Rate = A_THOUSAND_AN_HOUR.parse().expect("a rate");

        assert_eq!(
            arrival_rate(fifty_a_second),
            ArrivalRate::new(FIFTY, RatePeriod::Second)
        );
        assert_eq!(
            arrival_rate(a_thousand_an_hour),
            ArrivalRate::new(A_THOUSAND, RatePeriod::Hour)
        );
    }
}
