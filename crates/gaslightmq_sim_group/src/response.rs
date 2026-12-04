//! The answers of the classic protocol, with the fields of the version that a request asked in.

use bytes::Bytes;
use gaslightmq_kernel::prelude::*;
use gaslightmq_wire::messages::join_group_response::JoinGroupResponseMember;
use gaslightmq_wire::messages::{JoinGroupResponse, SyncGroupResponse};
use gaslightmq_wire::protocol::StrBytes;
use gaslightmq_world::{ClassicGroup, Generation};

/// Text as the Kafka protocol carries it.
pub(crate) fn text(value: &str) -> StrBytes {
    StrBytes::from_string(value.to_owned())
}

/// A generation as the Kafka protocol writes it.
pub(crate) fn generation(generation: Generation) -> i32 {
    i32::try_from(generation.0).unwrap_or(i32::MAX)
}

/// The number that a response writes for an error, or for none.
pub(crate) fn code(error: Option<ErrorCode>) -> i16 {
    ErrorCode::to_wire(error)
}

/// The `JoinGroup` answer of an error: no generation, no protocol and no leader.
pub(crate) fn join_error(version: i16, error: ErrorCode, member: &str) -> JoinGroupResponse {
    JoinGroupResponse::default()
        .with_error_code(code(Some(error)))
        .with_generation_id(-1)
        .with_protocol_name(protocol_name(version, None))
        .with_member_id(text(member))
}

/// The `JoinGroup` answer of `member` in the current generation of `group`.
///
/// The leader learns every member with the metadata of the protocol that the group chose.
/// A leader that joins again as a static member while the group is stable keeps its assignment,
/// and `skip` tells it, from version 9, that it has nothing to assign.
pub(crate) fn join_answer(version: i16, group: &ClassicGroup, member: &MemberId, skip: bool) -> JoinGroupResponse {
    let leads = group.leader.as_ref() == Some(member);
    let members = if leads {
        group
            .members
            .iter()
            .map(|(id, joined)| {
                let metadata = group
                    .protocol
                    .as_deref()
                    .and_then(|protocol| joined.metadata(protocol))
                    .cloned()
                    .unwrap_or_default();
                JoinGroupResponseMember::default()
                    .with_member_id(text(id.as_str()))
                    .with_group_instance_id(
                        joined
                            .instance
                            .as_ref()
                            .filter(|_| version >= 5)
                            .map(|instance| text(instance.as_str())),
                    )
                    .with_metadata(metadata)
            })
            .collect()
    } else {
        Vec::new()
    };
    JoinGroupResponse::default()
        .with_generation_id(generation(group.generation))
        .with_protocol_type((version >= 7).then(|| text(&group.protocol_type)))
        .with_protocol_name(protocol_name(version, group.protocol.as_deref()))
        .with_leader(text(group.leader.as_ref().map_or("", MemberId::as_str)))
        .with_skip_assignment(version >= 9 && leads && skip)
        .with_member_id(text(member.as_str()))
        .with_members(members)
}

/// The protocol name of a `JoinGroup` answer: nullable from version 7, and an empty string before.
fn protocol_name(version: i16, protocol: Option<&str>) -> Option<StrBytes> {
    match protocol {
        Some(protocol) => Some(text(protocol)),
        None if version >= 7 => None,
        None => Some(StrBytes::default()),
    }
}

/// The `SyncGroup` answer of an error: no assignment.
pub(crate) fn sync_error(error: ErrorCode) -> SyncGroupResponse {
    SyncGroupResponse::default().with_error_code(code(Some(error)))
}

/// The `SyncGroup` answer with `assignment`, and from version 5 the protocol type and the protocol of the group.
pub(crate) fn sync_answer(version: i16, group: &ClassicGroup, assignment: Bytes) -> SyncGroupResponse {
    SyncGroupResponse::default()
        .with_protocol_type((version >= 5).then(|| text(&group.protocol_type)))
        .with_protocol_name(if version >= 5 {
            group.protocol.as_deref().map(text)
        } else {
            None
        })
        .with_assignment(assignment)
}
