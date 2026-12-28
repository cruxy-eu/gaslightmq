//! The APIs of streams groups. A heartbeat and an update of a topology fail as a whole, and a description fails for
//! each group that it names.

use gaslightmq_wire::messages::{
    StreamsGroupDescribeRequest, StreamsGroupDescribeResponse, StreamsGroupHeartbeatRequest,
    StreamsGroupTopologyDescriptionUpdateRequest, streams_group_describe_response,
};

use super::fails_as_a_whole;
use crate::body::{Editable, Verdict};

fails_as_a_whole!(
    StreamsGroupHeartbeatRequest,
    StreamsGroupTopologyDescriptionUpdateRequest
);

impl Editable for StreamsGroupDescribeRequest {
    fn failed(&self, _version: i16, verdict: &Verdict<'_>) -> StreamsGroupDescribeResponse {
        let groups = self.group_ids.iter().map(|group| {
            streams_group_describe_response::DescribedGroup::default()
                .with_group_id(group.clone())
                .with_error_code(verdict.call())
        });
        StreamsGroupDescribeResponse::default().with_groups(groups.collect())
    }
}
