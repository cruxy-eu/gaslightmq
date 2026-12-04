//! What the broker routes to the log of its cluster: Produce, Fetch, `ListOffsets`, `OffsetForLeaderEpoch`,
//! `DeleteRecords` and `InitProducerId`, and the Fetches that wait.

use std::collections::BTreeSet;

use gaslightmq_kernel::prelude::*;
use gaslightmq_sim_log::{Asked, FetchWait, Fetched};
use gaslightmq_wire::messages::{
    ApiKey, DeleteRecordsRequest, FetchRequest, FetchResponse, InitProducerIdRequest, ListOffsetsRequest,
    OffsetForLeaderEpochRequest, ProduceRequest, ProduceResponse, fetch_response, produce_response,
};
use gaslightmq_wire::{Request, Response};
use gaslightmq_world::{NodeState, World};

use crate::answer::{Reply, Unanswered};
use crate::broker::{Broker, Output, Waiting};
use crate::cluster::text;
use crate::timers::Holder;

/// The first version of Fetch whose response names the endpoints of the leaders that it names.
const FETCH_NODE_ENDPOINTS: i16 = 16;
/// The first version of Produce whose response names the endpoints of the leaders that it names.
const PRODUCE_NODE_ENDPOINTS: i16 = 10;
/// The `acks` of a Produce that expects no response.
const NO_ACKS: i16 = 0;
/// The first version of Produce that names a topic by its ID.
const PRODUCE_TOPIC_IDS: i16 = 13;

/// A Fetch that waits: the request, to answer at its version, and what the log keeps of it.
#[derive(Debug)]
pub(crate) struct WaitingFetch {
    pub(crate) request: Request,
    pub(crate) wait: FetchWait,
}

impl Broker {
    /// The answer of `node` to a request of the log, now or later.
    pub(crate) fn answer_about_the_log(
        &mut self,
        node: BrokerId,
        holder: Holder,
        request: &Request,
    ) -> Result<Reply, Unanswered> {
        let api = request.api();
        let asked = Asked {
            node,
            version: api.version,
            at: self.clock_now(),
        };
        match api.known() {
            Some(ApiKey::Produce) => self.produce(asked, request),
            Some(ApiKey::Fetch) => self.fetch(asked, holder, request),
            Some(ApiKey::ListOffsets) => {
                let body: ListOffsetsRequest = request.body().map_err(Unanswered::closed)?;
                let response = self.log.list_offsets(&mut self.world, asked, &body);
                request
                    .response(&response)
                    .map(Reply::Now)
                    .map_err(Unanswered::not_built)
            }
            Some(ApiKey::OffsetForLeaderEpoch) => {
                let body: OffsetForLeaderEpochRequest = request.body().map_err(Unanswered::closed)?;
                let response = self.log.offset_for_leader_epoch(&mut self.world, asked, &body);
                request
                    .response(&response)
                    .map(Reply::Now)
                    .map_err(Unanswered::not_built)
            }
            Some(ApiKey::DeleteRecords) => {
                let body: DeleteRecordsRequest = request.body().map_err(Unanswered::closed)?;
                let response = self.log.delete_records(&mut self.world, asked, &body);
                // A log that starts later can end the wait of a Fetch with OFFSET_OUT_OF_RANGE.
                self.wake_fetches(|_| true);
                request
                    .response(&response)
                    .map(Reply::Now)
                    .map_err(Unanswered::not_built)
            }
            Some(ApiKey::InitProducerId) => {
                let body: InitProducerIdRequest = request.body().map_err(Unanswered::closed)?;
                let response = self.log.init_producer_id(&mut self.world, &body);
                request
                    .response(&response)
                    .map(Reply::Now)
                    .map_err(Unanswered::not_built)
            }
            _ => Err(Unanswered::closed(format_args!("the broker does not speak {api}"))),
        }
    }

    fn produce(&mut self, asked: Asked, request: &Request) -> Result<Reply, Unanswered> {
        let body: ProduceRequest = request.body().map_err(Unanswered::closed)?;
        let mut response = self.log.produce(&mut self.world, asked, &body);
        let appended = appended(&self.world, asked.version, &response);
        self.wake_fetches(|wait| !wait.partitions().is_disjoint(&appended));
        if body.acks == NO_ACKS {
            return Ok(Reply::NoResponse);
        }
        if asked.version >= PRODUCE_NODE_ENDPOINTS {
            response.node_endpoints = self.produce_endpoints(&response);
        }
        request
            .response(&response)
            .map(Reply::Now)
            .map_err(Unanswered::not_built)
    }

    fn fetch(&mut self, asked: Asked, holder: Holder, request: &Request) -> Result<Reply, Unanswered> {
        let body: FetchRequest = request.body().map_err(Unanswered::closed)?;
        match self.log.fetch(&mut self.world, asked, body) {
            Fetched::Answer(response) => self.fetch_response(request, response).map(Reply::Now),
            Fetched::Waits(wait) => {
                let until = wait.wakes_at();
                let waiting = WaitingFetch {
                    request: request.clone(),
                    wait,
                };
                self.timers.wait(until, Some(holder), Waiting::Fetch(Box::new(waiting)));
                Ok(Reply::Later)
            }
        }
    }

    /// Ask again for the records of every Fetch that waits and that `touched` picks, and answer those that have them.
    pub(crate) fn wake_fetches(&mut self, mut touched: impl FnMut(&FetchWait) -> bool) {
        let now = self.clock_now();
        let woken = self
            .timers
            .take(|wait| matches!(wait, Waiting::Fetch(waiting) if touched(&waiting.wait)));
        for taken in woken {
            let Waiting::Fetch(waiting) = taken.wait() else {
                continue;
            };
            let request = waiting.request.clone();
            match self.log.fetch_again(&mut self.world, waiting.wait.clone(), now) {
                Fetched::Waits(wait) if wait.wakes_at() != taken.at() => {
                    let holder = taken.holder();
                    self.timers.wait(
                        wait.wakes_at(),
                        holder,
                        Waiting::Fetch(Box::new(WaitingFetch { request, wait })),
                    );
                }
                Fetched::Waits(wait) => self
                    .timers
                    .put_back(taken.with_wait(Waiting::Fetch(Box::new(WaitingFetch { request, wait })))),
                Fetched::Answer(response) => {
                    if let Some(holder) = taken.holder() {
                        let node = waiting.wait.asked().node;
                        self.answer_fetch_later(holder, node, &request, response);
                    }
                }
            }
        }
    }

    /// A Fetch wakes at its instant: at a tick at which virtual records arrive in one of its partitions, or at the end
    /// of its wait. It is answered when it finds enough, and at the end of its wait whatever it finds.
    pub(crate) fn wake_fetch(&mut self, holder: Option<Holder>, waiting: WaitingFetch) {
        let now = self.clock_now();
        let node = waiting.wait.asked().node;
        match self.log.fetch_again(&mut self.world, waiting.wait, now) {
            Fetched::Waits(wait) => {
                let until = wait.wakes_at();
                let request = waiting.request;
                self.timers
                    .wait(until, holder, Waiting::Fetch(Box::new(WaitingFetch { request, wait })));
            }
            Fetched::Answer(response) => {
                if let Some(holder) = holder {
                    self.answer_fetch_later(holder, node, &waiting.request, response);
                }
            }
        }
    }

    /// Answer a Fetch that waited, unless the node that took it no longer answers.
    fn answer_fetch_later(&mut self, holder: Holder, node: BrokerId, request: &Request, response: FetchResponse) {
        if !self.still_answers(node) {
            return;
        }
        let answer = match self.fetch_response(request, response) {
            Ok(response) => Self::truth(response),
            Err(unanswered) => Self::failure(unanswered),
        };
        self.settle(Output::Answer {
            call: holder.call,
            answer,
        });
    }

    /// The response of a Fetch, with the endpoints of the leaders that it names.
    fn fetch_response(&self, request: &Request, mut response: FetchResponse) -> Result<Response, Unanswered> {
        if request.api().version >= FETCH_NODE_ENDPOINTS {
            response.node_endpoints = self.fetch_endpoints(&response);
        }
        request.response(&response).map_err(Unanswered::not_built)
    }

    /// Whether a node answers the calls that it took: a node that went unresponsive answers none of them.
    pub(crate) fn still_answers(&self, node: BrokerId) -> bool {
        self.world
            .node(node)
            .is_some_and(|known| known.state() != NodeState::Unresponsive)
    }

    fn fetch_endpoints(&self, response: &FetchResponse) -> Vec<fetch_response::NodeEndpoint> {
        let leaders = response
            .responses
            .iter()
            .flat_map(|topic| &topic.partitions)
            .filter_map(|partition| {
                names_leader(
                    partition.error_code,
                    &[ErrorCode::NOT_LEADER_OR_FOLLOWER, ErrorCode::FENCED_LEADER_EPOCH],
                )
                .then_some(partition.current_leader.leader_id.0)
            });
        self.endpoints_of(leaders)
            .map(|(id, host, port)| {
                fetch_response::NodeEndpoint::default()
                    .with_node_id(id)
                    .with_host(host)
                    .with_port(port)
            })
            .collect()
    }

    fn produce_endpoints(&self, response: &ProduceResponse) -> Vec<produce_response::NodeEndpoint> {
        let leaders = response
            .responses
            .iter()
            .flat_map(|topic| &topic.partition_responses)
            .filter_map(|partition| {
                names_leader(partition.error_code, &[ErrorCode::NOT_LEADER_OR_FOLLOWER])
                    .then_some(partition.current_leader.leader_id.0)
            });
        self.endpoints_of(leaders)
            .map(|(id, host, port)| {
                produce_response::NodeEndpoint::default()
                    .with_node_id(id)
                    .with_host(host)
                    .with_port(port)
            })
            .collect()
    }

    /// The listener of each leader that an answer names, once, in the order of the node IDs.
    /// A leader that clients cannot reach is left out.
    fn endpoints_of(
        &self,
        leaders: impl Iterator<Item = i32>,
    ) -> impl Iterator<
        Item = (
            gaslightmq_wire::messages::BrokerId,
            gaslightmq_wire::protocol::StrBytes,
            i32,
        ),
    > {
        let leaders: BTreeSet<BrokerId> = leaders
            .filter_map(|id| BrokerId::from_wire(id).ok().flatten())
            .collect();
        leaders.into_iter().filter_map(|leader| {
            let address = self.node_address(leader)?;
            Some((
                gaslightmq_wire::messages::BrokerId(BrokerId::to_wire(Some(leader))),
                text(address.host()),
                i32::from(address.port()),
            ))
        })
    }
}

/// Whether a partition of an answer names its current leader: its error is one of `errors`.
fn names_leader(code: i16, errors: &[ErrorCode]) -> bool {
    errors.iter().any(|error| error.value() == code)
}

/// The partitions to which a Produce appended a batch.
fn appended(world: &World, version: i16, response: &ProduceResponse) -> BTreeSet<TopicPartition> {
    let mut appended = BTreeSet::new();
    for topic in &response.responses {
        let name = if version >= PRODUCE_TOPIC_IDS {
            world
                .topics()
                .iter()
                .find(|(_, known)| known.id().as_bytes() == topic.topic_id.as_bytes())
                .map(|(name, _)| name.clone())
        } else {
            TopicName::new(topic.name.as_str()).ok()
        };
        let Some(name) = name else { continue };
        for partition in &topic.partition_responses {
            if partition.error_code != 0 {
                continue;
            }
            if let Ok(number) = PartitionNumber::try_from(partition.index) {
                appended.insert(name.partition(number));
            }
        }
    }
    appended
}
