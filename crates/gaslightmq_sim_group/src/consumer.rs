//! The coordination of one group of the consumer protocol: what only lasts while a broker runs,
//! and what Kafka's group coordinator does to a group when a member goes.

use std::collections::{BTreeMap, BTreeSet};

use gaslightmq_clock::{Duration, Instant};
use gaslightmq_kernel::prelude::*;
use gaslightmq_world::{ConsumerGroup, ConsumerMember, MemberEpoch, MemberState, SubscribedTopic, World};
use regex::Regex;

/// The deadlines of the members of one group of the consumer protocol.
#[derive(Debug, Clone)]
pub(crate) struct ConsumerCoordination {
    /// The node whose coordinator holds the group, or `None` while that node is down and nobody does.
    pub hosted_on: Option<BrokerId>,
    /// When the session of each member ends, unless it sends a heartbeat before.
    pub sessions: BTreeMap<MemberId, Instant>,
    /// When a member that has partitions to give up is fenced, unless it gave them up by then.
    pub revocations: BTreeMap<MemberId, Revocation>,
    /// When a member of the classic protocol that joined is fenced, unless it asked for its assignment by then.
    pub syncs: BTreeMap<MemberId, Instant>,
    /// When a member of the classic protocol that was told to join again is fenced, unless it joined by then.
    pub joins: BTreeMap<MemberId, Instant>,
}

/// A member has to give up partitions in its epoch, until an instant.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Revocation {
    pub until: Instant,
    pub epoch: MemberEpoch,
}

/// What ends at an instant, in a group of the consumer protocol.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum ConsumerDeadline {
    /// A member that sent no heartbeat within its session is fenced.
    Session(MemberId),
    /// A member that did not give up its partitions within its rebalance timeout is fenced.
    Revocation(MemberId),
    /// A member of the classic protocol that did not ask for its assignment within its rebalance timeout is fenced.
    Sync(MemberId),
    /// A member of the classic protocol that did not join again within its rebalance timeout is fenced.
    Join(MemberId),
}

impl ConsumerCoordination {
    pub(crate) fn hosted_on(host: Option<BrokerId>) -> Self {
        Self {
            hosted_on: host,
            sessions: BTreeMap::new(),
            revocations: BTreeMap::new(),
            syncs: BTreeMap::new(),
            joins: BTreeMap::new(),
        }
    }

    /// The next deadline, while a coordinator holds the group.
    pub(crate) fn next_deadline(&self) -> Option<(Instant, ConsumerDeadline)> {
        self.hosted_on?;
        let sessions = self
            .sessions
            .iter()
            .map(|(member, at)| (*at, ConsumerDeadline::Session(member.clone())));
        let revocations = self
            .revocations
            .iter()
            .map(|(member, revocation)| (revocation.until, ConsumerDeadline::Revocation(member.clone())));
        let syncs = self
            .syncs
            .iter()
            .map(|(member, at)| (*at, ConsumerDeadline::Sync(member.clone())));
        let joins = self
            .joins
            .iter()
            .map(|(member, at)| (*at, ConsumerDeadline::Join(member.clone())));
        sessions.chain(revocations).chain(syncs).chain(joins).min()
    }

    /// Forget the deadlines of a member.
    pub(crate) fn forget_member(&mut self, member: &MemberId) {
        self.sessions.remove(member);
        self.revocations.remove(member);
        self.syncs.remove(member);
        self.joins.remove(member);
    }

    /// A coordinator takes the group over, as Kafka loads a group: every session starts now, and every member that
    /// has partitions to give up has its rebalance timeout from now.
    /// A member of the classic protocol has the session timeout that it joined with, and the others `session_timeout`.
    pub(crate) fn load(&mut self, group: &ConsumerGroup, session_timeout: Duration, now: Instant) {
        for (id, member) in &group.members {
            let timeout = member
                .classic
                .as_ref()
                .map_or(session_timeout, |classic| classic.session_timeout);
            self.sessions.insert(id.clone(), now + timeout);
            if member.state == MemberState::UnrevokedPartitions {
                self.revocations.insert(
                    id.clone(),
                    Revocation {
                        until: now + member.rebalance_timeout,
                        epoch: member.epoch,
                    },
                );
            }
        }
    }

    /// The member is in `updated` now, after `before`: it has its rebalance timeout from now when it has to give up
    /// partitions in a new epoch or a new state, and none when it has nothing to give up.
    pub(crate) fn track_revocation(
        &mut self,
        id: &MemberId,
        before: Option<&ConsumerMember>,
        updated: &ConsumerMember,
        now: Instant,
    ) {
        if updated.state != MemberState::UnrevokedPartitions {
            self.revocations.remove(id);
            return;
        }
        let changed = before.is_none_or(|before| before.state != updated.state || before.epoch != updated.epoch);
        if changed || !self.revocations.contains_key(id) {
            self.revocations.insert(
                id.clone(),
                Revocation {
                    until: now + updated.rebalance_timeout,
                    epoch: updated.epoch,
                },
            );
        }
    }
}

/// Every topic of the World, by name, with its ID and how many partitions it has.
pub(crate) fn topics_of(world: &World) -> BTreeMap<TopicName, SubscribedTopic> {
    world
        .topics()
        .iter()
        .map(|(name, topic)| {
            let partitions = u32::try_from(topic.partitions().len()).unwrap_or(u32::MAX);
            (
                name.clone(),
                SubscribedTopic {
                    id: topic.id(),
                    partitions,
                },
            )
        })
        .collect()
}

/// A regular expression of a subscription, as Kafka matches it: against the whole name of a topic.
///
/// # Errors
///
/// What the regular expression breaks, as text: in the words of Kafka where Kafka has words for it.
pub(crate) fn subscription_regex(regex: &str) -> Result<Regex, String> {
    // The text is read on its own first: one that closes a group that it never opened would read well between the
    // brackets that make it match a whole name.
    if let Err(error) = regex_syntax::Parser::new().parse(regex) {
        return Err(broken_as_kafka_says(&error).map_or_else(|| error.to_string(), str::to_owned));
    }
    Regex::new(&format!("^(?:{regex})$")).map_err(|error| error.to_string())
}

/// What a broker of Kafka says of a regular expression that is broken as `error` tells: the description of the
/// `PatternSyntaxException` of its RE2/J, which its `SubscribedTopicRegex ... is not a valid regular expression`
/// ends with. `None` for what RE2/J has no description of.
fn broken_as_kafka_says(error: &regex_syntax::Error) -> Option<&'static str> {
    use regex_syntax::ast::ErrorKind as Syntax;
    use regex_syntax::hir::ErrorKind as Meaning;

    let says = match error {
        regex_syntax::Error::Parse(error) => match error.kind() {
            Syntax::GroupUnclosed => "missing closing )",
            // RE2/J finds no group to close on its stack, and has no other words for it.
            Syntax::GroupUnopened => "regexp/syntax: internal error",
            Syntax::ClassUnclosed => "missing closing ]",
            Syntax::ClassRangeInvalid | Syntax::UnicodeClassInvalid => "invalid character class range",
            Syntax::EscapeUnexpectedEof => "trailing backslash at end of expression",
            Syntax::EscapeUnrecognized
            | Syntax::EscapeHexEmpty
            | Syntax::EscapeHexInvalid
            | Syntax::EscapeHexInvalidDigit
            | Syntax::ClassEscapeInvalid
            | Syntax::ClassRangeLiteral
            | Syntax::UnsupportedBackreference => "invalid escape sequence",
            Syntax::RepetitionMissing => "missing argument to repetition operator",
            Syntax::RepetitionCountInvalid => "invalid repeat count",
            Syntax::GroupNameDuplicate { .. } => "duplicate capture group name",
            Syntax::GroupNameEmpty | Syntax::GroupNameInvalid | Syntax::GroupNameUnexpectedEof => {
                "invalid named capture"
            }
            Syntax::FlagDanglingNegation
            | Syntax::FlagRepeatedNegation { .. }
            | Syntax::FlagUnexpectedEof
            | Syntax::FlagUnrecognized
            | Syntax::UnsupportedLookAround => "invalid or unsupported Perl syntax",
            _ => return None,
        },
        regex_syntax::Error::Translate(error) => match error.kind() {
            Meaning::UnicodePropertyNotFound | Meaning::UnicodePropertyValueNotFound => "invalid character class range",
            _ => return None,
        },
        _ => return None,
    };
    Some(says)
}

/// The topics of the World that `member` subscribes to: those it names, and those whose names its regular
/// expression matches.
pub(crate) fn member_topics(
    member: &ConsumerMember,
    topics: &BTreeMap<TopicName, SubscribedTopic>,
) -> BTreeSet<TopicName> {
    let regex = member
        .subscribed_regex
        .as_deref()
        .and_then(|regex| subscription_regex(regex).ok());
    topics
        .keys()
        .filter(|name| {
            member.subscribed_topics.contains(*name)
                || regex.as_ref().is_some_and(|regex| regex.is_match(name.as_str()))
        })
        .cloned()
        .collect()
}

/// The topics of the World that the members of `group` subscribe to, as the group keeps them with its epoch.
pub(crate) fn subscribed_of(
    group: &ConsumerGroup,
    topics: &BTreeMap<TopicName, SubscribedTopic>,
) -> BTreeMap<TopicName, SubscribedTopic> {
    let mut subscribed = BTreeMap::new();
    for member in group.members.values() {
        for name in member_topics(member, topics) {
            if let Some(topic) = topics.get(&name) {
                subscribed.insert(name, *topic);
            }
        }
    }
    subscribed
}

/// The member leaves the group, which takes its next epoch with the topics that the members that stay subscribe to.
pub(crate) fn remove_member(
    group: &mut ConsumerGroup,
    run: &mut ConsumerCoordination,
    member: &MemberId,
    topics: &BTreeMap<TopicName, SubscribedTopic>,
) {
    group.members.remove(member);
    run.forget_member(member);
    group.bump_after_members_left();
    group.subscribed = subscribed_of(group, topics);
}
