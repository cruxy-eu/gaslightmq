//! What Kafka 4.4 says about each property of a group, word for word: the documentation that `DescribeConfigs`
//! hands to whoever asks for it. The two properties that the cluster has itself are with those of a broker.

/// `consumer.assignment.interval.ms`.
pub(crate) const CONSUMER_ASSIGNMENT_INTERVAL_MS: &str = "\
    The interval between assignment updates for a consumer group.";

/// `share.session.timeout.ms`.
pub(crate) const SHARE_SESSION_TIMEOUT_MS: &str = "\
    The timeout to detect client failures when using the share group protocol.";

/// `share.heartbeat.interval.ms`.
pub(crate) const SHARE_HEARTBEAT_INTERVAL_MS: &str = "\
    The heartbeat interval given to the members of a share group.";

/// `share.record.lock.duration.ms`.
pub(crate) const SHARE_RECORD_LOCK_DURATION_MS: &str = "\
    The record acquisition lock duration in milliseconds for share groups.";

/// `share.delivery.count.limit`.
pub(crate) const SHARE_DELIVERY_COUNT_LIMIT: &str = "\
    The maximum number of delivery attempts for a record delivered to a share group.";

/// `share.partition.max.record.locks`.
pub(crate) const SHARE_PARTITION_MAX_RECORD_LOCKS: &str = "\
    Share-group record lock limit per share-partition.";

/// `share.auto.offset.reset`.
pub(crate) const SHARE_AUTO_OFFSET_RESET: &str = "\
    The strategy to initialize the share-partition start offset. <ul><li>earliest: automatically reset the offset \
    to the earliest offset</li><li>latest: automatically reset the offset to the latest \
    offset</li><li>by_duration:&lt;duration&gt;: automatically reset the offset to a configured duration from the \
    current timestamp. &lt;duration&gt; must be specified in ISO8601 format (PnDTnHnMn.nS). Negative duration is \
    not allowed.</li><li>anything else: throw exception to the share consumer.</li></ul>";

/// `share.isolation.level`.
pub(crate) const SHARE_ISOLATION_LEVEL: &str = "\
    Controls how to read records written transactionally. If set to \"read_committed\", the share group will only \
    deliver transactional records which have been committed. If set to \"read_uncommitted\", the share group will \
    return all messages, even transactional messages which have been aborted. Non-transactional records will be \
    returned unconditionally in either mode.";

/// `share.renew.acknowledge.enable`.
pub(crate) const SHARE_RENEW_ACKNOWLEDGE_ENABLE: &str = "\
    Whether the renew acknowledge type is enabled for the share group.";

/// `share.assignment.interval.ms`.
pub(crate) const SHARE_ASSIGNMENT_INTERVAL_MS: &str = "\
    The interval between assignment updates for a share group.";

/// `streams.session.timeout.ms`.
pub(crate) const STREAMS_SESSION_TIMEOUT_MS: &str = "\
    The timeout to detect client failures when using the streams group protocol.";

/// `streams.heartbeat.interval.ms`.
pub(crate) const STREAMS_HEARTBEAT_INTERVAL_MS: &str = "\
    The heartbeat interval given to the members.";

/// `streams.num.standby.replicas`.
pub(crate) const STREAMS_NUM_STANDBY_REPLICAS: &str = "\
    The number of standby replicas for each task.";

/// `streams.initial.rebalance.delay.ms`.
pub(crate) const STREAMS_INITIAL_REBALANCE_DELAY_MS: &str = "\
    The amount of time the group coordinator will wait for more streams clients to join a new group before \
    performing the first rebalance. A longer delay means potentially fewer rebalances.";

/// `streams.assignment.interval.ms`.
pub(crate) const STREAMS_ASSIGNMENT_INTERVAL_MS: &str = "\
    The interval between assignment updates for a streams group.";

/// `streams.rack.aware.assignment.tags`.
pub(crate) const STREAMS_RACK_AWARE_ASSIGNMENT_TAGS: &str = "\
    List of client tag keys used to distribute standby replicas across Kafka Streams instances. When configured, \
    and the used broker-side assignor supports it, it will make a best-effort to distribute standby tasks over each \
    client tag dimension.";

/// `streams.assignor.name`.
pub(crate) const STREAMS_ASSIGNOR_NAME: &str = "\
    The task assignor to use for this streams group, selected by short name from the assignors registered via the \
    broker configuration group.streams.assignors. When unset, the group defaults to the first assignor configured \
    in the broker's group.streams.assignors setting. Changing the assignor does not trigger a rebalance for the \
    group; the new assignor takes effect on the next rebalance.";

/// `errors.deadletterqueue.topic.name`.
pub(crate) const ERRORS_DEADLETTERQUEUE_TOPIC_NAME: &str = "\
    The name of the topic to be used as the dead-letter queue (DLQ) topic for this share group. If blank (the \
    default), the group does not have a DLQ topic.";

/// `errors.deadletterqueue.copy.record.enable`.
pub(crate) const ERRORS_DEADLETTERQUEUE_COPY_RECORD_ENABLE: &str = "\
    When writing onto the dead-letter queue topic, whether to copy the original record onto the DLQ topic, or just \
    write a record containing the context information headers.";
