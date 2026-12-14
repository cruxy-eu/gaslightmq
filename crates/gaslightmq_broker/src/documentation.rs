//! What Kafka 4.4 says about each property of a broker that the broker has, word for word: the documentation that
//! `DescribeConfigs` hands to whoever asks for it.

/// `auto.create.topics.enable`.
pub(crate) const AUTO_CREATE_TOPICS_ENABLE: &str = "\
    Enable auto creation of topic on the server.";

/// `num.partitions`.
pub(crate) const NUM_PARTITIONS: &str = "\
    The default number of log partitions per topic. This configuration affects the following paths:<ul>  <li>1. \
    Auto topic creation</li>  <li>2. Internal streams topic creation</li>  <li>3. Topic creation via \
    <code>AdminClient#createTopics</code> when the number of partition is set to -1</li></ul><p>For (1), the \
    value from the broker configuration is used only when it is explicitly set. If it is not explicitly \
    configured on the broker, the value from the controller configuration is used.<br/>For (2) and (3), the \
    value from the controller configuration is always used.</p>";

/// `default.replication.factor`.
pub(crate) const DEFAULT_REPLICATION_FACTOR: &str = "\
    The default replication factor per topic. This configuration affects the following paths:<ul>  <li>1. Auto \
    topic creation</li>  <li>2. Internal streams topic creation</li>  <li>3. Topic creation via \
    <code>AdminClient#createTopics</code> when the replication factor is set to -1</li></ul><p>For (1), the \
    value from the broker configuration is used only when it is explicitly set. If it is not explicitly \
    configured on the broker, the value from the controller configuration is used.<br/>For (2) and (3), the \
    value from the controller configuration is always used.</p>";

/// `message.max.bytes`.
pub(crate) const MESSAGE_MAX_BYTES: &str = "\
    The largest record batch size allowed by Kafka (after compression if compression is enabled).This can be \
    set per topic with the topic level <code>max.message.bytes</code> config.";

/// `min.insync.replicas`.
pub(crate) const MIN_INSYNC_REPLICAS: &str = "\
    Specifies the <i>minimum</i> number of in-sync replicas (including the leader) required for a write to \
    succeed when a producer sets <code>acks</code> to \"all\" (or \"-1\"). In the <code>acks=all</code> case, \
    every in-sync replica must acknowledge a write for it to be considered successful. E.g., if a topic has \
    <code>replication.factor</code> of 3 and the ISR set includes all three replicas, then all three replicas \
    must acknowledge an <code>acks=all</code> write for it to succeed, even if <code>min.insync.replicas</code> \
    happens to be less than 3. If <code>acks=all</code> and the current ISR set contains fewer than \
    <code>min.insync.replicas</code> members, then the producer will raise an exception (either \
    <code>NotEnoughReplicas</code> or <code>NotEnoughReplicasAfterAppend</code>).<br> Regardless of the \
    <code>acks</code> setting, the messages will not be visible to the consumers until they are replicated to \
    all in-sync replicas and the <code>min.insync.replicas</code> condition is met.<br> When used together, \
    <code>min.insync.replicas</code> and <code>acks</code> allow you to enforce greater durability guarantees. \
    A typical scenario would be to create a topic with a replication factor of 3, set \
    <code>min.insync.replicas</code> to 2, and produce with <code>acks</code> of \"all\". This ensures that a \
    majority of replicas must persist a write before it's considered successful by the producer and it's \
    visible to consumers.<p>Note that when the Eligible Leader Replicas feature is enabled, the semantics of \
    this config changes. Please refer to <a \
    href=\"https://kafka.apache.org/documentation/#eligible_leader_replicas\">the ELR section</a> for more \
    info.</p>";

/// `offset.metadata.max.bytes`.
pub(crate) const OFFSET_METADATA_MAX_BYTES: &str = "\
    The maximum size for a metadata entry associated with an offset commit.";

/// `group.initial.rebalance.delay.ms`.
pub(crate) const GROUP_INITIAL_REBALANCE_DELAY_MS: &str = "\
    The amount of time the group coordinator will wait for more consumers to join a new group before performing \
    the first rebalance. A longer delay means potentially fewer rebalances, but increases the time until \
    processing begins.";

/// `group.min.session.timeout.ms`.
pub(crate) const GROUP_MIN_SESSION_TIMEOUT_MS: &str = "\
    The minimum allowed session timeout for registered consumers. Shorter timeouts result in quicker failure \
    detection at the cost of more frequent consumer heartbeating, which can overwhelm broker resources.";

/// `group.max.session.timeout.ms`.
pub(crate) const GROUP_MAX_SESSION_TIMEOUT_MS: &str = "\
    The maximum allowed session timeout for registered consumers. Longer timeouts give consumers more time to \
    process messages in between heartbeats at the cost of a longer time to detect failures.";

/// `group.consumer.session.timeout.ms`.
pub(crate) const GROUP_CONSUMER_SESSION_TIMEOUT_MS: &str = "\
    The timeout to detect client failures when using the consumer group protocol.";

/// `group.consumer.heartbeat.interval.ms`.
pub(crate) const GROUP_CONSUMER_HEARTBEAT_INTERVAL_MS: &str = "\
    The heartbeat interval given to the members of a consumer group.";

/// `group.consumer.assignors`.
pub(crate) const GROUP_CONSUMER_ASSIGNORS: &str = "\
    The server side assignors as a list of either names for builtin assignors or full class names for customer \
    assignors. The first one in the list is considered as the default assignor to be used in the case where the \
    consumer does not specify an assignor. Changing the default assignor does not trigger a rebalance for \
    existing groups; the new default takes effect on the next rebalance. The supported builtin assignors are: \
    uniform, range.";

/// `group.consumer.migration.policy`.
pub(crate) const GROUP_CONSUMER_MIGRATION_POLICY: &str = "\
    The config that enables converting the non-empty classic group using the consumer embedded protocol to the \
    non-empty consumer group using the consumer group protocol and vice versa; conversions of empty groups in \
    both directions are always enabled regardless of this policy. bidirectional: both upgrade from classic \
    group to consumer group and downgrade from consumer group to classic group are enabled, upgrade: only \
    upgrade from classic group to consumer group is enabled, downgrade: only downgrade from consumer group to \
    classic group is enabled, disabled: neither upgrade nor downgrade is enabled. In this mode a member using \
    the classic protocol is not allowed to join or rejoin a non-empty consumer group; if a group is already \
    mixed (for example because this policy was changed), its classic-protocol members are rejected when they \
    next attempt to rejoin.";
