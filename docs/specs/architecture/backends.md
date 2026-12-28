# Backends

A backend answers a call after the session's pipeline has decided what to do with it.
A proxy has one of two backends.
Everything in front of the backend is the same for both.

| Backend | Truth comes from | Typical use |
|---|---|---|
| **Upstream** | A real Kafka cluster, seen through the overlay | Proxy in front of a real cluster. Real Kafka semantics, real data. |
| **Simulated** | A [broker](README.md#instances-and-processes) in the same process, with its [World](../domains/world.md) | Fake cluster. Full control, fully reproducible. |

## Contract

A backend:

- answers a decoded request with the truth,
- declares its **capabilities**: which incidents it can apply,
- applies an incident when the scenario runner fires one, or rejects it,
- reports the endpoints clients should connect to,
- sends clients to the listener that the engine opens for each endpoint,
- lets go of a connection when the engine says that it ended.

A backend never lies.
Lies happen in the pipeline, in front of and behind the backend.
Whatever a backend answers is the truth:
rules match on it, and explanations compare the delivered response against it.

A backend takes each request under its call ID, and answers under the same ID.
The answer does not have to come at once:
a Fetch waits for records, and a `JoinGroup` waits for the other members of the group.
Until the answer arrives, the call stays [in flight](../domains/session.md#state) in its session.

A [call ID](identity.md#call-id) is one number, and it does not say the connection.
A request therefore tells the backend which connection it arrived on, and which endpoint that connection is on.
A backend takes the requests of one connection in the order in which the engine hands them over.
It answers them in any order.

### Answers

A call ends at the backend in one of five ways.

| The backend | The engine |
|---|---|
| Answers with the truth. | Hands the truth to the pipeline. |
| Has the request, and the request has no response: a Produce with `acks=0`. | Hands nothing to the pipeline, which expects no answer. |
| Got an answer from the cluster that is no response. | Tells the pipeline. The proxy closes the connection when that answer would be the next to leave, and the session records that the proxy closed it. |
| Has no answer, and none will come: it cannot reach the cluster, or it lost its connection to it. | Closes the session at once, and records that the backend closed it. The record of every call in flight says why. |
| Never answers: the broker is unresponsive. | Keeps the call in flight until the session ends. |

The proxy closes a session over an answer that is no response, whoever finds that out:
the backend, which cannot read a response in the bytes of the cluster,
or the pipeline, which gets a response that does not answer the request.
The backend did not go away, and the proxy [cannot keep the answers of the connection in order](request-pipeline.md#failure-inside-the-pipeline).

A backend says "no response" only for a request that has none.
The backend and the pipeline both read that from the request.

A backend never turns a failure into a response.
Kafka has no error for a proxy that lost its cluster,
and a failure of GaslightMQ must never look like an answer of the cluster.
A client whose broker goes away loses its connection, so that is what a failure looks like.

The engine drops a call that nobody waits for any more, such as a call of a session that closed.
The backend then owes no answer.
The cluster may still have taken the request.

### Endpoints

A backend reports the endpoints that accept connections, and every change of them.
The endpoint of a broker that is down is closed.
The endpoint of a broker that is unresponsive is open.

The engine never misses a change, however late it asks.
An endpoint that closed and opened again counts as closed, because every connection to it ended in between.
A broker that goes down and comes back at once still ends the sessions on its endpoint.

For an endpoint that closed, the engine closes the listener and [every session on that endpoint](../domains/session.md#disconnects),
and records that the backend closed them.
Then it opens a listener for every endpoint that opened.
The [environment](storage.md#environments) says where each endpoint listens.

A backend names endpoints, and no address.
A listener can take any free port, and nobody knows that port before the listener is open.
The engine therefore tells the backend the address that each listener got.
From then on, the backend sends clients to that listener:
to its port, on the host under which clients see the proxy.

| The endpoint of a broker | What the backend tells clients |
|---|---|
| Has no listener yet. | Nothing about the broker. A client that asks in between asks again, as it does while a broker starts. |
| Has a listener. | The address of the listener, wherever an answer names the broker. |
| Closed. | Nothing about the broker. Its listener is gone with the endpoint, and its address stays its own: no other broker gets it, and the broker has it again when its endpoint opens. |

A backend rejects a listener that it cannot send clients to,
such as a listener that clients cannot tell from the one of another broker.
A rejected listener changes nothing, and the engine closes it.
A proxy does not start with a listener that its backend rejects.

An endpoint that accepts connections and has no listener gets another try:
its address was taken, or the backend rejected its listener.
The engine tries again after a time that its configuration sets, and whenever the backend reports its endpoints.

An engine that stops lets its listeners finish the change they follow, closes every endpoint,
and waits until every session has ended, so every address is free afterwards.
A stop takes no longer than a time that the configuration sets.
A backend that never says whether it takes a listener, or never lets go of a connection, does not keep a proxy from stopping:
the engine lets go of what is left when that time is over.

### Incidents

The scenario runner hands an incident to the backend.
The backend adds the [consequences](../domains/lies-and-incidents.md#consequences) from the topology of its cluster,
and applies the incident and its consequences in one step.
It returns the incident with its consequences, and the journal records both.

A backend rejects an incident that it cannot apply,
and an incident that cannot happen in the cluster as it is, such as one about a broker the cluster does not have.
A rejected incident changes nothing.

An incident happens as a whole or not at all.
An engine that stops waiting for an incident that it handed over does not take it back.

### Reaching a backend

| Backend | Does IO | How the engine reaches it |
|---|---|---|
| Upstream | Yes, async | Over connections to the real cluster. |
| Simulated | No | In memory. The broker is a state machine. |

See [the backend seam](crates.md#the-backend-seam).

## Capabilities

| Capability | Upstream | Simulated |
|---|---|---|
| Lies of every kind | ✅ | ✅ |
| Broker down, unresponsive, back | ❌ | ✅ |
| Rebalance | ❌ | ✅ |
| Records expired | ❌ | ✅ |
| Committed offset reset | ❌ | ✅ |
| Producer fenced | ❌ | Later, with transactions |
| Leader moves | ❌ | ✅ |
| Coordinator moves | ❌ | ✅ |
| Log truncated | ❌ | ✅ |
| Partition added | ❌ | ✅ |
| Topic deleted | ❌ | ✅ |
| ACLs added, ACLs removed, ACLs replaced | ❌ | ✅ |
| Records appended, virtual records | ❌ | ✅ |
| Editable world state | ❌, read-only observation | ✅ |
| Virtual clock | ❌, wall clock | ✅ |
| Reproducible runs | Dice only. The network and the cluster are not reproducible. | ✅ |

Incidents need a broker.
A proxy lies about calls, and it changes nothing about the cluster behind it: the Upstream backend applies no incident and emulates none.
It rejects every incident, and the UI does not offer one in front of a real cluster.

A lie stands in where one call is enough.
The `leader-flap` preset is a refusal with `NOT_LEADER_OR_FOLLOWER` and truthful Metadata:
the client refreshes its metadata, finds the same leader and retries,
as it does after an election that brought the leadership back.

A scenario declares the incidents it needs.
A backend rejects a scenario that needs incidents it cannot apply,
when someone activates the scenario, not halfway through a run.
A rule that fires an incident is checked the same way when someone arms it:
in front of a real cluster it does not arm.
The check includes each incident's [consequences](../domains/lies-and-incidents.md#consequences):
"broker goes down" with `failover: true` needs "leader moves".

## Upstream

The Upstream backend forwards calls to a real cluster.
It does IO, and it is async like the rest of the [IO edge](crates.md#the-io-edge-is-async).
It discovers the brokers from the bootstrap address,
and names one endpoint per real broker.
The proxy runs a listener for each endpoint.
The [environment](storage.md#environments) says which ports the listeners use
and which host clients see.

### Connections to the cluster

The backend opens one connection to the cluster for every connection of a client.
That connection goes to the broker of the endpoint that the client connected to.
A broker handles the requests of one connection one at a time,
so a client that waits for records never holds up another client.
The cluster sees each client come and go:
the backend closes its connection when the connection of the client ends.

A connection to the cluster that ends is gone for its client too.
The backend opens no new one in its place.
Every call of that client's connection fails from then on, and the session ends.

The backend never gives up on a broker that takes its time.
A Fetch waits for records, and the client has a timeout of its own.
The backend only limits how long it waits for a connection to open.

### Discovering the brokers

The backend asks the cluster for its brokers before the proxy starts.
A proxy does not start when its cluster does not name its brokers.

The backend asks again from then on:
after a time that its configuration sets, when a call loses its connection to a broker,
and when an answer names a broker that has no endpoint.

| The cluster | The backend |
|---|---|
| Names a broker it did not name before. | Opens the endpoint of the broker. |
| No longer names a broker. | Closes the endpoint of the broker. |

A question that the cluster does not answer changes nothing.
The endpoints stay as the last answer left them.

The backend knows no port.
The engine opens a listener for each endpoint, and gives each broker its port as the
[listeners of the environment](storage.md#brokers) say.
A proxy does not start when those listeners do not hold the brokers of its cluster.
A broker that goes down keeps its port, and so does every other broker: no listener moves.
When a broker gets another port, because a broker joined the cluster that it never had, the engine moves its listener, and tells the backend the new address.
The sessions on a listener that moves end, and the engine records that the backend closed them:
the cluster changed, and the clients find the broker at its new address.

### Overlay

The overlay is what the Upstream backend lays over the real cluster's answers: address translation.
The overlay rewrites the broker addresses in every response that tells one,
so clients connect to the proxy's listeners.
It is always on.
Without it, clients would bypass GaslightMQ after bootstrap.
See [address translation](#address-translation).

The overlay is part of the backend, not a set of rules.
Its output is the truth.
It takes no part in conflicts between lies.
It emulates no incident: [incidents need a broker](#capabilities).
A call keeps the real cluster's answer next to the truth when the overlay changed it,
so the UI can show both.

### Address translation

A client learns the address of a broker from the cluster's answers.
The overlay writes the address of the broker's listener wherever an answer tells the address of a broker.
That address is the host under which clients see the proxy, and the port that the listener got.
The host comes from the environment, and the port from the [engine](#endpoints), once the listener is open.

| Response | Tells the address of |
|---|---|
| Metadata, `DescribeCluster` | Every broker. |
| `FindCoordinator` | The coordinator of each key. |
| Produce, Fetch, `ShareFetch`, `ShareAcknowledge` | The new leader of a partition that moved. |

The overlay changes the host and the port.
Broker IDs, racks, leaders and replicas stay as the cluster tells them.
A `DescribeCluster` answer that lists controllers passes unchanged, because a controller is no broker and has no listener.

The translation works both ways.
A request that arrives on the listener of a broker goes to that broker.
A request that arrives on the bootstrap listener goes to any broker:
the bootstrap server of the environment, or another broker when that server takes no connection.
The overlay learns the real address of each broker from the same answers, before it rewrites them.

A cluster can name a broker that has no listener yet, such as a broker that just joined.
A client never learns the real address of that broker.
Metadata and `DescribeCluster` leave the broker out, and a coordinator on it reads as `COORDINATOR_NOT_AVAILABLE`.
The backend opens the endpoint of the broker, the engine opens a listener for it,
and the next answer names the broker at that listener.

### Fetch sessions

A client with an incremental fetch session only names the partitions that changed,
so most Fetch requests would not carry the fields selectors test.

The Upstream backend makes every Fetch sessionless before it forwards it.
The real broker never creates a fetch session,
and the client keeps sending full Fetch requests.
A Fetch response always says that it is part of no session.
The Simulated backend never grants a fetch session.

A Fetch that continues a session only names what changed in it, so the backend cannot forward it.
The backend answers it with `FETCH_SESSION_ID_NOT_FOUND`, as a broker does that dropped the session.
The client then sends a full Fetch.

The cost is bandwidth: a client that reads many partitions sends larger Fetch requests.

### What lies leave behind in the real cluster

A lie only changes what the client is told.
On the proxy, the real cluster still reacts to what it did or did not receive.

| Lie | Effect on the real cluster |
|---|---|
| Refusal before forwarding | None. The refused part never arrived. |
| Refusal after the response | The request took effect. Records are written, offsets are committed, the transaction is ended. |
| Silence, hang-up or delay before forwarding on `Heartbeat` or `JoinGroup` | The coordinator can expire the member and start a real rebalance. |
| Silence or hang-up in the middle of a transaction | The transaction stays open until it times out. Until then it holds back read-committed consumers of its partitions. |

The UI shows these effects next to the preset.

## Simulated

The Simulated backend is a broker in the same process.
The engine hands each request to the broker in memory.
No socket sits between them.
The broker is a sans-IO state machine.
It answers at once, or later when a wait ends.

The broker answers from its World.
It implements the Kafka protocol against the World's state:
appending records, serving fetches from stored and [virtual records](../domains/world.md#records), tracking idempotent producers,
running the group protocol, classic and consumer,
and asking the [authorizer](../domains/acls.md) of the World what each client may do.

The broker applies incidents directly to the World,
so every call and every client sees one consistent state.

The broker owns the virtual [clock](README.md#clock), and the proxy in front of it reads the same clock.
Time triggers, timeouts and arriving records all advance together,
and tests can speed the clock up or step it.
See [the clock of a broker](#the-clock-of-a-broker).

The first version leaves out transactions.
The broker does not advertise the transactional APIs,
and "producer fenced" is not available on it yet.

### A broker never lies

A broker answers truthfully from its World.
Every lie about a simulated cluster comes from the proxy in front of the broker.
Lies therefore happen in one place, for both backends.

A broker always stands behind a proxy.
It has no listeners of its own: clients reach it through the listeners of its proxy, and through nothing else.
A proxy with no rule armed passes every call untouched, so the cluster behind it is a truthful fake Kafka.
Incidents still change its World.

### What the broker speaks

The broker imitates one version of Kafka: the version that this workspace tests against,
which is the version of the [real cluster in its tests](crates.md#a-real-cluster-in-a-test).
For every API below, it advertises the versions that a broker of that Kafka advertises, and answers each of them as that broker does.
No table here repeats those versions: a test asks the real broker for its `ApiVersions`, and compares.

| Part of the broker | APIs |
|---|---|
| The cluster and its topics | `ApiVersions`, Metadata, `DescribeCluster`, `DescribeTopicPartitions`, `FindCoordinator`, `CreateTopics`, `DeleteTopics`, `CreatePartitions`, `DescribeConfigs` |
| The log | Produce, Fetch, `ListOffsets`, `OffsetForLeaderEpoch`, `DeleteRecords`, `InitProducerId` |
| Groups, classic protocol | `JoinGroup`, `SyncGroup`, `Heartbeat`, `LeaveGroup` |
| Groups, consumer protocol | `ConsumerGroupHeartbeat`, `ConsumerGroupDescribe` |
| Groups, both protocols | `OffsetCommit`, `OffsetFetch`, `DescribeGroups`, `ListGroups`, `DeleteGroups` |
| ACLs | `DescribeAcls`, `CreateAcls`, `DeleteAcls` |

- **It advertises what it speaks, and nothing else.**
  A client reads from `ApiVersions` that the rest is not there:
  transactions, SASL, quotas, changes of a configuration, share groups and client telemetry.
- **It advertises the ACL APIs with and without an authorizer.**
  A broker of Kafka advertises them whether it has an authorizer or not, and answers them with `SECURITY_DISABLED` when it has none.
  The broker does the same, so `ApiVersions` is the same for every World, and a client learns from the answer of the call that the cluster checks nothing.
  See [the ACL APIs](../domains/acls.md#the-acl-apis).
- **It asks its authorizer before anything else.**
  A World with an [authorizer](../domains/acls.md#the-authorizer) refuses what its bindings do not allow, with the error and in the place that a broker of Kafka refuses it.
  [What each call needs](../domains/acls.md#what-each-call-needs) lists the APIs above, one by one.
  The [authorized operations](../domains/acls.md#authorized-operations) that an answer names come from the same authorizer.
- **A client that is too old for that Kafka is too old for the broker.**
  It finds no version of an API in common, as it would against the real cluster.
- **A request that the broker does not speak ends the connection.**
  A broker of Kafka closes the connection of a client that sends an API or a version that it did not advertise.
  The broker has [no answer for that call](#answers), and none will come:
  the session closes, and records that the backend closed it.
  `ApiVersions` is the exception, as in Kafka: a version that the broker does not know is answered with
  `UNSUPPORTED_VERSION` and the versions of `ApiVersions` that it does know, so the client asks again at one of them.
- **The listeners speak plain Kafka.**
  The broker has no TLS and no SASL, so a client that is configured for either does not connect.
  Every client is therefore the principal `User:ANONYMOUS`, as on a plain listener of Kafka,
  and a binding tells clients apart [by their host](../domains/acls.md#who-a-client-is).
  A World can also give a principal to a `client.id`, which no cluster of Kafka does:
  [the principals of a World](../domains/acls.md#the-principals-of-a-world) tell the clients of one host apart, and authenticate nobody.
- **A request is answered by the node whose endpoint it arrived on.**
  A Produce for a partition that the node does not lead is answered with `NOT_LEADER_OR_FOLLOWER`,
  and a request about a group on a node that is not its coordinator with `NOT_COORDINATOR`.
- **A replica in sync serves the Fetch of a consumer.**
  From version 11 of Fetch, a broker of Kafka answers a consumer from its own copy of the log, whether it leads the partition or follows it:
  `KafkaApis.handleFetchRequest` gives such a Fetch the metadata of its client, and `FetchParams.fetchOnlyLeader` then lets a follower read.
  The broker does the same on every node that holds a replica in sync with the leader.
  It checks the leader epoch that the consumer knows first, as the leader does, and names no preferred replica:
  Kafka names one only when `replica.selector.class` is set, which the broker does not have, and `client.rack` changes nothing without it.
  Below version 11, and on a node without a replica, a Fetch for a partition that the node does not lead is answered with `NOT_LEADER_OR_FOLLOWER`.
  A replica that fell out of sync refuses the same way: a World holds one log for a partition, so it cannot serve what a lagging replica of Kafka would, up to the high watermark that it last heard of.
- **Records are record batches of the current format.**
  The broker keeps a batch as the client sent it, compressed or not, with the offset that it got.
  Before it appends, it checks what a broker of Kafka checks: the checksum, the size against `max.message.bytes`,
  the in-sync replicas against `min.insync.replicas` for a Produce that asks for all of them,
  and the sequence numbers of an idempotent producer.
- **Producers are idempotent, and not transactional.**
  `InitProducerId` without a transactional ID gives a producer its ID and its epoch.
  With a transactional ID it is answered with `UNSUPPORTED_VERSION`, and so is a `FindCoordinator` for a transaction:
  that error ends the attempt, where a coordinator that is "not available" would keep the client waiting until its own timeout.
- **The empty group ID holds offsets, and no members.**
  A broker of Kafka takes an `OffsetCommit` and an `OffsetFetch` under the empty group ID, as the clients from before groups used it, and lets no member join under it.
  The broker does the same: the World keeps those offsets beside its groups, and the node that Kafka's hash of the empty ID picks coordinates them.
  `DescribeGroups` and `DeleteGroups`, which Kafka answers under that ID too, still refuse it with `INVALID_GROUP_ID`.
- **A group of the consumer protocol counts its epochs as Kafka does.**
  A new group of Kafka is at epoch 1, with the target assignment of that epoch, so its first member takes epoch 2.
  When its last member leaves, the group takes its next epoch, and its target assignment follows at once: nothing is left to assign.
  A regular expression that is broken is refused in the words of RE2/J, with which a broker of Kafka reads it, where RE2/J has words for what is broken.
  A static member of the classic protocol that joins without a member ID replaces the member that its instance had.
  As in Kafka, it is a copy of that member under a new member ID, from epoch 0: with the same subscription, the group keeps its epoch and its target assignment.
- **A member commits in an epoch that it left behind, on the partitions that it had by then.**
  A commit can be on its way while its member takes the next epoch of its group.
  As a broker of Kafka does, the broker keeps the epoch in which a member was given each partition that it has or still has to give up, and takes an `OffsetCommit` in an older epoch of the member when that epoch is not before the one of any partition that it names.
  One partition that the member was given later, or does not have, refuses the whole commit with `STALE_MEMBER_EPOCH`, and with `ILLEGAL_GENERATION` for a member of the classic protocol, and so does an epoch that the member has not reached.
  A static member that leaves for now has its partitions from epoch 0 when it comes back, so a commit under its old member ID is refused.
- **A call waits on the clock of the broker.**
  A Fetch waits for its minimum of bytes for as long as it says.
  A `JoinGroup` waits for the other members of its group, for the rebalance timeout of the group at most.
  A member that sends no heartbeat within its session timeout leaves the group.
  The broker answers a call that waited under its [call ID](identity.md#call-id), when the wait ends.
- **No fetch session**, as [fetch sessions](#fetch-sessions) says.

### The nodes of a simulated cluster

One broker simulates a whole cluster.
Its [World](../domains/world.md) says which broker nodes the cluster has, and the state of each one: live, unresponsive or down.

- **Every node is an endpoint.**
  The broker [reports](#endpoints) the bootstrap endpoint and one endpoint for each node.
  The proxy opens a listener for each, on the [listeners of its environment](storage.md#brokers), with the ports in the order of the node IDs.
  A node keeps its address for the life of the World, as a broker of Kafka does: a node that goes down takes no port from the nodes behind it.
- **The state of a node is the state of its endpoint.**

  | A node is | Its endpoint | A request there |
  |---|---|---|
  | Live | Open | Is answered. |
  | Unresponsive | Open | Is taken, and never answered. The call stays in flight until its session ends. |
  | Down | Closed | Does not arrive: the proxy closed the listener and every session on it. |

- **The live node with the lowest ID answers on the bootstrap endpoint.**
  The bootstrap endpoint is open while a node of the cluster is live or unresponsive.
  When no node is live, nobody answers there.
- **An answer names a node at the listener of its endpoint.**
  The engine tells the broker the address that each listener got, as it tells every backend.
  Metadata, `DescribeCluster`, `FindCoordinator` and the answers that name a new leader then name that address,
  on the host under which clients see the proxy, or under the [advertised listener](storage.md#brokers) of its port.
  A node that is down is left out, and a node that is unresponsive is named: a client learns that it is unresponsive by talking to it.
- **A group has one coordinator, and the World holds it.**
  The first request that names a group gives it a coordinator, by the rule with which Kafka picks one:
  Kafka's hash of the group ID picks one of the nodes, counted in the order of their IDs.
  The same group gets the same coordinator in every run.
  It stays until a "coordinator moves" incident, also while its node is down:
  the group then has no coordinator, and `FindCoordinator` answers `COORDINATOR_NOT_AVAILABLE`.

### The configuration of a simulated cluster

A broker has Kafka's own properties, as [a Kafka client has](crates.md#principles):
the name, the meaning, the unit and the default of the property of a broker of Kafka.
The [world definition](../domains/world.md#seeding) sets them, for the cluster and for a topic, so a World behaves the same wherever it runs.
The broker acts on the properties of the first table below, and the world definition sets those.
It sets one more kind: the thirty or so that the brokers set for their topics, such as `log.retention.ms`, which this section describes further down.
The broker keeps those without acting on them, because the value of a property of a topic comes from them, and a client reads that value.
A client reads the properties of a topic and of a broker to learn what they do, so `DescribeConfigs` answers with every one that Kafka 4.4 has: for a topic, and [for a broker](#every-property-of-a-broker).

| Property of the cluster | Default | The broker |
|---|---|---|
| `auto.create.topics.enable` | `true` | Creates a topic that a Metadata request names and the World does not have, when the request allows it. |
| `num.partitions` | `1` | Gives a topic that many partitions when nobody says how many. |
| `default.replication.factor` | `1` | Gives a partition that many replicas when nobody says how many. |
| `message.max.bytes` | `1048588` | Is the `max.message.bytes` of a topic that sets none. |
| `min.insync.replicas` | `1` | Is the `min.insync.replicas` of a topic that sets none. |
| `offset.metadata.max.bytes` | `4096` | Refuses the offset of an `OffsetCommit` whose metadata is longer with `OFFSET_METADATA_TOO_LARGE`, and commits the other offsets of the request. |
| `group.initial.rebalance.delay.ms` | `3000` | Waits that long for more members before the first rebalance of an empty group. |
| `group.min.session.timeout.ms`, `group.max.session.timeout.ms` | `6000`, `1800000` | Refuses a member of the classic protocol whose session timeout lies outside them. |
| `group.consumer.session.timeout.ms` | `45000` | Lets a member of the consumer protocol go that long after its last heartbeat. |
| `group.consumer.heartbeat.interval.ms` | `5000` | Tells a member of the consumer protocol to send a heartbeat that often. |
| `group.consumer.migration.policy` | `bidirectional` | Lets a group with members of one protocol take a member of the other: `upgrade` turns a classic group into a consumer group when a member of the consumer protocol joins, `downgrade` turns it back when its last member of the consumer protocol leaves, `bidirectional` does both and `disabled` neither. |
| `group.consumer.assignors` | `uniform,range` | Lets a member of the consumer protocol ask for these assignors, and assigns the partitions of a group whose members ask for none with the first. |
| `authorizer.class.name` | Empty: no authorizer. | Has an [authorizer](../domains/acls.md#the-authorizer) when it names Kafka's standard one, `org.apache.kafka.metadata.authorizer.StandardAuthorizer`, and takes no other name. |
| `allow.everyone.if.no.acl.found` | `false` | Lets every client do everything with a resource that [no binding covers](../domains/acls.md#the-decision). It does nothing without an authorizer. |

A value of such a property reads from the world definition as a broker of Kafka reads it from its `server.properties`:
`TRUE` is `true`, a number reads as Java reads one, and a list may have white space around its commas.
A value that Kafka does not take is a reading error in Kafka's words, such as a `num.partitions` of 0.
A World is stricter than Kafka in three places, and says so in its own words:
a count of bytes or of milliseconds is at least 0 and `default.replication.factor` at least 1, where Kafka sets no bound,
and `group.consumer.assignors` names no other assignor than `uniform` and `range`, where Kafka also takes the name of a class.

| Property of a topic | Default | The broker |
|---|---|---|
| `max.message.bytes` | That of the cluster. | Refuses a larger batch with `MESSAGE_TOO_LARGE`. |
| `min.insync.replicas` | That of the cluster. | Refuses a Produce that asks for all in-sync replicas, while the partition has fewer of them, with `NOT_ENOUGH_REPLICAS`. A partition with fewer replicas than that needs all of them in sync, and no more, as in Kafka. |
| `message.timestamp.type` | `log.message.timestamp.type` of the brokers, or `CreateTime`. | Keeps the timestamps of the producer, or writes the time of the append with `LogAppendTime`. |
| Each of the 34 others that a topic of Kafka 4.4 has, such as `cleanup.policy` and `retention.ms`. | That of Kafka. | Keeps it and shows it, and does nothing else with it. |

Kafka acts on those 34, and the broker does not.
Most of them change what a broker does with its log, which no client sees.
Two of them make Kafka refuse a Produce, and a test of a client that relies on the refusal does not get it from the broker:

- `message.timestamp.after.max.ms`, an hour by default: Kafka refuses a record whose timestamp lies further ahead of its clock with `INVALID_TIMESTAMP`.
  `message.timestamp.before.max.ms` does the same for a timestamp that lies too far back, and refuses nothing by default.
  The broker takes a record whatever its timestamp says.
- `cleanup.policy` with `compact`: Kafka refuses a record without a key with `INVALID_RECORD`.
  The broker takes it.

`DescribeConfigs` answers for a topic with all 37 properties, as Kafka does:
each with its value, where the value comes from, its type, the properties that it falls back to, and Kafka's own documentation.
The answer to `CreateTopics` lists the same 37, in the order of their names.
The two answers tell a value in two ways, as they do in Kafka.
`DescribeConfigs` writes a value as Kafka read it: `TRUE` is `true`, `007` is `7`, and a ratio of `1` is `1.0`.
`CreateTopics` writes a value that the topic sets as the client wrote it.
A number reads as Java reads one, because that is how Kafka reads it:
a whole number in the digits of any script, and a ratio also as `1d`, as `0x1p-1` and as `NaN`, and never as `inf`.
`internal.segment.bytes`, which Kafka keeps to itself, is in both answers only for a topic that sets it.

A value comes from one of four places, and both answers say which:

| Where a value comes from | Kafka writes | Holds for |
|---|---|---|
| The topic | `DYNAMIC_TOPIC_CONFIG` | A property that the topic sets, also when it sets the default. |
| The cluster, while it runs | `DYNAMIC_DEFAULT_BROKER_CONFIG` | `min.insync.replicas`: a cluster of Kafka 4.4 sets it for every broker when it starts for the first time, to what its brokers have. |
| The configuration of the brokers | `STATIC_BROKER_CONFIG` | A property that the world definition sets, also when it sets the default. |
| Nobody | `DEFAULT_CONFIG` | Every other property. |

The brokers of a cluster set properties for their topics too.
A topic that does not set `retention.ms` takes `log.retention.ms` of its brokers, then `log.retention.minutes`, then `log.retention.hours`.
`DescribeConfigs` names the properties that a property falls back to from the first of them on, as Kafka does.
So a topic whose brokers set `log.retention.hours` alone takes its retention from there, and the answer names no property that it falls back to, and says that nobody set the value.
The world definition sets such a property of a broker in its `configs`, under the name that Kafka gives it.
A World starts with the values that a broker of Kafka starts with, and refuses the others in Kafka's words:
a `log.roll.ms` below 1, a `log.roll.jitter.ms` below 0, a retention of no time at all,
a `log.cleaner.min.compaction.lag.ms` above `log.cleaner.max.compaction.lag.ms`, and a flush interval below 0.
Kafka reads every property and then requires that of the value that counts.
So `log.retention.hours` may be 0 beside a `log.retention.ms` that is not, in whatever order a definition writes the two.
The broker keeps each of them to show where the property of a topic comes from, and acts on `log.message.timestamp.type` alone.

The broker refuses the properties of a new topic as Kafka does, with `INVALID_CONFIG`, in Kafka's words and in Kafka's order:
a property without a value, a name that Kafka does not know, a value that Kafka does not take,
and then `min.compaction.lag.ms` above `max.compaction.lag.ms`.
It refuses `remote.storage.enable` set to `true` too, because a simulated cluster has no tiered storage.
All of that comes after the name of the topic and before its partitions and its replicas.
A `CreateTopics` with a string of more than 32767 bytes gets no answer: Kafka reads no such string, in the name of a topic, the name of a property or its value, and closes the connection, and so does the broker.
A request before version 5 cannot hold one.

`DescribeConfigs` also answers for the other resources that Kafka has.
It refuses a name that Kafka refuses, for each of them, in Kafka's words.
A subscription to the metrics of clients has Kafka's three defaults.
The loggers of a broker are an empty list: the broker has no logger.
A group has the 21 properties that Kafka shows for a group, also a group that nobody made.
`consumer.session.timeout.ms` and `consumer.heartbeat.interval.ms` have what the cluster sets for `group.consumer.session.timeout.ms` and `group.consumer.heartbeat.interval.ms`, and fall back to them.
Every other one has the default of Kafka, and falls back to the property of a broker that Kafka takes it from, as `share.session.timeout.ms` does to `group.share.session.timeout.ms`.
The broker keeps no property that a group sets itself, and acts on none of the 21.

`super.users` is no property of the broker yet.
In a World without [principals](../domains/acls.md#the-principals-of-a-world), every client is the same principal, so it would name everyone or nobody.
Whether it comes for the Worlds that have them is an [open question](../open-questions.md#backends).

Who a client is has no property either.
The [principals of a World](../domains/acls.md#the-principals-of-a-world) are a key of the world definition and no property of a broker, because Kafka has no such property: `DescribeConfigs` never names them.

Nothing retains or compacts by itself.
Records leave a log through a "records expired" incident or a `DeleteRecords` call, and in no other way.

What clients produce stays in memory, and nothing bounds it until `broker.storage` of its [environment](storage.md#environments) does.
With it, a World keeps that many bytes of produced records, and a Produce that finds no room is answered with `KAFKA_STORAGE_ERROR`, as on a broker whose disk is full.
That property is ours, and Kafka has none like it: it bounds the memory of the process, and not the behaviour of the cluster.

#### Every property of a broker

`DescribeConfigs` answers for a broker with every property that a broker of Kafka 4.4 has, some 350 of them, as Kafka does:
each with its value, where the value comes from, its type, whether Kafka keeps the value to itself, whether someone can change it while the cluster runs, the properties that it falls back to, and Kafka's own documentation.

| A property | Has | And comes from |
|---|---|---|
| That the world definition sets, of the cluster or for its topics. | The value of the World, as Kafka read it. | The configuration of the brokers. What the brokers set is listed as the definition wrote it, before the default. |
| `min.insync.replicas` | The value of the World. | The cluster, while it runs, as in a cluster of Kafka 4.4. |
| `node.id`, and `broker.id`, which Kafka fills in from it. | The ID of the node that answers. | The configuration of the brokers. |
| `process.roles` | `broker`. | The configuration of the brokers. |
| `controller.listener.names` | `CONTROLLER`, the name that the configurations of Kafka give the listener of the controllers. | The configuration of the brokers. |
| `advertised.listeners` | Where clients reach the node, as `PLAINTEXT://host:port`. No value for a node that no client reaches. | The configuration of the brokers. |
| Every other one. | The default of Kafka, or no value where Kafka gives it no default, as with `log.dirs`. | Nobody. |

Kafka gives `node.id`, `process.roles` and `controller.listener.names` no default, and no broker starts without them, so a node of a World sets them too.
`advertised.listeners` is optional: a broker of Kafka that leaves it out advertises its `listeners`, and a node of a World sets it where a client reaches the node.
The broker does nothing with a property of the last row.
That holds for every property of TLS and of SASL too: they are listed with the defaults of Kafka, the value of a password is never told, and a client that is configured for TLS or SASL still does not connect.

Properties that count for one value together are described as Kafka describes them.
`log.retention.ms` falls back to `log.retention.minutes` and to `log.retention.hours`, and the hours to nothing.
So with `log.retention.ms` set alone, the minutes have no value and fall back to nothing, and the hours have their default.
The same holds for `log.roll.ms` and `log.roll.jitter.ms` with their hours, and `log.flush.interval.ms` falls back to `log.flush.scheduler.interval.ms`.

The properties, their types, their defaults and their documentation are a table in the code of the broker.
`just broker-properties-refresh` writes it from what a broker of Kafka answers to `DescribeConfigs`, with the image of Kafka that the tests run.
The table holds the default of each property and nothing that the cluster of that broker set, so no node ID, listener or directory of one cluster reaches a World.

### The clock of a broker

The clock of a broker is virtual, and it is the clock of the whole environment:
the broker, the proxy in front of it, its rules, its scenario and its journal read it.

- **It starts with the World.**
  Its first instant is the `start` of the [world definition](../domains/world.md#seeding), and it runs at the speed of real time from the moment the environment starts.
- **Someone can pause it, set its speed, and step it.**
  A speed is a whole number of times real time.
  A step moves the clock forward by a duration, at once, whether it runs or stands still.
  The clock never goes back.
- **A step skips nothing.**
  It moves the clock through every instant that something waits for, in the order of those instants:
  a Fetch that waits, a session timeout, a delay of a lie, the lifetime of a rule and the end of a step.
  A wait that ends at an earlier instant ends before one at a later instant.
  What a wait of the proxy then does runs in the task of its session, and a step does not wait for it.
- **Real clients live in real time.**
  A client counts its own timeouts on its own clock.
  At sixty times real time, a session timeout of 45 seconds is over in less than one, and a client that sends a heartbeat every three seconds is late.
  On a clock that stands still, a Fetch that waits for records never ends, and the client gives up after its request timeout.
  A test that steps the clock therefore uses clients whose waits it controls, or steps over what it wants to skip and no further.
- **Changing the clock is an operation of the [control plane](control-plane.md#resources).**
  The journal of the environment records it.

### Staying faithful

A broker is only useful when clients cannot tell it from a real cluster.

The tests of `test` hold a broker against a [real cluster](crates.md#a-real-cluster-in-a-test).
The same requests go to both, for every API that the broker speaks, at every version that Kafka advertises and the codec writes, with the requests that Kafka refuses among them.
The answers match, apart from what two real clusters would answer differently too: addresses, the IDs that a cluster makes up, and times.
Both sides of that comparison share the codec, so a fault that the codec makes the same way in both directions stays hidden from it.

Two more checks keep it honest behind a proxy:

- A scenario that only uses lies gives the same verdicts
  in front of a real cluster and in front of a broker.
- A proxy reaches a broker over TCP as well.
  `gmq start --upstream` can point at the listeners of a `gmq start --simulated`.
  The verdicts match the ones from the function-call path.

A third check holds the authorizer to Kafka's.
The same bindings go into a World and into a [real cluster with an authorizer](crates.md#a-real-cluster-in-a-test),
the same requests go to both, and the answers agree: the error of every refusal, where it stands, and the authorized operations.
That World has no principals, and no incident changes its bindings: both are [GaslightMQ's own](../domains/acls.md#what-kafka-does-not-have), and a real cluster has nothing to hold them against.

## Schema registry

Clients that use Avro or Protobuf look up schemas in a schema registry.
An [environment](storage.md#environments) says which registry belongs to it.

| Environment has | Registry | Used for |
|---|---|---|
| A broker | Built in. It serves the schemas that the topics of its World name, over the registry's HTTP interface. | Consumers decode the broker's [records](../domains/world.md#schemas). |
| A proxy in front of a real cluster | The real one, by URL. | The proxy decodes records for data lies, and the UI shows records decoded. |

```yaml
schema_registry:
  listen: 0.0.0.0:8081        # built in, next to a broker
```

```yaml
schema_registry:
  url: https://schema-registry.staging.internal:8081   # the real one
```

The URL of a real registry holds no user name and no password, because [no file holds a secret](storage.md#secrets).
The error for such a URL does not repeat it.

### The built-in registry

The built-in registry gives every schema an ID that follows from the workspace alone,
so the bytes of a record are the same in every run.
A subject is named after its topic, such as `orders.eu-value`, unless the topic says otherwise.
[Schemas](../domains/world.md#schemas) says how a World gets its subjects and their IDs.

The built-in registry answers truthfully.
Rules do not apply to it.

It speaks the HTTP interface that the clients of a schema registry speak, as far as a client needs it to read and to write records.
Every body is JSON, with the content type `application/vnd.schemaregistry.v1+json`.

| Request | Answer |
|---|---|
| `GET /subjects` | The subjects, in the order of their names. |
| `GET /subjects/{subject}/versions` | `[1]`: a subject has one version. |
| `GET /subjects/{subject}/versions/{version}` | The subject, its ID, its version, the type of its schema and the schema. `{version}` is `1` or `latest`. |
| `GET /subjects/{subject}/versions/{version}/schema` | The schema alone. |
| `GET /schemas/ids/{id}` | The schema of that ID, and its type. |
| `GET /schemas/ids/{id}/versions` | Every subject that has the schema, with its version. |
| `GET /schemas/types` | `["AVRO", "JSON", "PROTOBUF"]`. |
| `POST /subjects/{subject}` | The subject, its ID and its version, when the subject has the schema of the body. |
| `POST /subjects/{subject}/versions` | `{ "id": … }`, when the subject has the schema of the body: a producer that registers the schema it writes with gets the ID that the World gave it. |
| `GET /config`, `GET /config/{subject}` | `{ "compatibilityLevel": "NONE" }`. |
| `GET /mode` | `{ "mode": "READONLY" }`. |

- **The registry is read-only.**
  Its schemas are files of the workspace, so no request changes them.
  A registration of a schema that the subject does not have, and every other request that would change something,
  is refused with status `422` and the error code `42205`, as a registry in read-only mode refuses it.
- **Two schemas are the same when their format reads them as the same schema.**
  The spacing of a schema does not count, and neither does the order of the keys of a JSON document.
- **What is not there is not found.**
  A subject, a version or an ID that the registry does not have is answered with status `404`
  and the error code of the interface for it: `40401`, `40402` and `40403`.
  A schema that does not read is answered with `422` and `42201`.
- **It is a listener of its environment.**
  It starts and stops with the environment, and its address [must not overlap](storage.md#several-environments-in-one-process) another listener.
- **It speaks plain HTTP**, without TLS and without credentials.

## One UI for both

The UI talks to the control plane of the process.
The environment switcher changes which environment the UI shows.
Nothing restarts, and no client loses its connection.

- Views and actions that work on both backends look the same.
- Incidents are offered only for an environment with a broker.
- The World view appears only when the environment has a broker.
- Every other view is there for every environment, because every environment has a proxy.

A recording made on the Upstream backend can [seed](../domains/world.md#seeding) a World for the Simulated backend.
