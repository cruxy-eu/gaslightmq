# ACLs

A broker can have an authorizer, as a cluster of Kafka can.
The authorizer decides what each client may do, from the ACL bindings that the [World](world.md) holds.
Every call asks it, and so does every answer that tells a client what it may do.
A permission therefore holds on every call and on every API.

A proxy in front of a real cluster has no ACLs of its own.
The real cluster has its authorizer, and holds that truth.

## Concepts

| Concept | Is |
|---|---|
| **Authorizer** | The part of a broker that decides whether a client may do an operation on a resource. A World has one, or none. |
| **Binding** | One ACL of Kafka: a resource pattern, a principal, a host, an operation and a permission. |
| **Resource** | What an operation is done on: a topic, a group, the cluster or a transactional ID. |
| **Resource pattern** | The resources that a binding covers: one name, every name that starts with a prefix, or every name. |
| **Principal** | Who a client is to the authorizer, such as `User:ANONYMOUS`. |
| **Operation** | What a client does to a resource, by the name that Kafka gives it: `READ`, `WRITE`, `DESCRIBE`. |
| **Permission** | `ALLOW` or `DENY`. |

## A permission is part of the truth

A [lie](lies-and-incidents.md#a-lie-or-an-incident) is one call wide.
A refusal that answers a Produce with `TOPIC_AUTHORIZATION_FAILED` says nothing about any other call:
Metadata still tells the client that it may write, and so does `DescribeTopicPartitions`.

A binding is part of the World, so it is part of the truth.
A World that denies `WRITE` on `orders.eu` refuses every Produce there,
and every answer that names the authorized operations of `orders.eu` leaves `WRITE` out.
The client hears the same from every API, for as long as the binding is there.

Lies still come from the proxy in front of the broker, and they apply on top:
a rule can refuse a call that the authorizer allows.

## The authorizer

- **A World has an authorizer when its cluster names one.**
  `authorizer.class.name` is the [property of a broker of Kafka](../architecture/backends.md#the-configuration-of-a-simulated-cluster), and it is empty until a world definition sets it.
  The broker imitates Kafka's standard authorizer, so the property takes one value:
  `org.apache.kafka.metadata.authorizer.StandardAuthorizer`.
  Any other value is a [reading error](../architecture/storage.md#reading).
- **Without an authorizer, every client may do everything.**
  Nothing is checked, every answer names every operation that Kafka supports for a resource,
  and the [ACL APIs](#the-acl-apis) answer `SECURITY_DISABLED`.
  This is a cluster of Kafka with its defaults, and the [empty World](world.md#the-empty-world).
- **The authorizer is there for the whole life of a World.**
  The property is one that a broker of Kafka reads when it starts.
  No incident and no call turns an authorizer on or off.
- **With an authorizer, a client may do what a binding allows, and nothing else.**
  A World with an authorizer and no binding lets a client do nothing: every call that [needs a permission](#what-each-call-needs) is refused.
  `allow.everyone.if.no.acl.found` changes that, as [the decision](#the-decision) says.
- **Whoever is no client is asked nothing.**
  The control plane reads the World, previews its records, applies incidents, saves it and seeds it, and the authorizer has no part in any of them.

## Bindings

A binding is what Kafka calls an ACL binding, with the parts and the values that Kafka gives it.

| Part | Values |
|---|---|
| Resource kind | `topic`, `group`, `cluster` or `transactional.id`. |
| Resource name | The name of the topic, the ID of the group or the transactional ID. The cluster has one name, `kafka-cluster`. |
| Pattern type | `LITERAL`: the resource of that name, or every resource of the kind when the name is `*`. `PREFIXED`: every resource whose name starts with the name. |
| Principal | `User:` and a name, or `User:*` for everyone. |
| Host | `*` for every host, one address, or a range of addresses such as `10.0.4.0/24`. IPv4 or IPv6. Kafka checks a range and no single address: a host without a slash is text, and it matches the client whose address is written the same. |
| Operation | One of the operations below, or `ALL`. |
| Permission | `ALLOW` or `DENY`. |

Each kind of resource supports the operations that Kafka supports for it.

| Kind | Operations |
|---|---|
| Topic | `READ`, `WRITE`, `CREATE`, `DELETE`, `ALTER`, `DESCRIBE`, `DESCRIBE_CONFIGS`, `ALTER_CONFIGS` |
| Group | `READ`, `DELETE`, `DESCRIBE`, `DESCRIBE_CONFIGS`, `ALTER_CONFIGS` |
| Cluster | `CREATE`, `ALTER`, `DESCRIBE`, `CLUSTER_ACTION`, `DESCRIBE_CONFIGS`, `ALTER_CONFIGS`, `IDEMPOTENT_WRITE` |
| Transactional ID | `DESCRIBE`, `WRITE`, `TWO_PHASE_COMMIT` |

- **A binding names a resource, and does not need it.**
  A binding for a topic that is not there waits for it, and covers the topic from the moment a client creates it.
  A topic that goes leaves its bindings behind.
- **A binding is kept as it was made, whatever it names.**
  Kafka takes a binding for any principal, and for an operation that its kind of resource does not support, and so does the World.
  Such a binding is listed, and it decides nothing.
- **The World holds a binding once.**
  Two bindings are the same when every part is the same.
- **A binding for a transactional ID decides nothing yet.**
  The broker has [no transactions](../README.md#first-version), so no call asks about one.
  The bindings are kept, and the transactions ask about them when they arrive.

### Writing a binding

A binding has one written form: in a [world definition](world.md#the-keys-of-a-world-definition), in the action of a rule, in a preset and on the control plane.

```yaml
acls:
  - { allow: [READ, DESCRIBE], resource: topic:orders.eu }
  - { deny: WRITE, resource: topic:orders., pattern: PREFIXED, host: 10.0.4.27 }
  - { allow: ALL, resource: group:* }
  - { allow: IDEMPOTENT_WRITE, resource: cluster }
```

| Key | Default | Says |
|---|---|---|
| `allow` or `deny` | Required: one of the two. | The permission, and under it the operation, or a list of operations. |
| `resource` | Required. | The kind and the name, with a colon between them: `topic:orders.eu`, `group:analytics-etl`, `transactional.id:payments-tx-1`. The cluster is `cluster`, without a name. |
| `pattern` | `LITERAL` | The pattern type. |
| `principal` | `User:*` | The principal. |
| `host` | `*` | The host. |

- **An entry with several operations is several bindings**, one for each operation.
  Whoever lists the bindings of a World sees each of them.
- **The name is everything after the first colon.**
  A group ID may hold a colon itself: `group:billing:eu` is the group `billing:eu`.
- **An entry that is no binding is a reading error.**
  A kind that the table does not have, an empty name, an operation that Kafka does not have, a principal without a colon, an empty host and a host with a slash that is no range each fail, with the path of the key.
- **The action of a rule may leave the name out.**
  `resource: topic` is then about the topics of the call that fires the rule. See [incidents](#incidents).

## The decision

The authorizer decides one question at a time: may this client do this operation on this resource?
It decides as Kafka's standard authorizer does.

A binding **covers** a resource when it has the kind of the resource, and its pattern holds the name:
a `LITERAL` binding of that name, a `LITERAL` binding of `*`, or a `PREFIXED` binding whose name the name starts with.

A binding **matches** a question when it covers the resource, and each of these holds:

| Part | Matches when |
|---|---|
| Principal | It is the principal of the client, or `User:*`. |
| Host | It is `*`, the address of the client as text, or a range that holds the address. |
| Operation of a `DENY` binding | It is the operation, or `ALL`. |
| Operation of an `ALLOW` binding | It is the operation, or `ALL`. For `DESCRIBE`, it may also be `READ`, `WRITE`, `DELETE` or `ALTER`. For `DESCRIBE_CONFIGS`, it may also be `ALTER_CONFIGS`. |

| The bindings of the World | The client |
|---|---|
| A `DENY` binding matches. | May not. A `DENY` wins over every `ALLOW`. |
| No `DENY` binding matches, and an `ALLOW` binding does. | May. |
| No binding matches, and some binding covers the resource. | May not. |
| No binding covers the resource. | May not, or may when `allow.everyone.if.no.acl.found` is `true`. |

- **Allowing an operation allows describing.**
  A client that may read, write, delete or alter a resource may describe it, and one that may alter its configs may describe them.
  A `DENY` implies nothing: a binding that denies `READ` leaves `DESCRIBE` alone.
- **`allow.everyone.if.no.acl.found` is about the resource, and not about the client.**
  It allows where no binding covers the resource at all, whatever its principal, its host and its operation.
  One binding on `orders.eu` closes the whole topic to everyone that no binding allows:
  a binding that denies `WRITE` there also ends the reading, because nothing allows it any more.
  Whoever wants to take one operation away starts from an [open World](#an-open-world) instead.
- **Some calls ask whether a client may write to any topic.**
  [`InitProducerId`](#what-each-call-needs) does.
  The answer is Kafka's own rule for it, step by step:
  1. A client that may write to a topic of the name `hardcode` may. Kafka asks this first, to find a super user, and it also holds where `allow.everyone.if.no.acl.found` is `true` and no binding covers that name.
  2. A `DENY` binding of `WRITE` or `ALL` on the `LITERAL` topic `*`, whose principal and host match: the client may not.
  3. An `ALLOW` binding of `WRITE` or `ALL` on the `LITERAL` topic `*`, whose principal and host match: the client may.
  4. An `ALLOW` binding of `WRITE` or `ALL` on a name, whose principal and host match: the client may, unless a `DENY` binding of `WRITE` or `ALL`, whose principal and host match, cancels it.
     A `PREFIXED` deny cancels an allow, `LITERAL` or `PREFIXED`, whose name starts with the name of the deny, or is that name.
     A `LITERAL` deny cancels the `LITERAL` allow of the same name, and no `PREFIXED` allow.
  5. In every other case the client may not.

### An open World

A World that allows everything by its bindings is open, and a `DENY` then takes away exactly what it names.

```yaml
configs:
  authorizer.class.name: org.apache.kafka.metadata.authorizer.StandardAuthorizer
acls:
  - { allow: ALL, resource: topic:* }
  - { allow: ALL, resource: group:* }
  - { allow: ALL, resource: cluster }
```

Every client may do everything, as without an authorizer, and the [ACL APIs](#the-acl-apis) answer.
A binding that denies `WRITE` on `orders.eu` wins over the first of the three.
Every Produce to `orders.eu` is refused from then on, its authorized operations lose `WRITE` and keep the rest,
and every other topic stays as it was.

## Who a client is

A binding of Kafka tells clients apart by their principal and by their host.

- **Every client is `User:ANONYMOUS`.**
  The listeners of a proxy speak plain Kafka, and nothing authenticates a client.
  A broker of Kafka gives that principal to every client of a listener without authentication, and so does the broker.
  A binding for `User:ANONYMOUS` and one for `User:*` both match every client.
- **A binding for any other principal matches nobody.**
  The World keeps it, as Kafka keeps it, and the UI says that no client can be that principal.
- **The host is the address that the proxy saw the connection come from.**
  It is the `host` of the [identity](session.md#identity) of the session.
  The broker hears it when the connection opens.
  A connection whose host the broker never heard matches the bindings with the host `*`, and no other.
- **Two clients on one host are one client to the authorizer.**
  A binding knows no `client.id`, because Kafka's has none.
  Clients in containers of their own have addresses of their own, and a binding tells them apart.
  Clients of one machine, as in most tests, share the permissions of that machine.
  Whoever wants one of them refused alone uses a [refusal](lies-and-incidents.md#kinds-of-lies) with a [scope](targeting.md#scope), which is a lie and one call wide.

These wait until a listener authenticates its clients:

| Waits | Because |
|---|---|
| A principal of its own for each client | It comes from authentication, and there is none. |
| `super.users` | With one principal, it names everyone or nobody. |
| A `principal` field for selectors, and the principal of a client on the Clients board | Every client has the same one. |
| Bindings for delegation tokens and for users | They are about authentication itself. `CreateAcls` takes them, the World keeps them, and nothing asks about them. |

## What each call needs

A broker of Kafka asks its authorizer before it does anything else with a request, and the broker does the same.

- **The authorizer is asked first.**
  It is asked before the broker looks whether a topic is there, whether the node leads the partition and whether it coordinates the group.
  A client that may not describe a topic therefore never learns whether the topic exists.
- **A topic that a request names by its ID is looked up first.**
  The authorizer decides on names.
  An ID that the World does not have is answered with `UNKNOWN_TOPIC_ID`, whatever the client may do.
- **A refusal is as wide as what was asked about.**
  A request that names several topics or several groups is refused for the ones that the client may not touch, and the rest of it is done.
- **A call is asked when it arrives, and not again.**
  A Fetch that waits for records gets them, also when a binding denied the client `READ` in between, as in Kafka.
  The next Fetch is refused.
- **A node that is unresponsive answers nothing**, as for every call.
- **The cluster stands above its topics for creating and deleting them.**
  `CREATE` on the cluster creates any topic, and `DELETE` on the cluster deletes any topic, whatever the bindings of the topic say.
  Kafka asks for `DELETE` on the cluster although it lists none among the [operations of the cluster](#bindings):
  a binding of `ALL` on the cluster allows it, and so does one that names `DELETE` there.

### The cluster and its topics

| API | Needs | Without it |
|---|---|---|
| `ApiVersions` | Nothing. | |
| `DescribeCluster` | Nothing. | |
| Metadata | `DESCRIBE` on each topic. | A topic that the request names has `TOPIC_AUTHORIZATION_FAILED`, with its name and without its ID, or with its ID and without its name when the request named the ID. A request for every topic leaves the topic out. |
| Metadata that creates a topic | `CREATE` on the cluster, or on the topic. | The topic has `TOPIC_AUTHORIZATION_FAILED`, and it is not created. |
| `DescribeTopicPartitions` | `DESCRIBE` on each topic. | As Metadata. |
| `FindCoordinator` | `DESCRIBE` on the group. | `GROUP_AUTHORIZATION_FAILED` for that group, and no node. |
| `CreateTopics` | `CREATE` on the cluster, or on the topic. | `TOPIC_AUTHORIZATION_FAILED` for the topic, with the message `Authorization failed.` |
| `CreateTopics`, the configs in its answer | `DESCRIBE_CONFIGS` on the topic. | The topic is created, and its answer holds `TOPIC_AUTHORIZATION_FAILED` in place of its configs. |
| `DeleteTopics` | `DELETE` on the cluster, or `DESCRIBE` and `DELETE` on the topic. | `TOPIC_AUTHORIZATION_FAILED` for the topic. A topic that the request named by its ID keeps its name out of the answer when the client may not describe it. |
| `CreatePartitions` | `ALTER` on the topic. | `TOPIC_AUTHORIZATION_FAILED` for the topic. |
| `DescribeConfigs` | `DESCRIBE_CONFIGS` on the topic, or on the cluster for the properties of a broker. | `TOPIC_AUTHORIZATION_FAILED` or `CLUSTER_AUTHORIZATION_FAILED` for that resource. |

### The log

| API | Needs | Without it |
|---|---|---|
| Produce | `WRITE` on each topic. | `TOPIC_AUTHORIZATION_FAILED` on every partition of the topic. Nothing is written there. |
| Fetch | `READ` on each topic. | `TOPIC_AUTHORIZATION_FAILED` on every partition of the topic. |
| `ListOffsets` | `DESCRIBE` on each topic. | `TOPIC_AUTHORIZATION_FAILED` on every partition of the topic. |
| `OffsetForLeaderEpoch` | `DESCRIBE` on each topic. | `TOPIC_AUTHORIZATION_FAILED` on every partition of the topic. |
| `DeleteRecords` | `DELETE` on each topic. | `TOPIC_AUTHORIZATION_FAILED` on every partition of the topic. |
| `InitProducerId` | `IDEMPOTENT_WRITE` on the cluster, or `WRITE` on [any topic](#the-decision). | `CLUSTER_AUTHORIZATION_FAILED` for the request. |

### Groups

| API | Needs | Without it |
|---|---|---|
| `JoinGroup`, `SyncGroup`, `Heartbeat`, `LeaveGroup` | `READ` on the group. | `GROUP_AUTHORIZATION_FAILED` for the request. |
| `ConsumerGroupHeartbeat` | `READ` on the group. | `GROUP_AUTHORIZATION_FAILED` for the request. |
| `ConsumerGroupHeartbeat` that names topics | `DESCRIBE` on every topic that it subscribes to by name. | `TOPIC_AUTHORIZATION_FAILED` for the request. |
| `ConsumerGroupDescribe` | `DESCRIBE` on the group. | `GROUP_AUTHORIZATION_FAILED` for that group. |
| `ConsumerGroupDescribe`, the members in its answer | `DESCRIBE` on every topic that a member of the group is assigned, or is about to be. | `TOPIC_AUTHORIZATION_FAILED` for that group, with Kafka's message for it, and no members. |
| `OffsetCommit` | `READ` on the group, and `READ` on each topic. | `GROUP_AUTHORIZATION_FAILED` on every partition of the request, or `TOPIC_AUTHORIZATION_FAILED` on every partition of the topic. |
| `OffsetFetch` | `DESCRIBE` on the group, and `DESCRIBE` on each topic. | `GROUP_AUTHORIZATION_FAILED` for that group. A topic that the request names has `TOPIC_AUTHORIZATION_FAILED` on its partitions, and a request for every topic leaves the topic out. |
| `DescribeGroups` | `DESCRIBE` on the group. | `GROUP_AUTHORIZATION_FAILED` for that group. |
| `ListGroups` | `DESCRIBE` on the cluster, or on the group. | The group is left out. Nothing is refused. |
| `DeleteGroups` | `DELETE` on the group. | `GROUP_AUTHORIZATION_FAILED` for that group. |

- **A regular expression subscribes to what its member may describe.**
  A topic that the expression of a member of the consumer protocol names, and that the member may not describe, is no topic of its subscription.
  Nothing is refused.
- **A member that loses `READ` on its group stays a member.**
  Its next heartbeat is refused, and the group lets it go when its session times out, as in Kafka.
  A binding causes no rebalance by itself.

### ACLs

| API | Needs | Without it |
|---|---|---|
| `DescribeAcls` | `DESCRIBE` on the cluster. | `CLUSTER_AUTHORIZATION_FAILED` for the request. |
| `CreateAcls`, `DeleteAcls` | `ALTER` on the cluster. | `CLUSTER_AUTHORIZATION_FAILED` for the request. |

## Authorized operations

Some answers tell a client what it may do with a resource, as a field of bits with one bit for each operation.

| Answer | Tells the operations on |
|---|---|
| Metadata | Each topic, and the cluster in the versions that still carry it. |
| `DescribeCluster` | The cluster. |
| `DescribeTopicPartitions` | Each topic. |
| `DescribeGroups`, `ConsumerGroupDescribe` | Each group. |

- **The bits come from the authorizer.**
  For each operation that Kafka [supports for the kind](#bindings) of the resource, the broker asks the authorizer the question that a call would ask.
  The bit is set when the client may.
  A client that may not write to `orders.eu` reads that here, and hears it from Produce.
- **An operation that is implied is there.**
  A client with an `ALLOW` binding for `WRITE` alone has the bits of `WRITE` and of `DESCRIBE`.
- **Without an authorizer, every bit of the kind is set.**
- **The operations on the cluster need `DESCRIBE` on the cluster.**
  A client without it is told that it may do nothing there: no bit is set.
- **A client that did not ask is told nothing**, as today: the field holds the value that Kafka writes for "not asked".

## The ACL APIs

The broker speaks `DescribeAcls`, `CreateAcls` and `DeleteAcls`, and it advertises them whether its World has an authorizer or not, as a broker of Kafka does.

- **Without an authorizer, each is answered with `SECURITY_DISABLED`.**
  `DescribeAcls` holds it for the request, with the message `No Authorizer is configured on the broker`.
  `CreateAcls` holds it for every binding, and `DeleteAcls` for every filter, each with the message `No Authorizer is configured.`
- **`CreateAcls` adds bindings to the World.**
  A binding that the World has already is a success, and changes nothing.
  A binding that is none is refused with `INVALID_REQUEST`, and the others of the request are made:
  a kind, a pattern type, an operation or a permission that only a filter may have, an empty name,
  a cluster of another name than `kafka-cluster`, a principal without a colon, an empty host, and a host with a slash that is no range.
  Kafka checks nothing else of a host, so any other text is taken.
- **`DescribeAcls` lists the bindings that its filter matches**, grouped by their resource pattern.
- **`DeleteAcls` removes the bindings that a filter matches**, and answers each filter with the bindings that it removed.
  A filter that matches nothing is a success with no binding.
- **A filter matches as Kafka's does.**
  A part that the filter leaves open matches every value.
  The pattern type `MATCH` matches every binding that [covers](#the-decision) the name of the filter, and `ANY` matches every pattern type of that name.
- **A change counts from the next request on.**
  The answer comes when the World has changed.
- **A call and an incident change the bindings in one way.**
  The World has one way to add a binding and one to remove bindings, and each says what it changed.
  `CreateAcls`, `DeleteAcls` and the two [incidents](#incidents) all go through them, so a binding is checked and held once in the same way, whoever made it.
  They differ in what they make of a change that changes nothing: it is a success for a call, as in Kafka, and an incident that [cannot happen](#incidents).
- **A client that changes the bindings changes the World.**
  The control plane says [`world-changed`](../architecture/control-plane.md#the-state-of-a-world), and whoever shows the World reads it again.

## Incidents

Two [incidents](lies-and-incidents.md#incidents) change the bindings of a World.

| Incident | Name | The World afterwards | Cannot happen when |
|---|---|---|---|
| ACL added | `acl-added` | The World has the binding. | The World has no authorizer, or it has the binding already. |
| ACL removed | `acl-removed` | The binding is gone. | The World has no authorizer, or it does not have the binding. |

```yaml
action: { incident: acl-added, deny: WRITE, resource: topic:orders.eu }
```

```yaml
action: { incident: acl-removed, allow: READ, resource: group:analytics-etl, host: 10.0.4.27 }
```

- **An incident names a binding as [every binding is written](#writing-a-binding).**
  `acl-removed` names the binding itself, part by part, and no filter.
- **Several operations are several incidents**, one for each binding.
  Each happens or is rejected by itself.
- **The name of the resource can come from the call.**
  It is the [subject](rules.md#the-subject-of-an-incident) of the incident.
  `resource: topic` is about the topics of the rule's target on the call that fires it,
  `resource: group` about its `group` field, and `resource: transactional.id` about its `transactional.id` field.
  Each of them gives one incident.
  `resource: cluster` needs no name.
  An incident [by hand](../architecture/control-plane.md#an-incident-by-hand) has no call, and names its resource.
- **A pattern, a principal and a host never come from the call.**
  They are what the action writes, or their defaults.
- **Neither has a consequence.**
  No session ends and no group rebalances.
  Each client learns of the change from the answer to its next call.
- **The opposite incident is the way back.**
  Nothing undoes an incident, and disarming the rule that fired it leaves the binding where it is.

A permission that a client loses in the middle of its work is a rule or a step:

```yaml
name: write-access-revoked
title: The producer loses its right to write
mode: sequence
seed: 7
steps:
  - name: healthy
    until: { calls: 20, selector: { api: Produce, topic: orders.eu } }
  - name: revoked
    arm:
      - selector: { api: Produce, topic: orders.eu }
        action: { incident: acl-added, deny: WRITE, resource: topic }
        trigger: { nth: 1 }
    until: { after: 30s }
  - name: restored
    arm:
      - selector: { api: Produce, topic: orders.eu }
        action: { incident: acl-removed, deny: WRITE, resource: topic }
        trigger: { nth: 1 }
```

The Produce that fires the first rule still passes, because an incident takes effect after its call.
Every Produce after it is refused, and the producer reads the same from Metadata.

A [preset](lies-and-incidents.md#presets) leaves the name to the call, so one column of a pad grid serves every row:

```yaml
name: revoke-write
title: Deny writing to the topic
incident: acl-added
deny: WRITE
resource: topic
```

```yaml
name: restore-write
title: Allow writing to the topic again
incident: acl-removed
deny: WRITE
resource: topic
```

Both need a World with an authorizer, and they take away writing alone in an [open World](#an-open-world).

## In front of a real cluster

The Upstream backend rejects both incidents, as it [rejects every incident](../architecture/backends.md#capabilities).
A real cluster has its own authorizer, and whoever wants a permission to change there changes a binding of that cluster.

A proxy still refuses a call with `TOPIC_AUTHORIZATION_FAILED`, as a [refusal](lies-and-incidents.md#kinds-of-lies) with any error.
That lie is one call wide, and the authorized operations in the answers of the real cluster contradict it.
No lie rewrites them: see the [open question](../open-questions.md#backends).
