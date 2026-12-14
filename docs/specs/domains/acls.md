# ACLs

A broker can have an authorizer, as a cluster of Kafka can.
The authorizer decides what each client may do, from the ACL bindings that the [World](world.md) holds.
Every call asks it, and so does every answer that tells a client what it may do.
A permission therefore holds on every call and on every API.

The authorizer is Kafka's, and a few things around it are not: [what Kafka does not have](#what-kafka-does-not-have) lists them.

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
| **Principal mapping** | Which `client.id` makes a client which principal, in a World. Kafka has none: it is [GaslightMQ's own](#what-kafka-does-not-have). |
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

A binding has one written form: in a [world definition](world.md#the-keys-of-a-world-definition), in the [set](#the-set-of-an-incident) of an incident, whether a rule, a preset or the control plane writes it, and in the state that the control plane answers with.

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
  `resource: topic` is then about the topics of the call that fires the rule. See [names from the call](#names-from-the-call).
- **An entry under the scope of a replacement takes what the scope names.**
  It then leaves its `principal` or its `resource` out. See [the scope of a replacement](#the-scope-of-a-replacement).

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

- **A client is `User:ANONYMOUS`, unless its World says otherwise.**
  The listeners of a proxy speak plain Kafka, and nothing authenticates a client.
  A broker of Kafka gives that principal to every client of a listener without authentication, and so does the broker of a World without [principals](#the-principals-of-a-world).
  In such a World, a binding for `User:ANONYMOUS` and one for `User:*` both match every client.
- **A World can give a principal to a `client.id`.**
  Its definition says which `client.id` makes a client which principal, and a binding names that principal as it names any other.
  This is GaslightMQ's own, and [the principals of a World](#the-principals-of-a-world) says what it does.
- **A binding for a principal that no client is matches nobody.**
  The World keeps it, as Kafka keeps it, and the UI says that the World gives that principal to no client.
- **The host is the address that the proxy saw the connection come from.**
  It is the `host` of the [identity](session.md#identity) of the session.
  The broker hears it when the connection opens.
  A connection whose host the broker never heard matches the bindings with the host `*`, and no other.
- **Two clients on one host are one client to a binding of Kafka.**
  Such a binding knows no `client.id`.
  Clients in containers of their own have addresses of their own, and the host of a binding tells them apart.
  Clients of one machine, as in most tests, share the permissions of that machine, until the World gives each a principal of its own.

### The principals of a World

A world definition can say who its clients are, by the `client.id` that each sends.
No cluster of Kafka can: it is one of the things that [Kafka does not have](#what-kafka-does-not-have).

```yaml
principals:
  - { principal: User:orders-producer, client.id: orders-producer }
  - { principal: User:analytics, client.id: "analytics-*" }
  - { principal: User:billing, client.id: [billing-writer, billing-reader] }
```

| Key | Default | Says |
|---|---|---|
| `principal` | Required. | The principal that these clients are: `User:` and a name. |
| `client.id` | Required. | The `client.id` of these clients: a value, a list of values, or a [pattern](targeting.md#patterns). They are the forms of `is`, `is any of` and `matches` in the `match` of a [selector](targeting.md#selectors), plain or with the operator named, and there is no `is-not`. |

- **The first entry that holds the `client.id` of a client gives its principal.**
  The entries are asked in the order of the definition.
- **A value that can never give its principal is a reading error.**
  A value that an entry above it holds, as a value or by a pattern, is never reached, and neither is a pattern that an entry above it has as the same text.
  Each fails with the path of its key, and the reason names the entry that holds it.
  Whoever wants one client out of a pattern writes its `client.id` above the pattern.
  A pattern is held against no other pattern: of two patterns that overlap, the upper one decides where both hold.
- **A client that no entry holds is `User:ANONYMOUS`**, as on a plain listener of Kafka.
  So is a client that sends no `client.id`: no value and no pattern holds what is not there.
  A binding for `User:ANONYMOUS` is then about the clients that the World does not know, and one for `User:*` about every client.
- **A connection has one principal.**
  It follows from the `client.id` of the first request of the connection that the broker takes, and it stays for as long as the connection does.
  A connection whose first request carries no `client.id` is `User:ANONYMOUS`, and stays it when a later request carries one.
  A later request with another `client.id` changes nothing either.
  A principal of Kafka belongs to its connection in the same way, and a [session](session.md#lifecycle) keeps the `client.id` of its first request too.
  A request of a connection that the broker never heard open has its principal, and [no host](#who-a-client-is).
- **Several clients can be one principal, and a client has one.**
  A pattern, a list and two entries of one principal each give it to several clients, as the replicas of a service share one user.
- **From the principal on, everything is Kafka's.**
  [The decision](#the-decision), the [authorized operations](#authorized-operations) and the [ACL APIs](#the-acl-apis) take the principal as they would take one that authentication gave.
  `DescribeAcls` lists a binding with the principal that it names, and no answer of Kafka's protocol says which `client.id` a World takes for it.
- **The principals are there for the whole life of a World.**
  No incident and no call changes who a client is.
  What a client may do changes with the bindings that name its principal.
- **A `client.id` proves nothing.**
  A client sends whatever `client.id` it likes, and nothing checks it.
  The principals of a World tell the clients of a test apart, and they keep nobody out.
- **An entry that gives no principal is a reading error.**
  A `principal` that is not `User:` and a name, the principal `User:*`, an entry without a `client.id` and a list without a value each fail, with the path of the key.
  Authentication gives a client a `User:` principal, so a principal of another kind is one that it could never take over.
  `User:*` is every client in a binding, and no client is it.
  The principal of an entry is therefore a value of its own, with an error of its own: the principal that a client can be.
  The principal of a binding stays what Kafka takes there: any kind, and `User:*`.
  A definition with `principals` whose cluster names no authorizer fails too: nothing would ask who a client is.
- **An entry may name `User:ANONYMOUS`.**
  It keeps a `client.id` out of a pattern that stands below it.

The principals stand in for authentication, and they give way to it.

- **A listener that authenticates says who its clients are.**
  The principal of such a client is the one that its authentication gives, as in Kafka, and `principals` is not asked about it.
- **A world definition reads as before.**
  Its bindings name principals, and not `client.id`s.
  A client that authenticates as the user `orders-producer` is `User:orders-producer`, and the bindings of the definition are about it without a change.
- **`principals` stays for the listeners that authenticate nobody.**
  Nothing in it is a credential, so it holds nothing that authentication has to take over.

These wait until a listener authenticates its clients:

| Waits | Because |
|---|---|
| A principal that a client has proven | It comes from authentication, and there is none. |
| A `principal` field for selectors | The proxy does not know whom a World takes a client for. A selector tests the `client.id` itself. |
| Bindings for delegation tokens and for users | They are about authentication itself. `CreateAcls` takes them, the World keeps them, and nothing asks about them. |

`super.users` is no property of the broker yet.
With the principals of a World it can name some clients and not all of them: see the [open question](../open-questions.md#backends).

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
- **The bits are those of the client that asks.**
  The authorizer answers for the principal and the host of its connection.
  Two clients of one host read different bits where their World gives them [principals of their own](#the-principals-of-a-world).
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
  The World has one way to change its bindings: it takes the bindings that go and the bindings that come, changes both in one step, and says what it changed.
  `CreateAcls`, `DeleteAcls` and the three [incidents](#incidents) all go through it, so a binding is checked and held once in the same way, whoever made it.
  A call answers for each binding and each filter of its request by itself, as in Kafka, and an incident happens or is rejected with its whole [set](#the-set-of-an-incident).
  They also differ in what they make of a change that changes nothing: it is a success for a call, as in Kafka, and an incident that [cannot happen](#incidents).
- **A client that changes the bindings changes the World.**
  The control plane says [`world-changed`](../architecture/control-plane.md#the-state-of-a-world), and whoever shows the World reads it again.

## Incidents

Three [incidents](lies-and-incidents.md#incidents) change the bindings of a World.
Each holds a set of bindings, and changes the World once.

| Incident | Name | The World afterwards | Cannot happen when |
|---|---|---|---|
| ACLs added | `acls-added` | The World has every binding of the set. | The World has no authorizer, or it has every binding of the set already. |
| ACLs removed | `acls-removed` | Every binding of the set is gone. | The World has no authorizer, or it has no binding of the set. |
| ACLs replaced | `acls-replaced` | The bindings of its [scope](#the-scope-of-a-replacement) are the bindings of the set, and no other. | The World has no authorizer, or the bindings of the scope are those of the set already. |

```yaml
action: { incident: acls-added, deny: WRITE, resource: topic:orders.eu }
```

```yaml
action:
  incident: acls-removed
  acls:
    - { allow: [READ, DESCRIBE], resource: topic:orders.eu, principal: User:analytics }
    - { allow: READ, resource: group:analytics-etl, principal: User:analytics }
```

```yaml
action:
  incident: acls-replaced
  of: { principal: User:orders-producer }
  acls:
    - { allow: [READ, DESCRIBE], resource: topic:orders., pattern: PREFIXED }
```

- **An incident is one change, however many bindings it holds.**
  The broker applies the whole set before it takes its next request, so no call is decided on a half of it.
  The journal records one entry, and the control plane says once that the World changed.
- **None of them ends a session or starts a rebalance.**
  Each client learns of the change from the answer to its next call.
- **Nothing undoes an incident.**
  The way back from "ACLs added" is "ACLs removed" with the bindings that it added, and the other way round.
  Those are the bindings of the incident [as the broker applied it](#the-set-of-an-incident), and not always the set that someone wrote:
  "ACLs removed" with the written set also takes away a binding that was there before.
  The way back from a replacement is another replacement, with the bindings that its scope held before, which its [consequences](#the-scope-of-a-replacement) tell.
  Disarming the rule that fired an incident leaves the bindings where they are.

Kafka has no call that does what an incident does: see [what Kafka does not have](#what-kafka-does-not-have).

### The set of an incident

- **An incident writes its bindings [as every binding is written](#writing-a-binding).**
  One entry stands beside the name of the incident, or a list of entries under `acls`, and never both.
  "ACLs replaced" always writes `acls`, also for one entry and for none.
- **An entry with several operations is several bindings of the one set**, and not an incident for each.
- **The set is taken as bindings.**
  A binding that two entries give is in the set once, as the World [holds it once](#bindings).
- **An incident happens when it changes something.**
  "ACLs added" whose set the World has in part adds the rest, and "ACLs removed" removes the ones that are there.
  Either cannot happen only when nothing would change.
- **An incident as applied holds what it changed.**
  When the broker applies "ACLs added", it narrows the set to the bindings that the World did not have, and the set of "ACLs removed" to the ones that it had.
  The journal and the answer to an [incident by hand](../architecture/control-plane.md#an-incident-by-hand) hold that set, so both say what the incident did, and "ACLs removed" with it takes back exactly that.
  The set of a replacement is not narrowed: it says what its scope holds afterwards, and its [consequences](#the-scope-of-a-replacement) say what changed.
- **"ACLs removed" names its bindings part by part, and no filter.**
  Whoever wants every binding of a principal or of a resource gone replaces them with none.
- **A set without a binding is a reading error** for "ACLs added" and "ACLs removed".
  "ACLs replaced" takes one: `acls: []` leaves its scope without a binding.

### The scope of a replacement

"ACLs replaced" names the bindings that it replaces under `of`: those of a principal, those of a resource pattern, or those of both.

| `of` | The bindings of the scope |
|---|---|
| `{ principal: User:orders-producer }` | Every binding that names this principal. |
| `{ resource: topic:orders.eu }` | Every binding of this resource pattern. Its pattern type is `LITERAL`, or what `pattern` says beside it. |
| `{ principal: User:orders-producer, resource: topic:orders.eu }` | Every binding that names both. |

- **`of` is required, and names a principal, a resource or both.**
  No incident replaces every binding of a World at once.
- **A scope holds the bindings that say what it says, and not the ones that match.**
  The scope of `User:orders-producer` holds no binding for `User:*`, although such a binding matches that client.
  The scope of `topic:orders.eu` holds no binding of the `PREFIXED` pattern `topic:orders.` and none of `topic:*`, although both cover the topic.
  A replacement therefore leaves what the World allows or denies everyone:
  a client that is to lose what a binding for `User:*` allows gets a `DENY` in the set of its principal.
- **An entry takes what its scope names.**
  Under a scope with a principal, an entry has that principal, and not the default.
  Under a scope with a resource, an entry leaves `resource` and `pattern` out, and has those of the scope.
  An entry that names another principal or another resource is a reading error: the bindings of the scope would not be the set afterwards.
- **A scope is written in full.**
  Nothing of it [comes from the call](#names-from-the-call): `of: { resource: topic }` is a reading error.
  An entry of its set may still leave its name to the call.
- **A replacement has its two halves as [consequences](lies-and-incidents.md#consequences).**
  "ACLs removed" holds the bindings of the scope that the set does not have, and "ACLs added" the bindings of the set that the World does not have.
  A half without a binding is left out, and a replacement without a half cannot happen.
  The journal and the answer to an [incident by hand](../architecture/control-plane.md#an-incident-by-hand) hold them, so both say what a client lost and what it got.
- **A replacement is expanded when it is applied, and both happen in one step.**
  The broker reads the bindings of the scope as the World holds them at that instant, and applies the two halves before it takes anything else: [an incident happens as a whole](../architecture/crates.md#the-broker-is-a-state-machine-too).
  Whoever wrote or fired the replacement never worked the halves out, so they are never those of an older World.
  A `CreateAcls` or a `DeleteAcls` of a client is a request, and the broker takes one thing at a time:
  it comes before the replacement, which then replaces what it left, or after it, and never between what the replacement read and what it changed.

### Names from the call

- **The name of a resource can come from the call.**
  It is the [subject](rules.md#the-subject-of-an-incident) of the incident.
  An entry with `resource: topic` is about the topics of the rule's target on the call that fires it,
  one with `resource: group` about its `group` field, and one with `resource: transactional.id` about its `transactional.id` field.
  `resource: cluster` needs no name.
- **Every name that the call offers goes into the one set.**
  A Produce to three topics that fires `deny: WRITE, resource: topic` is one incident with three bindings.
  Every other incident happens once for each subject that its call offers, and an ACL incident happens once for each firing.
- **An entry that finds no name leaves the rule unfired.**
  A set is applied whole or not at all, so one entry with `resource: group` on a call of a client without a group keeps back every other entry too.
  The call counts as a match, and the explanation names the subject that was missing, [as for every incident](rules.md#the-subject-of-an-incident).
- **A pattern, a principal and a host never come from the call.**
  They are what the action writes, or their defaults.
  A rule about one client names the principal of that client in its action.
- **An incident [by hand](../architecture/control-plane.md#an-incident-by-hand) has no call**, and names every resource of its set.

### A permission that changes

A permission that a client loses in the middle of its work is a rule or a step.
The world of this scenario gives the producer a [principal of its own](#the-principals-of-a-world):

```yaml
name: orders-by-client
configs:
  authorizer.class.name: org.apache.kafka.metadata.authorizer.StandardAuthorizer
principals:
  - { principal: User:orders-producer, client.id: orders-producer }
  - { principal: User:analytics, client.id: "analytics-*" }
acls:
  - { allow: ALL, resource: topic:orders., pattern: PREFIXED, principal: User:orders-producer }
  - { allow: IDEMPOTENT_WRITE, resource: cluster, principal: User:orders-producer }
  - { allow: [READ, DESCRIBE], resource: topic:orders., pattern: PREFIXED, principal: User:analytics }
  - { allow: READ, resource: group:analytics-, pattern: PREFIXED, principal: User:analytics }
```

```yaml
name: producer-read-only
title: The producer loses its right to write
mode: sequence
seed: 7
steps:
  - name: healthy
    until: { calls: 20, selector: { api: Produce, topic: orders.eu } }
  - name: read-only
    arm:
      - selector: { api: Produce, topic: orders.eu }
        action:
          incident: acls-replaced
          of: { principal: User:orders-producer }
          acls:
            - { allow: [READ, DESCRIBE], resource: topic:orders., pattern: PREFIXED }
        trigger: { nth: 1 }
    until: { after: 30s }
  - name: restored
    arm:
      - selector: { api: Produce, topic: orders.eu }
        action:
          incident: acls-replaced
          of: { principal: User:orders-producer }
          acls:
            - { allow: ALL, resource: topic:orders., pattern: PREFIXED }
            - { allow: IDEMPOTENT_WRITE, resource: cluster }
        trigger: { nth: 1 }
```

The step `read-only` changes the World once, and the journal holds one entry for it.
Its consequences say what changed: `ALL` on the topics and `IDEMPOTENT_WRITE` on the cluster went, and `READ` and `DESCRIBE` on the topics came.
The Produce that fires the rule still passes, because an incident takes effect after its call.
Every Produce of the producer after it is refused, and the producer reads the same from Metadata.
The consumers that are `User:analytics` read on, although they share a machine with the producer.

A [preset](lies-and-incidents.md#presets) leaves the name to the call, so one column of a pad grid serves every row:

```yaml
name: revoke-write
title: Deny writing to the topic
incident: acls-added
deny: WRITE
resource: topic
```

```yaml
name: restore-write
title: Allow writing to the topic again
incident: acls-removed
deny: WRITE
resource: topic
```

Both need a World with an authorizer, and they take away writing alone in an [open World](#an-open-world).
Their bindings are for `User:*`, so they are about every client.

A preset that replaces is one position of a switch.
It leaves the same bindings whatever stood there before, so what a press leaves does not depend on the press before it.
A press on the position that the switch already stands in changes nothing:
its incident cannot happen, as every incident that would change nothing, and the World stays as it is.

```yaml
name: orders-producer-read-only
title: The orders producer may only read
incident: acls-replaced
of: { principal: User:orders-producer }
acls:
  - { allow: [READ, DESCRIBE], resource: topic:orders., pattern: PREFIXED }
```

```yaml
name: orders-producer-full-access
title: The orders producer may do everything with its topics
incident: acls-replaced
of: { principal: User:orders-producer }
acls:
  - { allow: ALL, resource: topic:orders., pattern: PREFIXED }
  - { allow: IDEMPOTENT_WRITE, resource: cluster }
```

## What Kafka does not have

The authorizer decides as Kafka's standard authorizer does, and every call is refused as a broker of Kafka refuses it.
Three things here are GaslightMQ's own.

| GaslightMQ's own | A cluster of Kafka |
|---|---|
| [The principals of a World](#the-principals-of-a-world): a principal that follows from a `client.id`. | Gives `User:ANONYMOUS` to every client of a listener that authenticates nobody, whatever its `client.id`. |
| The three [incidents](#incidents): a set of bindings that changes in one step, and a replacement. | Changes its bindings through `CreateAcls` and `DeleteAcls` alone. Each answers for every binding and every filter by itself, and neither replaces. |
| [What the authorizer answers a client](../architecture/control-plane.md#access) that is not there, and what decided it. | Tells each client its own authorized operations, and nothing about another client. |

- **They change who a client is and when the bindings change, and never how the authorizer decides.**
  A principal of a World is decided on as every principal is.
  The World after an incident is one that `DeleteAcls` and `CreateAcls` could have left: what Kafka cannot do is get there in one step.
- **A World without them is a cluster of Kafka with the same bindings.**
  A World without `principals`, whose bindings came from its definition and from `CreateAcls` and `DeleteAcls`, answers every call as that cluster does.
- **The comparison with a real cluster is about such a World.**
  The [check that holds the authorizer to Kafka's](../architecture/backends.md#staying-faithful) puts the same bindings into a World and into a real cluster with plain listeners, where every client is `User:ANONYMOUS`.
  It has nothing to compare a principal of a World with, and no incident to send to the real cluster.
  The tests of the authorizer itself hold the principals of a World and the three incidents to this document.

## In front of a real cluster

The Upstream backend rejects the three incidents, as it [rejects every incident](../architecture/backends.md#capabilities).
A real cluster has its own authorizer, and whoever wants a permission to change there changes a binding of that cluster.
It also says itself who its clients are: no proxy gives a client a principal.

A proxy still refuses a call with `TOPIC_AUTHORIZATION_FAILED`, as a [refusal](lies-and-incidents.md#kinds-of-lies) with any error.
That lie is one call wide, and the authorized operations in the answers of the real cluster contradict it.
No lie rewrites them: see the [open question](../open-questions.md#backends).
