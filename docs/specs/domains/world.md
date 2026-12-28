# World

The World is the state of a simulated cluster.
A [broker](../architecture/README.md#instances-and-processes) holds one World and answers calls from it,
and incidents change it.
A proxy in front of a real cluster has no World: the real cluster holds the truth.

## Contents

| Concept | Holds |
|---|---|
| **Cluster** | Cluster ID, controller, the list of broker nodes, configs. |
| **Broker node** | Node ID, endpoint, state: live, unresponsive or down. One node of the simulated cluster. |
| **Topic** | Name, topic ID, partitions, configs. |
| **Partition** | Leader, leader epoch, replicas, in-sync replicas, the log, log start offset, high watermark. |
| **Log** | Record batches with offsets, timestamps, keys, values and headers. Stored, or [virtual](#virtual-records). |
| **Consumer group** | Coordinator, members, assignment, committed offsets. A generation for the classic protocol, group and member epochs for the consumer protocol. |
| **Producer** | Producer ID, epoch and sequence numbers per partition, for idempotent producers. |
| **Transaction** | Transactional ID, coordinator, state, partitions in the transaction. Not in the [first version](../README.md#first-version). |
| **ACL binding** | Resource pattern, principal, host, operation and permission. The [authorizer](acls.md) of the cluster decides from the bindings, when the cluster has one. |
| **Principal mapping** | Which `client.id` makes a client which [principal](acls.md#the-principals-of-a-world). It is GaslightMQ's own, and it stays as the definition wrote it. |

The World is consistent by construction.
Every call sees the same leaders, offsets, group state and permissions.

## Incidents change the World

[Incidents](lies-and-incidents.md#incidents) are the only way the World changes,
apart from the clients' own calls.
A Produce call appends to a log.
A JoinGroup call changes a group.
A `CreateAcls` call adds a binding.
A "leader moves" incident changes a partition's leader.

Clients' own calls follow the Kafka protocol's rules.
Incidents can do things the protocol never would on its own,
which is the point.

The World does not react to an incident by itself.
A broker node that goes down leaves its partitions without a leader,
until a "leader moves" incident gives them one.
The broker adds such [consequences](lies-and-incidents.md#consequences) to the incident.

### What each incident does

| Incident | The World afterwards | Cannot happen when |
|---|---|---|
| Leader moves | The broker that the incident names leads the partition, or, when it names none, the first in-sync replica that is live and does not lead it. The leader epoch is one higher. | The named broker is no live replica of the partition, or no other in-sync replica is live. |
| Broker goes down | The node is down, and its endpoint is closed. It is in sync for no partition. Every partition that it led has no leader, and a leader epoch one higher. Every group that it coordinates has no coordinator while it is down. With `failover: true`, each of those partitions and groups moves instead, as its own incident says. | The node is down already. |
| Broker goes unresponsive | The node takes requests and never answers. It keeps its partitions and its groups. | The node is not live. |
| Broker comes back | The node is live, and in sync for its partitions again. Leaders and coordinators stay where they are, and a partition without a leader stays without one. | The node is live. |
| Rebalance | In the classic protocol, every member is told to join again, and the group gets its next generation once they have. In the consumer protocol, the group epoch is one higher, and every member takes it with its next heartbeat. | The group has no member. |
| Coordinator moves | The broker that the incident names coordinates the group, or, when it names none, the next live node after the coordinator, in the order of the IDs. A member learns it when the old coordinator answers `NOT_COORDINATOR`. | The named broker is not live, or no other node is live. |
| Partition added | The topic has `count` more partitions. Each is empty, with its replicas placed as at the start of a World. | — |
| Topic deleted | The topic is gone, with its logs and with the offsets that groups committed on it. | — |
| Records appended | `count` records are there at once, made up as the topic's arriving [virtual records](#virtual-records) are. | The topic has no template and no schema. |
| Records expired | The log of the partition starts at the offset that the incident names. | The offset lies before the log start, or behind the end. |
| Log truncated | The log of the partition ends at the offset that the incident names, and the leader epoch is one higher. | The offset lies before the log start, or behind the end. |
| Committed offset reset | The group has the offset that the incident names as its committed offset on the partition. | — |
| Producer fenced | Nothing yet: it arrives with [transactions](../README.md#first-version). | Always. |
| ACLs added | The World has every [binding](acls.md#incidents) of the set that the incident holds. | The World has no authorizer, or it has every binding of the set already. |
| ACLs removed | Every binding of the set is gone. | The World has no authorizer, or it has no binding of the set. |
| ACLs replaced | The bindings of the [scope](acls.md#the-scope-of-a-replacement) that the incident names are the bindings of its set, and no other. | The World has no authorizer, or the bindings of the scope are those of the set already. |

An incident also cannot happen when it names something that the World does not have: a broker, a topic, a partition or a group.
A binding is the exception: it names a resource by its name, and [does not need it](acls.md#bindings).
The backend [rejects](../architecture/backends.md#incidents) an incident that cannot happen, and the World stays as it was.

## The World never lies

A broker answers truthfully from its World.
Lies come from the proxy in front of the broker, exactly as they do in front of a real cluster.
A rule can make that proxy refuse a Produce
even though the World would accept it.
A World whose [authorizer](acls.md) refuses the Produce tells no lie: the refusal is its truth.

A broker always stands behind a proxy.
With no rule armed, that proxy passes every call untouched, and the cluster is a truthful fake Kafka.
Incidents still change its World.

## Records

A broker returns records to consumers without anyone producing them first.
A topic in the world definition says where its records come from.

| Source | The topic contains | Stored |
|---|---|---|
| **Virtual, existing** | A number of records that are already there when the World starts. | No |
| **Virtual, arriving** | Records that keep arriving at a rate while the clock runs. | No |
| **A file** | Exactly the records in a file. | In memory |
| **A recording** | The records a [recording](observation.md#recording) captured. | In memory |
| **Produced** | Whatever clients produce. | In memory |

```yaml
topics:
  - name: orders.eu
    partitions: 6
    records:
      template: templates/order.json
      key: "order-{{seq}}"
      existing: 100000000     # already in the topic when the World starts
      arriving: 50/s          # keeps arriving while the clock runs

  - name: payments.settled
    partitions: 3
    records:
      file: data/payments.jsonl
```

`existing` simulates a data set that is already there:
a consumer reads a giant topic that nobody had to fill.
`arriving` simulates live traffic.
A topic can have one of them or both.
Both spread evenly over the topic's partitions.

A topic has one source.
Its `records` name a [data file](#data-files), or a [recording](#seeded-from-a-recording), or they describe [virtual records](#virtual-records), and never two of these.
A topic without `records` starts empty.
Clients produce to every topic, whatever its source.

### Virtual records

The broker makes up a virtual record at the moment a consumer asks for it.

- **A virtual record is a pure function.**
  It follows from the world definition, the partition and the offset, and from nothing else.
  The same definition gives the same record at the same partition and offset,
  in every run and on every machine.
- **Nothing is stored.**
  A topic with a hundred million records takes no memory and no time to start.
- **Every offset works straight away.**
  A consumer can seek to any offset between the log start and the end.
- **The end offset follows from the clock.**
  It starts at the number of existing records and grows at the arriving rate.
  A consumer at the end waits for the next record, as on a real topic.
- **Timestamps follow from offsets.**
  The world definition names a start time.
  Arriving records carry the time at which they arrive.
  Existing records carry earlier times, spaced at the arriving rate,
  or one second apart when the topic has no arriving records.
  A lookup of an offset by timestamp is a calculation.
- **Batches are stable.**
  Virtual records come in batches that start at fixed offsets,
  so two fetches of the same offset return the same batch.

The rest of this section says how.
It is exact, because people keep the data that it gives:
a test asserts on the order at an offset, and a team shares a world file and expects the same orders.
A change of anything here changes that data, so nothing here changes once it has shipped.
The [golden vectors](#golden-vectors) hold an implementation to it.

A topic with virtual records needs a [template](#templates) or a [schema](#schemas), and `existing`, `arriving` or both.

| Key of `records` | Default | Says |
|---|---|---|
| `existing` | `0` | How many records the topic holds when the World starts, over all its partitions. |
| `arriving` | None. | How many records arrive in the topic, over all its partitions, as a count for each second, minute or hour: `50/s`, `90/m`, `1000/h`. |
| `batch` | `100` | How many existing records one batch holds. |
| `linger` | `100ms` | The stretch of time whose arriving records form one batch. |
| `key` | None: the records have no key. | The [template](#templates) of the key, as one string. |

#### Offsets and time

All of it is whole-number arithmetic, so every machine gets the same result.
`P` is the number of partitions that the world definition gives the topic, and `E` is `existing`.
`arriving` is `c` records for each `u` milliseconds: `50/s` is `c = 50` and `u = 1000`.
`start` is the start time of the World in milliseconds since 1970, and `T` is the whole milliseconds that the clock of the World has run.
`a div b` divides and rounds down.

- **Existing records fill the partitions in turn.**
  The record at offset `o` of partition `p` is record `m = o × P + p` of the topic.
  Partition `p` holds `E div P` existing records, and one more when `p < E mod P`.
- **Arriving records take the partitions in turn too.**
  Arriving record `n` of the topic, counted from zero, goes to partition `n mod P`, as arriving record `k = n div P` of that partition.
  It arrives `((n + 1) × u + c − 1) div c` milliseconds after the start.
  After `T` milliseconds, `T × c div u` records have arrived in the topic.
- **An arriving record takes the next offset of its partition.**
  With no record that a client produced, arriving record `k` of partition `p` has the offset `existing(p) + k`.
- **`{{seq}}` is `offset × P + partition`**, for every virtual record.
  No two records of a topic share it.
- **The timestamp of an existing record** is `start − ((E − 1 − m) × u) div c`.
  The last existing record has the start time itself, and each one before it is one arriving interval earlier.
  A topic without `arriving` counts with `c = 1` and `u = 1000`: one second apart.
- **The timestamp of an arriving record** is `start` plus the milliseconds after which it arrives.
- **A world whose first record lies before 1970 does not read.**

Example 11 gives `orders.eu` six partitions, `existing: 100000000` and `arriving: 50/s`.
Partitions 0 to 3 start with 16 666 667 records, and partitions 4 and 5 with 16 666 666.
The first arriving record goes to partition 0, 20 milliseconds after the start, and the seventh goes there too, after 140 milliseconds.
After one second, fifty records have arrived: nine on partitions 0 and 1, and eight on each of the others.

#### Batches

A consumer gets whole batches, as from any broker of Kafka.
A Fetch at an offset inside a batch gets that batch from its first record on.

- **Existing records come in batches of `batch` records.**
  Batch `b` of a partition starts at the offset `b × batch`.
  The last one ends with the existing records of its partition, and may be shorter.
- **Arriving records come in batches of `linger`.**
  The clock of the World ticks every `linger`, counted from the start.
  The records of a partition that arrive after one tick and up to the next form one batch, and that batch is there at the second tick.
  The end of a partition therefore moves at a tick, and a record reaches a consumer at most `linger` after its timestamp.
  A stretch without a record for the partition gives no batch.
- **A batch that is there never changes.**
  Its first offset, its records and their timestamps are fixed from the tick at which it appeared.
- **A batch is written as Kafka writes one.**
  It has the current format of a record batch, no compression, the timestamps of its records as create times,
  no producer and no sequence, and the leader epoch that the partition had at its first offset.
  A virtual record has no headers.

### Templates

A template describes one record.
The broker fills its placeholders for each partition and offset.

```json
{
  "id": "order-{{seq}}",
  "customer": "{{pick customers}}",
  "amount": "{{number 5 500}}",
  "placed_at": "{{timestamp}}"
}
```

| Placeholder | Becomes | Type |
|---|---|---|
| `{{offset}}`, `{{partition}}` | The offset and the partition of the record. | Whole number |
| `{{seq}}` | A number that is unique in the topic: `offset × P + partition`. | Whole number |
| `{{timestamp}}` | The timestamp of the record, in milliseconds since 1970. | Whole number |
| `{{uuid}}` | An identifier derived from the partition and the offset, written as a UUID. | Text |
| `{{pick <list>}}` | One value from a named list in the world definition. | That of the items of the list |
| `{{number <low> <high>}}` | A number from `low` to `high`, both included. | Whole number, or a decimal when a bound has decimals |

Every random-looking value derives from the World's seed, the topic, the partition and the offset.
The World's seed is its own, so changing a scenario's seed does not change the data.

A template is valid JSON.
A value that is only a placeholder takes the placeholder's type:
`"{{number 5 500}}"` becomes a number, not a string.

Templates are files in the workspace's `templates/` directory.
The record key has a template of its own.

A world definition can also hold a template itself, in place of the path of its file:

```yaml
records:
  template:
    id: "order-{{seq}}"
    customer: "{{pick customers}}"
    amount: "{{number 5 500}}"
  existing: 1000
```

- **A string is a path, and a map or a list is the template.**
  The path is relative to the directory of the workspace.
  A template that is a map reads as the JSON object with the same keys in the same order.
  A [test](../architecture/crates.md#what-a-test-says) writes its whole world that way, and names no file.
- **Placeholders stand in the strings of a template, and nowhere else.**
  A string holds text and any number of placeholders.
  The name of an object's key holds none.
- **A placeholder is its name and its arguments, with single spaces between them.**
  Spaces after `{{` and before `}}` do not count.
  A name that the table does not have, a list that the world does not name and a bound that is no number are reading errors.
  Nothing writes a literal `{{` in the first version.
- **A string with more than a placeholder is text.**
  Each placeholder stands in it as text: a whole number in decimal digits, a decimal with its decimals, and text as it is.
- **`{{number}}` counts in the decimals of its bounds.**
  `{{number 5 500}}` is one of the 496 whole numbers from 5 to 500.
  `{{number 5.00 500.00}}` is one of the 49 501 numbers from `5.00` to `500.00` in steps of `0.01`, and it is written with two decimals.
  The bound with the most decimals sets the step.
  A `low` above its `high` is a reading error.
- **A list holds text or numbers, and not both.**
  `lists` of the world definition names each list, and a list has at least one item.
- **The key is one string.**
  `key: "order-{{seq}}"` is a template of that string, and the key of a record is its UTF-8 text.
- **A record without a schema is JSON text.**
  The value of a record is its template with every placeholder filled, written as JSON in UTF-8:
  the keys of every object in the order of the template, no space and no line break outside a string,
  a whole number in decimal digits, a decimal with its decimals, and a string with the escapes that JSON demands and no others.

#### The deriving function

Every value that looks random comes from one function, and the function is fixed.
It works on unsigned 64-bit numbers, and every sum and product wraps around.

```
mix(x):
    z = x + 0x9E3779B97F4A7C15
    z = (z xor (z >> 30)) × 0xBF58476D1CE4E5B9
    z = (z xor (z >> 27)) × 0x94D049BB133111EB
    return z xor (z >> 31)

hash(text):                              # over the bytes of the text in UTF-8
    h = 0xCBF29CE484222325
    for each byte b:  h = (h xor b) × 0x00000100000001B3
    return h

derive(a, b, c, …):
    s = mix(a)
    s = mix(s xor b)
    s = mix(s xor c)
    …
    return s
```

`mix` is one step of the SplitMix64 generator, and `hash` is FNV-1a at 64 bits.

- **A record has one number.**
  `record = derive(seed, hash(topic), partition, offset)`, with the seed of the World and the name of the topic.
- **A placeholder draws from the place where it stands.**
  `draw = derive(record xor hash(path), ordinal)`.
  `path` is the place of the string that holds the placeholder, as a JSON pointer into the template:
  `/customer`, `/items/0/price`, and the empty text for a template that is one string.
  The path of the key is `key`.
  `ordinal` counts the placeholders of that string from zero.
  A field that someone adds to a template therefore changes no other field.
- **`{{pick}}`** is the item at `draw mod` the number of items.
- **`{{number}}`** is `low + draw mod (high − low + 1)`, counted in steps.
- **`{{uuid}}`** is sixteen bytes: `draw` and then `mix(draw)`, each with its highest byte first.
  The upper four bits of the seventh byte become `0100`, and the upper two bits of the ninth byte become `10`.
  It is written in lower-case hexadecimal, as `8-4-4-4-12` digits.
- **A value that a [schema](#made-up-from-a-schema) makes up** draws the same way, with the path of its field and the ordinal zero.

The World derives its own IDs with the same function, so a client that keeps one finds it again in the next run:

| ID | Sixteen bytes from, as for `{{uuid}}` | Written as |
|---|---|---|
| The topic ID | `derive(seed, hash("topic-id"), hash(name), n)`: `n` counts the topics of that name that the World had before this one, and the IDs that it made up for a `CreateTopics` that only checks a topic of that name: Kafka answers such a check with an ID that no topic gets. | A UUID. |
| The cluster ID | `derive(seed, hash("cluster-id"), hash(name))`, with the name of the world, and the empty text for a World without one. | Base64 for URLs, without padding, as Kafka writes it. |

#### Golden vectors

An implementation is right when it gives these values.
The tests of the crate that holds the function hold every one of them.

| Call | Result |
|---|---|
| `mix(0)` | `e220a8397b1dcdaf` |
| `mix(7)` | `63cbe1e459320dd7` |
| `hash("")` | `cbf29ce484222325` |
| `hash("a")` | `af63dc4c8601ec8c` |
| `hash("orders")` | `00125d9250be8b4c` |
| `hash("/customer")` | `69288b5182c7d486` |
| `hash("/amount")` | `50fa843056a7cde2` |
| `hash("key")` | `3dc94a19365b10ec` |

The world of [example 02](../../../examples/02-virtual-records/README.md) has the seed `7`, the start `2026-01-01T00:00:00Z`,
which is `1767225600000`, and the topic `orders` with three partitions and `existing: 100000000`.
Its template is the one above, with the list `customers: [acme, globex, initech]`, and its key is `order-{{seq}}`.
These are records of partition 0:

| Offset | `record` | `draw` of `/customer` | `draw` of `/amount` | Key | Value |
|---|---|---|---|---|---|
| 0 | `008248fe4115e614` | `bea94bba7e30f6d7` | `3c92199018d8b8f8` | `order-0` | `{"id":"order-0","customer":"globex","amount":493,"placed_at":1667225601000}` |
| 30000000 | `1cdcc1de39a6ec24` | `8771afbbaa23a9c1` | `f42e716ff2af81a4` | `order-90000000` | `{"id":"order-90000000","customer":"globex","amount":233,"placed_at":1757225601000}` |
| 30000001 | `7d0f45dbc377af27` | `e8472addc605ba8e` | `7c442c29e2e2b6f7` | `order-90000003` | `{"id":"order-90000003","customer":"initech","amount":204,"placed_at":1757225604000}` |
| 30000002 | `94650f1e6674841c` | `76aa01ecc5a81b58` | `e24e342c6ac31061` | `order-90000006` | `{"id":"order-90000006","customer":"acme","amount":86,"placed_at":1757225607000}` |

The record at offset 41 of partition 2 of that topic has the `record` number `b9cdcf03fe7908fc` and the `{{seq}}` 125.

| In that record | `draw` | Result |
|---|---|---|
| `{{uuid}}` in the string at `/ref` | `134835d8ae1be024`, and `mix` of it is `801315df79dd153b` | `134835d8-ae1b-4024-8013-15df79dd153b` |
| `{{number 5.00 500.00}}` in the string at `/price` | `e66399e7cc428f6e` | `168.17` |
| The first and the second placeholder of the string at `/note` | `0409af6e8b0479dd` and `0f9ba1fbaf10b647` | |

| ID, with the seed `7` | Result |
|---|---|
| The ID of the first topic `orders` | `208470bc-41d6-4a79-8ea1-340327529937` |
| The ID of the cluster of the world `orders-world` | `BdoTmaWXRK-i_lgFwYKMMg` |

The [empty World](#the-empty-world) has the seed `0` and no name, and the ID of its cluster is `vXQGyqEpR0eMWuddtPYgIw`.

The world of [example 06](../../../examples/06-avro-and-schema-registry/README.md) has the same seed and start,
and the topic `orders` with three partitions, `existing: 1000000`, the Avro schema of an order and no template.
The first two records of partition 0, each with its [framing](#framing):

| Offset | Made up | Bytes of the value |
|---|---|---|
| 0 | `id-5694`, `customer-7095`, `732.72`, `1766225601000` | `00000000010e69642d353639341a637573746f6d65722d37303935f6285c8fc2e58640d087ffb3e766` |
| 1 | `id-4673`, `customer-1917`, `192.51`, `1766225604000` | `00000000010e69642d343637331a637573746f6d65722d31393137b81e85eb51106840c0b6ffb3e766` |

### Schemas

A topic can name a record format and a schema.

```yaml
records:
  format: avro
  schema: schemas/order.avsc
  template: templates/order.json
```

| Format | Schema |
|---|---|
| `json` | None, or a JSON Schema file. |
| `avro` | An `.avsc` file. |
| `protobuf` | A `.proto` file and a message name. |

- Schemas are files in the workspace's `schemas/` directory.
- The broker encodes every record with the schema,
  in the framing that schema registry clients expect.
- With a schema, the template is optional.
  Without a template, the broker makes up every field from its type.
  The record is still a pure function of the definition, the partition and the offset.
- The workspace validation checks templates and data files against their schema.

Consumers find the schema in a [schema registry](../architecture/backends.md#schema-registry).

| Key of `records` | Default | Says |
|---|---|---|
| `format` | `json` | How a record is written: `json`, `avro` or `protobuf`. |
| `schema` | None for `json`. | The schema: the path of its file, or the schema itself. `avro` and `protobuf` need one. |
| `message` | The first message of the file. | For `protobuf`: the name of the message that a record is. |
| `subject` | The name of the topic and `-value`. | The subject under which the registry has the schema. |

- **A schema can stand in the world definition itself.**
  A string is the path of a file, relative to the directory of the workspace.
  A map is the schema: an Avro schema or a JSON Schema, which are JSON documents.
  A Protobuf schema is text of its own kind, so it is always a file.
- **A schema is one document.**
  It names no other file and no other subject in the first version.
- **A value that the schema does not allow fails the validation of the world.**
  The types of a template are known without making a record: each placeholder has its type, and the rest is JSON.
  The validation checks that every record of the template fits the schema, and names the field that does not.
  A whole number fits a field that holds decimals.
  `{{offset}}`, `{{seq}}` and `{{timestamp}}` are whole numbers from 0 up to the highest offset, 2⁶³ − 1, so none of them fits a field of 32 bits.
  `{{number}}` is a number from its low bound to its high one, `{{pick}}` is one of the items of its list, and a string with more than a placeholder is text of its form.
- **Only the value has a schema.**
  The key of a record is text.

#### Subjects and IDs

The schemas of a World are its subjects.
Every topic with a schema has one subject, and the registry of the environment serves them.

- **The ID of a schema follows from the world definition.**
  The subjects are taken in the order of their names, byte by byte.
  The schema of the first one gets the ID 1.
  Each next subject whose schema no earlier subject has gets the next number, and one whose schema an earlier subject has shares that ID.
  Two schemas are the same when the [registry](../architecture/backends.md#schema-registry) says so.
- **A subject has one version, 1.**
- **Two topics with one subject have one schema.**
  A world in which they name different schemas does not read.

In example 11, `orders.eu-value` and `orders.us-value` both hold the schema of `schemas/order.avsc`, and both have the ID 1.

#### Framing

A record with a schema starts with the frame that the clients of a schema registry read.

| Format | The value of a record is |
|---|---|
| `json`, no schema | The JSON text. |
| `json`, with a JSON Schema | A zero byte, the ID of the schema as four bytes with the highest first, and the JSON text. |
| `avro` | A zero byte, the ID as four bytes with the highest first, and the record in Avro's binary encoding. |
| `protobuf` | A zero byte, the ID as four bytes with the highest first, the place of the message in its file, and the message in Protobuf's encoding. |

The place of a Protobuf message is the list of its indexes: the index of its outermost message in the file, then of each message inside it.
It is written as the count of the indexes and then each index, as variable-length numbers in zigzag form.
The first message of a file, whose list is `[0]`, is written as the single byte zero.

A Protobuf message has many valid encodings, and the broker writes one:
the fields in the order of their numbers, a field that holds the default of its type left out, and repeated numbers packed.

#### Made up from a schema

A topic with a schema and no template gets every field from its type.
A value draws from the [deriving function](#the-deriving-function) with the path of its field, as a JSON pointer into the record.

| Type | Made up |
|---|---|
| Text | The name of the field, a hyphen, and `draw mod 10000`: `customer-7095`. An item of a list has the name of the list's field. |
| Whole number | `draw mod 1000`. |
| Number with decimals | `draw mod 100000`, divided by a hundred: from `0.00` to `999.99`. |
| Boolean | True when `draw` is odd. |
| Bytes | The eight bytes of `draw`, the highest first. A type of a fixed size takes `draw`, `mix(draw)`, `mix(mix(draw))` and so on, and cuts at its size. |
| One of a set of names | The name at `draw mod` the number of names. |
| A point in time, a date or a time of day | The timestamp of the record, in the unit of the type. |
| A UUID | As `{{uuid}}`. |
| A decimal of a fixed scale | `draw mod 100000` as its digits, at the scale of the type, and fewer digits when the type holds fewer. |
| A list | One item. |
| A map | One entry, under the key `key`, or under zero when its keys are numbers. |
| A record, a message or an object | Every field, each made up from its type. |
| A choice of types, or a field that may be absent | The first type that is not null. The field is there. |

- **Limits of a JSON Schema count where they are simple.**
  A value takes one of its `enum`, or its `const`.
  A number with a `minimum` and a `maximum` is `minimum + draw mod (maximum − minimum + 1)`.
- **A made-up value that does not fit its schema fails the validation of the world.**
  A pattern or a length that the made-up text does not meet is such a case.
  The error names the field, and a template gives that field its value.
- **A type that holds itself is made up once.**
  Where it comes again, the field is null, absent or empty.
  A world whose schema allows none of the three there does not read.
- **A JSON record is written as [a template writes it](#templates)**, with its properties in the order of the schema.

### Data files

A data file holds the records of a topic, one JSON object on each line.

```json
{"key": "pay-1001", "value": {"order": "order-17", "amount": 129.5, "status": "settled"}}
```

| Key of a line | Default | Holds |
|---|---|---|
| `value` | Null: a record without a value. | The value of the record. |
| `key` | Null: a record without a key. | The key, as text. |
| `headers` | None. | A map from the name of a header to its text. |
| `partition` | Picked from the key. | The partition of the record. |
| `timestamp` | Spaced one second apart. | The timestamp of the record, written as the `start` of a world is. |

- **Data files are files in the workspace's `data/` directory**, and a topic names one by its path, relative to the directory of the workspace.
- **The topic contains exactly these records.**
  The records of a partition have the offsets 0, 1, 2 and so on, in the order of their lines.
- **A JSON value keeps its text.**
  In a topic of the format `json`, the value of a record is the text of `value` as the line writes it, byte for byte.
  A topic with a JSON Schema puts its [frame](#framing) in front.
- **Every other format encodes the value.**
  The broker reads `value` as JSON and encodes it with the schema of the topic, as it encodes a record of a template.
  A value that does not fit the schema fails the validation of the world, with the number of its line.
- **A record without a `partition` goes where a producer of Kafka would send it.**
  Kafka's default partitioner hashes the bytes of the key with its `murmur2`, clears the sign bit, and takes the rest after a division by the number of partitions.
  The keys `pay-1001` to `pay-1004` of example 11 go to the partitions 2, 1, 2 and 2 of three.
  The records without a key take the partitions in turn, in the order of their lines, starting at partition 0.
- **A record without a `timestamp` gets one from its line.**
  The last line of the file has the start time of the World, and each line before it is one second earlier.
- **A data file is stored.**
  The broker reads it when its environment starts, and keeps the records in memory, in batches of `batch` records.
  The file does not count for the [`storage`](../architecture/storage.md#environments) of the broker.

### Producing to a topic with virtual records

A client can still produce to such a topic.
The produced record takes the next offset, and the broker stores it.
Virtual records fill every offset that nobody produced to.
The data stays the same at every offset that no client wrote.

- **A produced batch goes to the end of its partition.**
  It takes the offsets after every batch that is there at that moment.
  The arriving records of the next tick take the offsets after it.
- **A virtual record keeps its values from its offset, and its time from its arrival.**
  The placeholders of a record at an offset give the same values, whenever the record arrives there.
  Its timestamp is the time of the arriving record that it is: the arriving record `k` of its partition, however many produced records lie before it.
  `{{timestamp}}` follows the timestamp.
- **The World remembers where the stored batches lie.**
  That is all the state that a topic with virtual records has: the offsets of the produced batches, and the count of arriving records around them.
- **A "records appended" [incident](#incidents-change-the-world) makes the next arriving records arrive at once.**
  They form one batch, with the time of the incident as their timestamp, and the records that arrive afterwards go on from there.
  A topic without a template and without a schema has nothing to make records from, and the incident cannot happen there.
- **A "log truncated" incident moves the end back.**
  The stored records from the new end on are gone.
  Arriving records take the offsets from the new end on: the values at those offsets are the ones that were there, and their timestamps are new.
- **A partition that an incident adds has no virtual records.**
  `P` stays the number of partitions of the world definition, so `{{seq}}` stays unique.

The key of a virtual record does not pick its partition: see the [open question](../open-questions.md#world-data).

## Clock

The World does not own time.
It reads the [engine's clock](../architecture/README.md#clock),
which is virtual on the Simulated backend.
Arriving records, session timeouts and transaction timeouts all use it.
In tests, the clock can run faster than real time, or step on demand,
so a 30-second session timeout does not take 30 seconds.

The clock starts at the `start` of the world definition.
See [the clock of a broker](../architecture/backends.md#simulated).

## Seeding

A world definition describes the starting state.
Its seed and its start time make the [virtual records](#virtual-records) the same in every run.

```yaml
name: orders-world
title: The order cluster, with a hundred million orders
seed: 7
start: 2026-01-01T00:00:00Z
brokers: 3
topics:
  - name: orders.eu
    partitions: 6
    replication: 3
    records:
      template: templates/order.json
      existing: 100000000
      arriving: 50/s
  - name: payments.settled
    partitions: 3
groups:
  - name: analytics-etl
```

The name and the title of a world definition follow the rules for the [name](rules.md#names) and the [title](rules.md#titles) of a rule.
The names of topics and groups are Kafka's, and follow Kafka's rules.

### The keys of a world definition

A world definition is a file in the workspace's `worlds/` directory, and it carries the name of its world.
Its keys come in the order of this table when GaslightMQ [writes one](#saving-a-world).

| Key | Default | Says |
|---|---|---|
| `name` | Required. | The name of the world. |
| `title` | None. | Its title. |
| `seed` | `0` | The seed of everything that the World makes up. |
| `start` | `2026-01-01T00:00:00Z` | The instant at which the clock of the World starts, in UTC. It is a fixed instant, so a world without one is the same in every run too. |
| `brokers` | `1` | The broker nodes: how many, for the IDs 1, 2, 3 and so on, or the list of their IDs, as `[0, 1, 2]`. |
| `configs` | None. | The properties that the brokers set, by their names in Kafka: the [properties of the cluster](../architecture/backends.md#the-configuration-of-a-simulated-cluster), and the properties of a broker that a topic takes a property from, such as `log.retention.ms`. |
| `lists` | None. | The named lists that `{{pick}}` takes from. |
| `topics` | None. | The topics that are there when the World starts. |
| `groups` | None. | The consumer groups that are there when the World starts, each with its `name` and without a member. |
| `principals` | None: every client is `User:ANONYMOUS`. | [Who the clients are](acls.md#the-principals-of-a-world) to the authorizer, by the `client.id` that each sends. |
| `acls` | None. | The [ACL bindings](acls.md#writing-a-binding) that are there when the World starts. |

| Key of a topic | Default | Says |
|---|---|---|
| `name` | Required. | The name of the topic. |
| `partitions` | `num.partitions` of the cluster. | How many partitions it has. |
| `replication` | `default.replication.factor` of the cluster. | How many replicas each partition has. It is at most the number of broker nodes. |
| `configs` | None. | The properties that the topic sets, by their names in Kafka. |
| `records` | None: the topic starts empty. | [Where its records come from](#records). |

A key that the tables do not have is a [reading error](../architecture/storage.md#reading), and so is a property of the cluster that the broker neither acts on nor keeps for its topics.
A topic takes every property of a topic of Kafka, as the broker takes it from a client: it acts on [three](../architecture/backends.md#the-configuration-of-a-simulated-cluster) and keeps the rest, and a name that Kafka does not know or a value that Kafka refuses is a reading error.
So are values that Kafka refuses together, as it does for a new topic: `min.compaction.lag.ms` above `max.compaction.lag.ms`, counted with what the topic takes from the `configs` of the cluster, and `remote.storage.enable`.
So are properties of the brokers that no broker of Kafka [starts with](../architecture/backends.md#the-configuration-of-a-simulated-cluster), such as a `log.roll.ms` of 0, held against each other once all of them are read.
A number with a fraction reads with or without quotes: `min.cleanable.dirty.ratio: 0.5`.
A property that a definition sets is set, also when its value is the default.
Kafka tells such a property from one that nobody set, so the definition keeps it, and GaslightMQ writes it again when it [writes the world](#saving-a-world).
A world reads as the start of a World, or it does not read:
a template that its file does not hold, a list that nobody names and a schema that a template does not fit are errors of the world,
each with the path of its key.
So is a world with `acls` whose cluster names no authorizer: nothing would decide from them, and every client could do what they deny.
A world with `principals` and no authorizer is one too: nothing would ask who a client is.
A binding may name a topic or a group that the definition does not have, and a principal that `principals` gives to no client.

A world whose cluster has an [authorizer](acls.md#the-authorizer) names it in its `configs`, and lists its bindings:

```yaml
name: orders-closed
brokers: 3
configs:
  authorizer.class.name: org.apache.kafka.metadata.authorizer.StandardAuthorizer
topics:
  - name: orders.eu
    partitions: 6
  - name: payments.settled
    partitions: 3
acls:
  - { allow: ALL, resource: topic:* }
  - { allow: ALL, resource: group:* }
  - { allow: ALL, resource: cluster }
  - { deny: WRITE, resource: topic:payments.settled }
```

The first three bindings [open the World](acls.md#an-open-world) to every client, and the last one takes writing to `payments.settled` away from all of them.

A world that tells its clients apart says who they are, and its bindings name them:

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

The client with the `client.id` `orders-producer` writes to the topics of `orders.`, and every client whose `client.id` starts with `analytics-` reads them.
Every other client is `User:ANONYMOUS`, and no binding allows it anything.
A cluster of Kafka has no `principals`: see [what Kafka does not have](acls.md#what-kafka-does-not-have).

### The start of a World

A World starts as its definition says, and the rest follows from it.

- **Every broker node is live.**
  The controller that an answer names is the live node with the lowest ID.
- **The cluster and every topic have an ID that [follows from the seed](#the-deriving-function).**
  A topic that a client creates later gets its ID the same way.
- **Replicas go round the nodes.**
  The nodes stand in the order of their IDs.
  Replica `i` of partition `p` is on the node at the place `(p + i) mod` the number of nodes, counted from zero, for `i` from zero up to the replication of the topic.
  The first replica leads, with the leader epoch 0, and every replica is in sync.
- **The in-sync replicas of a partition are its replicas on nodes that are live.**
  Nothing else falls out of sync in a World.
- **A log starts at offset 0.**
  Its end is the number of its existing records, of the records of its data file, or of the records that its recording holds.
- **A group of the definition is empty**, and has its coordinator.
- **No producer has an ID yet.**
  The first producer that asks gets the ID 0, the next one 1, and each starts at the epoch 0.
- **The cluster has an authorizer when its `configs` name one**, the bindings of `acls` and the principals of `principals`.
  A world without `authorizer.class.name` has none, and every client may do everything.

### The empty World

A broker needs no world definition.
A broker that names none starts from the empty World: the World of a definition in which every key has its default.

| | The empty World |
|---|---|
| Broker nodes | One, with the ID 1. |
| Topics and groups | None. Clients create them: with `CreateTopics`, or with a Metadata request while `auto.create.topics.enable` is on, as on a broker of Kafka. |
| Properties | Those of a cluster of Kafka with its defaults: a new topic has one partition and one replica, and the cluster has [no authorizer](acls.md#the-authorizer). |
| Seed and start | The defaults of a world definition, so two runs are the same. |
| Name | None. The ID of its cluster follows from the seed and the empty text. |

- **It needs no file, and no workspace.**
  An environment says `broker: {}`, as [environments](../architecture/storage.md#environments) says, and nothing else about its cluster.
- **It is a World like every other.**
  Clients produce and consume, incidents change it, its clock runs and steps, and a recording keeps its calls.
- **[*Save world*](#saving-a-world) gives it a name.**
  Someone starts empty, lets an application create its topics, and saves.
  The saved definition has the topics that are there, and the next broker starts from it.
- **It has one node.**
  A cluster of three is a world of two lines: its `name`, and `brokers: 3`.
- **A client that names a topic that is not there creates it**, as against Kafka with its defaults.
  A world definition that sets `auto.create.topics.enable` to `false` is the way to a cluster that refuses.

### Seeded from a recording

A world definition can be **seeded from a recording**.
The recording's index already knows the topics, partition counts, groups and transactional IDs it saw.
Seeding turns that knowledge into a world definition,
optionally with the recorded records as initial log contents.
A [metadata-only](observation.md#recording) recording seeds the structure without the records.

This is the bridge between the two backends:
record real traffic through the proxy,
then run the same clients against a broker and break them deterministically.

A seed writes a world definition under a name that nobody has yet.

| The definition gets | From |
|---|---|
| `start` | The instant at which the recording started. |
| `brokers` | The IDs of the brokers that the answers of the cluster named, as a list. |
| `topics` | Every topic that a call named and the cluster knew, with the partitions and the replication that its answers told. |
| `groups` | Every group that a call named. |
| `records` of a topic | The recording itself, when the seed is asked for records and the recording [holds them](../architecture/storage.md#privacy). |

```yaml
topics:
  - name: orders.eu
    partitions: 6
    replication: 3
    records:
      recording: staging-proxy.2026-11-21T14-02-11.527Z
```

- **A seed reads what the cluster answered.**
  It takes the truth of a call, and never what a lie made of it: a call that a lie ended before it reached the cluster shows nothing.
- **The cluster knew a topic when it answered for it.**
  An answer to Metadata tells the partitions and the replicas of a topic, and the latest answer counts.
  A topic that the cluster only answered a Produce or a Fetch for has as many partitions as the highest that the cluster answered on, and the replication of the cluster's default.
  A topic of the cluster's own, such as `__consumer_offsets`, is left out.
- **The brokers are the ones that an answer to Metadata named**: the nodes of the cluster, and the replicas of its partitions.
  A recording without such an answer gives one broker node, as every world without `brokers` has.
- **Everything else has its default**: the seed, and the properties of the cluster and of each topic.
- **A seeded world has no authorizer, no binding and no principal.**
  A recording shows which calls the cluster refused, and not the bindings that refused them, nor whom the cluster took each client for.
  Whoever wants them writes them into the seeded definition.
- **The records stay in the recording.**
  The topic names the [ID of the recording](../architecture/identity.md#recording-id), and the broker reads its records when the environment starts.
  A seed copies no record and writes no data file.
- **The broker reads the batches that the recording saw.**
  It takes the batches of the Produce calls that the cluster accepted, at the offsets that the cluster gave them,
  and the batches of the Fetch answers, each once.
  It keeps them as they were: their offsets, their timestamps, their keys, their values and their headers.
- **A log has the offsets that the recording saw.**
  It starts at the lowest offset that a batch or an answer of the cluster named for the partition, and ends after the highest.
  Where the recording saw no batch in between, the log has none:
  a Fetch there gets the next batch that is there, as in a topic that Kafka compacted.
- **An environment whose recording is not there does not start.**
  The recordings of a process are in its [storage](../architecture/storage.md#recordings), and the error names the recording that is missing.
  The workspace does not check that name, because it knows no recording.
  A recording that is metadata-only holds no records, so an environment that names one does not start either.
- **A topic has the partitions of its definition.**
  The log of a partition that the definition does not give the topic is left out, and a partition that the recording saw nothing of starts empty.
- **A seeded World makes up its own cluster ID and topic IDs.**
  Transactional IDs are left out, with the [transactions](../README.md#first-version).
- **A recorded record keeps the schema ID that it had.**
  A record that a client wrote with a schema of the real registry carries the ID that the real registry gave.
  The built-in registry does not know that ID, so a consumer of such records reads its schemas from the real registry.
  See the [open question](../open-questions.md#world-data).
- **The records of a recording are stored**, as the records of a [data file](#data-files) are.

### Saving a World

*Save world* writes the World of an environment that runs as a world definition, under a name that nobody has yet.

| Saved | Not saved |
|---|---|
| The seed, the start, the broker nodes and the properties of the cluster. | The clock: a saved world starts at its `start` again. |
| The topics that are there, with the partitions that they have now: the ones that clients created, without the ones that someone deleted. | The records that clients produced. |
| The properties of each topic, and where its records come from. | The state of the nodes, the leaders and their epochs. |
| The groups that are there, by their names. | The members of a group, and its committed offsets. |
| The [ACL bindings](acls.md#bindings) that are there, with the ones that clients and incidents added, and without the ones that they removed. | |
| The [principals](acls.md#the-principals-of-a-world), as the definition wrote them. | |

A saved world is a starting state, as every world definition is.
The records that clients produced have [no home in a workspace yet](../open-questions.md#storage).

- **The topics of the definition that the World started from come first**, in the order of that definition.
  The topics that clients created follow, in the order of their names.
- **Every topic is written with its partitions and its replication**, as they are now, also where they are those of the cluster.
- **A topic keeps where its records come from** while it is the topic of the definition.
  A topic that a client created under the name of one that someone deleted starts empty.
- **The broker nodes, the lists and the principals are those of the definition**, as it wrote them: the nodes of a World never change, the templates of its topics pick from the lists, and nothing changes who a client is.
  The [empty World](#the-empty-world) saves with its one node.
- **The bindings are written in one order**: by the kind of their resource, its name, the pattern type, the principal, the host and the permission.
  Bindings that differ in their operation alone are one entry, with the operations in the order of Kafka's codes for them.
  A World without an authorizer saves no `acls`.
