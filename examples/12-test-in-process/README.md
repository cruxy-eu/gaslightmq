# Test in process

The tests of your own application, with GaslightMQ inside the process of each test.
The application is an orders service, and its tests check how it handles a cluster that refuses an order,
loses the acknowledgement of one, or moves the leader of its partition.
The last test needs no cluster: it starts a fake one, whose broker node it takes down.

Level: medium.

## Files

| File | Holds |
|---|---|
| `src/lib.rs` | The orders service: it writes each order to the topic `orders`, and says what a failed write means. |
| `tests/orders.rs` | Its tests: each starts a cluster and GaslightMQ in front of it, and arms a rule. The last one starts a fake cluster in place of a real one. |
| `Cargo.toml` | The project, which depends on `gaslightmq_test` for its tests alone. |

## Run

The tests start a real Kafka cluster in Docker, so they need Docker.

```sh
cargo test
```

The test of the fake cluster needs none, and runs alone:

```sh
cargo test the_leader_went_down
```

## What happens

- `GaslightMq::proxy_in_front_of(cluster).start()` starts a proxy in front of the cluster, and a control plane in
  front of the proxy, inside the process of the test.
- The test hands the service `gaslight.bootstrap()` instead of the address of the cluster.
  The service knows nothing about GaslightMQ: it speaks Kafka to the proxy as it would to the cluster.
- The test arms a rule written as a rule file writes it, `gaslight.rules().arm(rule! { … })`, places an order, and
  asserts what the service returned and what the cluster holds. A bare word is YAML, and a Rust value stands in
  parentheses: `until: { firings: (TRIES_REFUSED) }`. Nothing needs a name: a rule has the name of what it says.

| Test | The rule | The service |
|---|---|---|
| `an_order_that_the_cluster_does_not_let_the_service_write_is_not_allowed` | Every Produce is refused with `TOPIC_AUTHORIZATION_FAILED`. | Says `NotAllowed`. The cluster holds nothing. |
| `an_order_whose_acknowledgement_got_lost_is_unconfirmed_though_the_cluster_holds_it` | The cluster writes the order, and the service is told `REQUEST_TIMED_OUT`. | Says `Unconfirmed`, and is right to: the cluster holds the order. |
| `an_order_placed_while_the_leader_moves_is_placed_on_its_second_try` | The first Produce alone is refused with `NOT_LEADER_OR_FOLLOWER`. | Places the order. The recording shows the refused try and the one after it. |
| `orders_placed_while_the_leader_churns_are_each_written_once` | A scenario: one Produce passes, the next two are refused with `NOT_LEADER_OR_FOLLOWER`, and the leader stays. | Places all three orders. The recording, which keeps the records too, shows the two refused tries. |
| `two_services_side_by_side_each_meet_the_lies_of_their_own_proxy_alone` | One proxy refuses, the other one lies about nothing. | One service is refused, the other one places its order. |
| `an_order_placed_after_the_leader_went_down_is_written_to_the_broker_that_took_over` | None: an incident takes the leader of the partition down, in a fake cluster. | Places the order with the broker that took over. The World holds both orders. |

The third and the fourth test assert on a recording: the proxy records from the start, the test follows the Produce
calls and waits until the recording holds them, stops the recording, and queries the Produce calls.
Each recorded call says which rule applied to it, so the test sees the retry that the service hid.
The fourth one declares its scenario before the proxy starts, with `.activating(scenario! { … })`: its steps and the
rule of its second step need no names.

## A fake cluster

The last test starts no Kafka. `GaslightMq::broker()` starts a proxy with a broker behind it, in the process of the
test, and one broker simulates every broker node of its world.

- **The world is written in the test**, as the file of a world writes it: `.with_world(world! { brokers: 3, … })`.
  Without one, the broker starts from the empty World, and the service creates its topic as against a real cluster.
- **An incident changes what is true.** `gaslight.world().apply(incident! { incident: broker-goes-down, … })` takes a
  broker node down, which no rule could do in front of a real cluster: there, a rule lies about a cluster that works.
- **The World says what the cluster holds.** `gaslight.world().state()` answers with every topic, the leader of each
  partition and the end of its log, so the test needs no client to check what the service wrote.
- **The clock is the test's.** `gaslight.clock().pause()` and `.step(…)` move it over a timeout without a wait.
- **Every other word is there**: `gaslight.rules().arm(rule! { … })` lies in front of a broker as in front of a cluster.

## Tests side by side

`cargo test` runs the tests of a binary at the same time, and they never meet:

- **Free ports.** Every listener of each proxy, and its control plane, takes a port that the system picks.
  No test names a port, so two tests cannot ask for the same one.
- **A cluster each.** Each test starts its own cluster, real or fake, so its topic `orders` belongs to it alone.
- **A rule is armed on one proxy.** The last test starts two proxies in front of one cluster: the rule that one of them
  holds changes nothing for the clients of the other.

The rules of the tests are written in the tests. To keep them in files instead, hand
`GaslightMqConfiguration::with_workspace` the directory of a workspace, as
[`13-test-with-a-container`](../13-test-with-a-container/README.md) does, and arm a rule of it by its name.

## In your project

This example depends on the crates of this repository by their paths.
Your project names a release of them instead, once one is published:

```toml
[dev-dependencies]
gaslightmq_control_api = "0.1"
gaslightmq_test = "0.1"
```

The service writes with the Kafka client of GaslightMQ, which this repository builds.
Your application keeps its own client: the proxy speaks Kafka to whatever connects to it.
