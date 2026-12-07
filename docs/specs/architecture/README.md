# Target architecture

GaslightMQ is built from two kinds of instances.

- A **proxy** stands in front of a cluster and decides what clients get to see.
  It hosts sessions, evaluates rules, runs scenarios and lies.
- A **broker** is a simulated Kafka cluster.
  It holds a [World](../domains/world.md) and answers calls truthfully from it.
  A broker never lies, and it always stands behind a proxy.

A proxy's backend is a real cluster, or a broker in the same process.
One process hosts any number of proxies, each with its backend,
and a single web UI controls all of them.

These documents call the runtime of one proxy the **engine**.

| Document | What it covers |
|---|---|
| [Request pipeline](request-pipeline.md) | What happens to one call, stage by stage. |
| [Backends](backends.md) | Upstream and Simulated, their capabilities and the overlay. |
| [Storage and configuration](storage.md) | The workspace, environments, secrets, live state and recordings. |
| [Recording storage](recording-storage.md) | The contract that keeps a recording, the layout of segments, index chunks and a manifest behind it, and the place of its bytes. |
| [Identity](identity.md) | Every entity per district, and how GaslightMQ identifies it: names and IDs, with the revision and the run beside them. |
| [Control plane](control-plane.md) | The API the UI and the CLI use. |
| [Crate layout](crates.md) | The crates of the workspace, what each one holds, which ones are sans-IO, and how the async IO edge drives them. |

The [interactive diagram](diagram.html) shows one session, the pipeline stages and every crate with its dependencies.
Open the file in a browser.

## Components

```mermaid
flowchart LR
  client["Kafka client"] -->|TCP| LI

  subgraph engine["Engine"]
    LI["Listeners<br/>one per endpoint"] --> SS["Sessions<br/>one per connection"]
    SS --> PL["Pipeline<br/>decode · match · decide · lie"]
    PL --> BE{{"Backend"}}
    RS["Armed rules<br/>snapshots · counters · budgets"] -->|publishes| SS
    SR["Scenario runner<br/>mode · steps · live set"] -->|arms and fires| RS
    CK["Clock"] --- SR
    PL -->|call events| BUS["Event bus"]
    BUS --> REC["Recorder"]
    BUS --> IDX["Indexer"]
    BUS --> SR
    WS["Workspace<br/>over its stores"] <--> RS
    WS <--> SR
    CP["Control plane<br/>HTTP + WebSocket"] --> RS
    CP --> SR
    BUS --> CP
  end

  BE -->|Upstream| kafka["Real cluster"]
  BE -->|Simulated| world["Broker<br/>World"]
  CP <--> ui["Web UI"]
  WS <--> stores[("Stores<br/>workspace files, or memory")]
  REC --> recs[("Recordings")]
```

| Component | Responsibility |
|---|---|
| **Host** | Start and stop environments in one process. Share the workspace and the control plane between them. |
| **Listeners** | Accept connections on the bootstrap endpoint and one endpoint per broker. Refuse connections when a broker is down. |
| **Sessions** | Run one connection each. A session is a transport and a pipeline: the transport reads and writes the client's bytes, and the pipeline decides. Share a client context with the other connections of the same client. |
| **Pipeline** | Hold the state of one session: identity, the rule snapshot, per-session counters and in-flight calls. Take each call through the stages in [request pipeline](request-pipeline.md). |
| **Backend** | Answer a call with the truth, from a real cluster or from the World. Expand incidents into their consequences, and apply them: a broker does, and a real cluster takes none. |
| **Armed rules** | Hold the rules that are armed, workspace rules and live rules alike. Publish an immutable snapshot of them in priority order on every change. Hold each armed rule's shared counter and budget as atomics. |
| **Scenario runner** | Run the active scenario and the live set: turn the mode into a priority order, advance steps, and hand incidents to the backend. |
| **Clock** | Tell the time for triggers, lifetimes, steps, arriving records and timeouts. |
| **Event bus** | Carry call events, rule changes and world changes to everyone who listens. Keep every event for the recorder, as far as its queue reaches, and the newest ones for a listener that only watches. |
| **Recorder** | Write call events and journal entries to a recording while recording is on, on a thread of its own. It misses no event while it records, and it stops the recording when it cannot keep up. |
| **Journal** | Keep what changed and who changed it: arms, disarms, parameter changes, steps and incidents. |
| **Indexer** | Maintain the facets of the current recording. |
| **Workspace** | Hold the definitions as one model, over a store for each kind, and check that they fit each other before a store takes a change. A store is the files of a workspace, or memory, and the workspace reaches its stores through one context. The stores of files load definitions, read them again on a reload and write edits back, and keep live rules in the scratch file. |
| **Control plane** | Expose the engine to the UI, the CLI and tests. |

## Principles

- **The data plane never waits for the control plane.**
  Sessions read an immutable snapshot of armed rules.
  A rule change publishes a new snapshot,
  and sessions pick it up at the next call.
  The snapshot carries the priority order, so a session resolves conflicts on its own.
  A session does not wait for whoever listens on the event bus either.
  It hands an event over and goes on, so a slow listener never changes when a client gets its answer.
  What the bus does for a listener that falls behind depends on what the listener is for:

  | The listener | When it falls behind | The price |
  |---|---|---|
  | Shows what happens now: the traffic view, the UI. | It misses the oldest events, and learns how many. | Events. The bus keeps a number of them that the configuration sets, and no more memory than that. |
  | Keeps what happened: the recorder. | It misses nothing up to the size of its queue, which the configuration sets. The bus keeps every event until the recorder took it. When the queue is full, the recording stops and says so. | The recording. What the file holds up to there is complete, and the process keeps its memory. |

  The recorder pays with its recording and never in time, because time is what a lie is made of:
  a session that waited for a slow disk would delay answers that no rule delays.
  See [recordings](storage.md#recordings).
- **Budgets are exact.**
  Shared counters and budgets are atomics next to the snapshot.
  A session takes from a budget at the moment a rule fires.
  A lifetime of three firings or a step that ends after three firings never yields a fourth,
  although the new snapshot reaches other sessions a moment later.
- **One snapshot per call.**
  A call is evaluated against one snapshot from start to finish,
  even if rules change while it is in flight.
- **Determinism is designed in, and its limits are stated.**
  Dice derive from the seed, the rule and the match number.
  See [dice](../domains/rules.md#dice).
  With the same seed, the same match numbers fire in every run.
  Per-session counters make each connection reproducible on its own.
  A shared counter hands out match numbers in arrival order,
  so across connections, which call gets the 3rd match depends on timing.
  The explanation records the match number of every call.
  On the Simulated backend, the virtual clock removes timing as a source of difference.
- **A restart is a clean slate.**
  The engine keeps its live state in memory and has no database.
  After a restart, nothing is armed.
  See [live state](storage.md#live-state).
- **Logic decides, and the edge waits.**
  The pipeline, the broker and the logic of the scenario runner are state machines.
  They do no IO, and they never wait.
  The engine is async: it owns the sockets, the timers and the tasks,
  and it calls the state machines with what happened.
  See [the IO edge is async](crates.md#the-io-edge-is-async).
- **The engine is headless.**
  The UI is one client of the control plane.
  The CLI and test libraries are others.

## Clock

The engine has one clock.
Time triggers, duration lifetimes, step endings, arriving records and the World's timeouts all read it.

| Backend | Clock |
|---|---|
| Simulated | Virtual. It is the broker's clock, and the proxy in front of the broker reads it. It can run faster than real time, or step on demand. |
| Upstream | The wall clock. |

## Instances and processes

A proxy stands in front of one of two things, so an environment has one of two shapes.

| Shape | Instances | Use |
|---|---|---|
| A proxy in front of a real cluster | One proxy | Lie about real traffic. |
| A proxy in front of a broker | One proxy, one broker | A fake cluster, fully reproducible. It answers truthfully until someone arms a rule. |

```mermaid
flowchart LR
  c1["Kafka clients"] --> p1
  c2["Kafka clients"] --> p2

  subgraph process["One process"]
    subgraph e1["Environment: staging-proxy"]
      p1["Proxy"]
    end
    subgraph e2["Environment: orders-sim"]
      p2["Proxy"] -->|in memory| b1["Broker"]
    end
    cp["Control plane"] --- e1
    cp --- e2
    ws["Workspace"] --- cp
  end

  p1 -->|TCP| kafka["Real cluster"]
  cp <--> ui["Web UI"]
```

- **No broker runs alone.**
  Clients reach a broker through its proxy, and through nothing else.
  A fake cluster that nobody lies about is a proxy with no rule armed, in front of a broker:
  every call passes untouched, and the rules are there for whoever wants one.
- **A proxy reaches its broker without a socket.**
  The pipeline and the broker are both sans-IO state machines.
  The engine hands the request that the pipeline forwards to the broker in memory,
  and hands the broker's answer back to the pipeline.
  Both read the same virtual clock.
- **An [environment](storage.md#environments) names one shape.**
  A process starts one environment or several.
  Each environment has its own listeners and its own live state.
  Environments share the workspace and the control plane.
- **Lies happen in one place.**
  A proxy lies, and a broker does not.
  A fake cluster that lies is a proxy in front of a broker, with a rule armed.
- **A process can run without a control plane.**
  Its environments are then set up by flags and files alone.

A library user starts a proxy in front of a real cluster, or a proxy in front of a broker, in a program of their own, with the [facade](crates.md#the-facade):

```rust
let staging = gaslightmq::Proxy::in_front_of(cluster).start().await?;
let fake = gaslightmq::Broker::of(world).start().await?;
```

A `Proxy` of the facade is a proxy in front of a real cluster, as `gmq start --upstream` starts one.
A `Broker` of the facade is a proxy with a broker behind it, as `gmq start --simulated` starts one.
Each is one environment in a process of its own, and each hands out its host, through which the program arms rules, runs scenarios and reads the World.
A program that runs several environments of a workspace starts them with `gaslightmq::Host::in_workspace`.

## Deployment shapes

| Command | Starts | Use |
|---|---|---|
| `gmq start --upstream kafka:9092` | A proxy in front of a real cluster | Explore with the UI. Needs no workspace. |
| `gmq start --simulated` | A proxy in front of a broker that starts empty | A fake cluster: a truthful fake Kafka until someone arms a rule. Needs no workspace. |
| `gmq start --simulated --world orders-world` | A proxy in front of a broker that starts from a world | A fake cluster with its topics and its records. Explore with the UI. |
| `gmq start <environment> …` | One or more saved [environments](storage.md#environments) of the workspace | Several proxies in one process, each in front of its cluster or its broker, with one UI. |
| `gmq run <environment> --scenario <scenario>` | One environment | Run a scenario without the UI, for example in CI. Exit when the last step ends, or when stopped. |
| `gmq health` | Nothing | Ask a process that runs whether every environment it was started with runs. The health check of a container. |
| `gmq reload` | Nothing | Ask a process that runs to [read the files of its workspace again](storage.md#reloading), after someone edited them. |
| Library and testcontainers | Instances in a test | Create a proxy in front of a real cluster or of a broker from a test, drive it through the control plane, assert on explanations. |

One command starts environments: `gmq start`.
It has two forms, and they do not mix.

- **A name is a saved environment.**
  `gmq start checkout-test` starts the environment that the file of `checkout-test` describes.
- **Without a name, one flag says what stands behind the proxy.**
  `--upstream <cluster>` is a real cluster, and `--simulated` is a broker.
  `--world` belongs to `--simulated`: it names the world that the broker starts from, and without it the broker starts [empty](../domains/world.md).
  Such an environment has no file, and it is called `proxy` or `broker`.

A saved environment says what stands behind its proxy in its file, so no flag says it again:
`gmq start checkout-test --upstream …` is refused.
`gmq run` has the two forms of `gmq start`, for one environment, and needs `--scenario`.
See [the flags of gmq](storage.md#the-flags-of-gmq).

Every command that starts an instance takes `--no-control` to run without a control plane.
It takes its [workspace](storage.md#workspace) from `--workspace`, and from the directory it runs in when the flag is not there.

`gmq init` creates a new workspace.

`gmq health` asks the [control plane](control-plane.md#resources) of the process, and exits with a failure when an environment does not run or nothing answers.
`gmq reload` asks it too, and exits with a failure and every error when the files do not fit.

`gmq run` reports whether the scenario loaded and ran to its end.
It does not judge the client under test.
A scenario has no expectations yet,
so tests decide pass or fail by [asserting on the recording](control-plane.md#tests).
