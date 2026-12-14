# Storage and configuration

GaslightMQ has no database.
Definitions are files, configuration is flags and files,
and everything that changes while the engine runs stays in memory.

```mermaid
flowchart TB
  subgraph you["You edit, in git"]
    WS["Workspace<br/>settings · environments<br/>selectors · presets · rules<br/>scenarios · layouts · worlds"]
  end
  subgraph run["You run"]
    PC["Process configuration<br/>flags · environment variables"]
    SE["Secrets<br/>files outside git"]
  end

  EN["Engine, memory only<br/>loaded definitions · revisions · run ID · armed state · live set<br/>counters · budgets · sessions · client context<br/>overlay or World · journal"]

  REC[("Recordings<br/>files, not in git<br/>calls and journal")]
  SCR[("Scratch<br/>file, not in git<br/>live rules")]
  BR["Browser<br/>view preferences · undo history"]

  WS -->|load and reload| EN
  EN -->|write back| WS
  PC -->|picks workspace and environment| EN
  SE -->|read on connect| EN
  EN -->|while recording| REC
  EN -->|on every change| SCR
  EN <-->|control plane| BR
```

## What lives where

| Thing | Lives in | In git | Written by |
|---|---|---|---|
| Selectors, presets, rules, scenarios, layouts, worlds | Workspace files | Yes | A person, or the UI |
| Record templates, schemas and data files for a World | Workspace files | Yes | A person |
| Virtual records | Nowhere. The broker computes them. | No | Nobody |
| Environments: which proxies and brokers, which ports | Workspace files | Yes | A person |
| Workspace settings: default environment, default seed | `gaslight.yaml` | Yes | A person |
| Secrets: passwords, keys, tokens | Files outside git, referenced by path | No | A person or the platform |
| The [revision](identity.md#revision) of a definition, and the [run ID](identity.md#run) | Memory | No | The engine |
| Armed state, counters, budgets, sessions, client context | Memory, per environment | No | The proxy |
| World state, or the Upstream overlay | Memory, per environment | No | The broker, or the proxy |
| Live rules from pads and ⌘K | Memory and a scratch file, per environment | No | The proxy |
| Edits of the UI that wait for a [save](#saving) | Memory | No | The engine |
| Journal: who armed what, and when | Memory and recordings, per environment | No | The proxy |
| Recordings | Append-only segments, in a directory for each recording | No | The engine |
| View preferences, and the [undo history](../domains/control-surfaces.md#undo-and-redo) of a tab | The browser | No | The UI |

## Process configuration

Process configuration says how one process runs:
which workspace it loads, which environments it starts and where the control plane listens.

A setting can come from several places.
The first one that sets it wins:

1. A command-line flag.
2. An environment variable.
3. The [environment](#environments) the setting belongs to.
4. The workspace's `gaslight.yaml`.
5. The built-in default.

A flag overrides a file.
`gmq start checkout-test --advertise localhost` starts the environment
with another advertised host than its file names.
A flag or a variable that sets something of an environment, such as `--advertise`, belongs to one environment,
so `gmq` refuses it on a command that starts several.

`gmq` reads the flags, the variables and the files once, when it starts.
It hands the host and the control plane their configuration as one value each, and neither reads a flag, a variable or a file of its own.

A command takes its workspace from `--workspace`, and from the directory it runs in when the flag is not there.
A start that names nothing of a workspace is the exception: `gmq start --upstream kafka:9092`, or `gmq start --simulated`, holds the files of a workspace only when `--workspace` names one,
so a proxy that someone starts in any directory writes nothing there. See [without a workspace](#without-a-workspace).

```yaml
# gaslight.yaml
environments: [staging-proxy, orders-sim]   # the environments to start by default
seed: 1337                      # the seed when no scenario is active
write_back: each-change         # or on-save: an edit of the UI waits in memory until someone saves
control:
  listen: 127.0.0.1:7092
  token: { file: secrets/control-token }
  ping_interval: 15s            # how often the server asks a client of the live stream whether it is there
  presence_grace: 10s           # how long a presence stays once its live stream ended
world:
  preview_records: 100          # the records that one preview of a partition holds at most
traffic:
  client_topics: 100            # the topics that the Clients view keeps for each client, the last ones it named
recordings:
  directory: recordings
  queue_entries: 10000          # the entries that may wait for the recorder
  queue_size: 256MiB            # the bytes of the frames that may wait with them
  commit_interval: 1s           # how long an entry waits at most before it is in the recording for good
  commit_size: 16MiB            # the entries and frames that wait for a commit at most, before it comes early
  compression: zstd             # the codec of a new recording: zstd, or none
  compression_level: 3          # how hard the codec works, in the levels of the codec
  block_size: 4MiB              # the entries and frames of one block, before they are compressed: what a reader holds at a time
  span_size: 64MiB              # the entries and frames of the blocks that one summary covers, before they are compressed
  segment_size: 1GiB            # the size at which a data segment is sealed, as it is stored
  index_size: 256MiB            # the size at which an index chunk is full
  summary_values: 256           # the values of one field that a summary lists
  reader_memory: 16MiB          # the unpacked blocks that one reader holds at most, with what it read ahead
  all_readers_memory: 256MiB    # the unpacked blocks that all readers of the process hold together at most
  open_recordings: 4            # the recordings that stay open for their readers, each with its manifest and its index
  query_calls: 100              # the calls that one answer to a query holds at most; the count covers the whole recording
```

A process reads the `gaslight.yaml` of its workspace once, when it starts.
Every key is optional: a workspace without the file, or a file that names nothing, leaves every setting to a flag, a variable, an environment or the default.
A key that the file does not know does not read, and the process does not start.
`control.token` does not read until what it configures is there, and the error says that the key is not read yet.

### The flags of gmq

Every flag has an environment variable, which counts when the flag is not there.
A flag that names an address, a size or a wait has a default, and `gmq <command> --help` names it.

Every command takes `--log` or `GMQ_LOG`: how much of what GaslightMQ logs reaches the standard error,
from `off` through `error`, `warn`, `info` and `debug` to `trace`. It is `warn` until someone names another level.
The standard output holds what the command did, one thing per line, and no log line.

`gmq start --upstream` describes [an environment without a file](#environments): a proxy in front of a real cluster.

One command starts environments: `gmq start`.
`gmq run` starts one with a scenario, `gmq init` creates a workspace, and `gmq reload` and `gmq health` ask a process that runs.

`gmq start` has two forms, and they do not mix.

```
gmq start [<environment>…]                    saved environments
gmq start --upstream <cluster>                no saved environment: in front of a real cluster
gmq start --simulated [--world <world>]       no saved environment: in front of a broker
```

| Argument or flag | Variable | Default | Says |
|---|---|---|---|
| `<environment>…` | `GMQ_ENV`, with commas between the names. | `environments` of `gaslight.yaml`. | The saved [environments](#environments) of the workspace to start, by their names. |
| `--upstream` | `GMQ_UPSTREAM` | None. | No saved environment: a proxy in front of a real cluster, whose bootstrap server this is: `kafka-1.staging:9092`. |
| `--simulated` | `GMQ_SIMULATED` | Off. | No saved environment: a proxy in front of a broker. |
| `--world` | `GMQ_WORLD` | None: the [empty World](../domains/world.md). | With `--simulated`: the name of the [world](../domains/world.md#seeding) of the workspace that the broker starts from. |

- **A name is a saved environment, and nothing else is a name.**
  `gmq start checkout-test` starts the environment that the file of `checkout-test` describes.
  A name that no environment of the workspace has is an error, also when a world has it.
- **Without a name, one flag says what stands behind the proxy.**
  `--upstream <cluster>` or `--simulated`, and exactly one of them, because a proxy stands in front of one thing.
  Every property that no flag sets is its default.
  Such an environment is no definition of the workspace, and no file holds it.
  It is called `proxy` in front of a real cluster and `broker` in front of a broker, until `--name` says otherwise, and it never takes the name of its world.
  The workspace holds no environment of its name, or the command does not start.
- **`--world` belongs to `--simulated`.**
  It says which world the broker starts from, and without it the broker starts empty.
  `--world` without `--simulated` is refused, and the error says what to add.
  So are `--schema-registry-listen` and `--storage`, which describe a broker too.
  Next to `--upstream`, each of the three is refused as a flag that does not go with it: a real cluster has no world, no built-in registry and no storage of ours.
- **The forms do not mix.**
  A saved environment says what stands behind its proxy in its file.
  `--upstream`, `--simulated` and `--world` next to a name are refused: `gmq start checkout-test --upstream …` starts nothing.
  `checkout-test` on a screen is therefore always what its file says.
- **A flag may say where a saved environment is reached, and never what it is.**
  `--advertise` and `--advertised-listeners` win over the file of one environment, in the [order](#process-configuration) in which every setting is read.
  The flags that describe an environment without a file are refused next to a name: `--name`, `--listen`, `--brokers`, `--schema-registry-listen` and `--storage`.
- **A flag of one environment needs one environment.**
  `gmq start` refuses `--advertise`, `--advertised-listeners`, `--clock`, `--scenario` and `--record` when it starts several.
- **`--clock` belongs to a broker, saved or not.**
  It says how an environment runs, and not what it is, so it goes with `--simulated` and with the name of a saved environment that has a broker.
  Next to `--upstream`, and for a saved environment in front of a real cluster, it is refused: nobody sets the clock of a real cluster.
- **A start with no environment to start is an error.**
  It names the two forms, and the setting that could have said one.
- **A start is all or nothing.**
  When one environment does not start, the command stops the ones that did, says why, and exits with a failure.

The properties of one environment.
The default is what an environment without a file gets.

| Flag | Variable | Default | Sets |
|---|---|---|---|
| `--name` | `GMQ_NAME` | `proxy` in front of a real cluster, and `broker` in front of a broker. | The name of an environment without a file, which the control plane and the UI know it by. |
| `--listen` | `GMQ_LISTEN` | `0.0.0.0:9092` | The bootstrap listener, where clients connect first. |
| `--brokers` | `GMQ_BROKERS` | `0.0.0.0:19092-19191` | The listeners of the [brokers](#brokers): a range of ports; port 0, `127.0.0.1:0`, for a free port for each broker; or a pin for every broker, `1=0.0.0.0:19092,2=0.0.0.0:19093`. |
| `--advertise` | `GMQ_ADVERTISE` | `localhost` | The host that clients see in Metadata. |
| `--advertised-listeners` | `GMQ_ADVERTISED_LISTENERS` | None. | Kafka's `advertised.listeners`: the address that clients see in Metadata for a broker whose listener they reach through another port, by the port it listens on, `19092=localhost:55002,19093=localhost:55003`. A broker whose port it does not name is seen under `--advertise` and the port of its listener. `-` reads them from the first line of the standard input, and the command waits for that line before it starts: a container learns where its ports are published only once it runs. |
| `--schema-registry-listen` | `GMQ_SCHEMA_REGISTRY_LISTEN` | None: no registry. | Where the [built-in schema registry](backends.md#schema-registry) listens: `0.0.0.0:8081`. With `--simulated`. |
| `--storage` | `GMQ_STORAGE` | None: no bound. | The bytes of produced records that the World keeps at most: `broker.storage` of an environment. With `--simulated`. |
| `--clock` | `GMQ_CLOCK` | `1` | The speed of the clock of the broker at the start, in times real time. `0` starts it paused. For an environment with a broker. |
| `--scenario` | `GMQ_SCENARIO` | None: nothing is armed. | The scenario to [activate](#a-restart-is-a-clean-slate) once the environment runs. |
| `--record` | `GMQ_RECORD` | Off. | A recording starts with the environment. |

The properties of the process.

| Flag | Variable | Default | Sets |
|---|---|---|---|
| `--workspace` | `GMQ_WORKSPACE` | The directory that the command runs in. | The directory of the [workspace](#workspace). |
| `--read-only` | `GMQ_READ_ONLY` | Off. | The workspace is [read-only](#read-only-workspaces). It needs `--workspace`. |
| `--write-back` | `GMQ_WRITE_BACK` | `each-change` | When an edit of the UI reaches the files: `each-change` or `on-save`, as [writing back](#writing-back) says. `write_back` of `gaslight.yaml`. It needs `--workspace`, and a read-only workspace takes none. |
| `--control-listen` | `GMQ_CONTROL_LISTEN` | `127.0.0.1:7092` | Where the control plane and the UI listen: `control.listen` of `gaslight.yaml`. |
| `--no-control` | `GMQ_NO_CONTROL` | Off. | The process runs without a control plane, and without the UI. |

- **A start that names nothing of a workspace needs none.**
  `gmq start --upstream kafka-1.staging:9092` and `gmq start --simulated`, with no `--world` and no `--scenario`, have the files of a workspace only when `--workspace` names one, and memory otherwise.
  Every other start names a definition, and reads it from `--workspace`, or from the directory that the command runs in.
- **A broker starts with no rule armed**, and answers truthfully until someone arms one.

`gmq run` is `gmq start` for one environment that needs `--scenario`, and it ends with the scenario.
It has the two forms of `gmq start`: `gmq run checkout-test --scenario flaky-orders`, or `gmq run --simulated --scenario flaky-orders`.
Without a name and without a flag for what stands behind the proxy, its environment is the one environment of `gaslight.yaml`.

- **It prints each step as it starts**, after the lines of a start.
- **It ends with the scenario.**
  A Sequence whose last step ended ends the command, with success: the process stops its environment and exits.
  A scenario of another mode has no end, and runs until someone stops the process.
- **It fails when the scenario does not run.**
  A scenario that the workspace does not have, or whose incidents the backend of the environment does not support, starts nothing.
  The command names the reason and exits with a failure.
- **It does not judge the client.** See [deployments](README.md#deployments).

`gmq init [directory]` creates the [layout of a workspace](#workspace) in a directory, the one that the command runs in when it names none:
`gaslight.yaml`, the directories of the definitions, and a `.gitignore` for the three ignored directories.
It refuses a directory that holds a `gaslight.yaml` already, and it writes no definition.

With a workspace, the recordings are files below `recordings.directory` of its `gaslight.yaml`, `recordings` until it names another;
without one, they live in memory.
No flag sets a property `recordings.*`: `gaslight.yaml` does, or the default holds.

`gmq start` prints a line for each thing once it runs: its run, its workspace and where its recordings are, each environment with what stands behind its proxy,
each endpoint that accepts connections with its address, the built-in schema registry with its address, the scenario and the recording that it started, and where the control plane listens.
`ready` comes last, so a script or a test waits for it.

```
run 4be0643f1d98573b97cdca98a65347dd
workspace gaslight, each change written back
recordings in gaslight/recordings
environment "orders-sim" in front of a broker of the world "orders-world"
bootstrap on 0.0.0.0:29092
broker 1 on 0.0.0.0:29093
schema registry on http://0.0.0.0:8081
control plane and UI on http://127.0.0.1:7092
ready: Ctrl-C stops it
```

An environment in front of a real cluster names its bootstrap server there, `in front of kafka-1.staging:9092`,
and one whose broker names no world stands `in front of a broker of the empty World`.
An environment with a broker has an endpoint for each node of its World.
`SIGINT` and `SIGTERM` stop the control plane and then the environments.

Today the binary starts saved environments, in front of a real cluster or of a broker, and one without a file with `--upstream` or with `--simulated`,
runs one with a scenario, creates a workspace with `gmq init`, and has `gmq reload` and `gmq health`.
`--storage` comes with `broker.storage` of an environment, which no broker bounds yet.

`gmq reload` and `gmq health` ask a process that runs, with `--control` or `GMQ_CONTROL`: the URL of its control
plane, `http://127.0.0.1:7092` by default. Neither takes `--workspace`.
The URL is `http` or `https`. For an `https` address, `--control-ca` or `GMQ_CONTROL_CA` names a file of certificate authorities
that the command trusts in place of those of its machine: see [the address of a control plane](control-plane.md#the-address-of-a-control-plane).

- `gmq reload` prints each definition that the reload changed, and the revision of the reload.
  With `--discard-unsaved` or `GMQ_DISCARD_UNSAVED`, it lets go of the edits that wait for a [save](#saving).
- `gmq health` prints each environment that the process was started with, and whether it runs.
  It exits with a failure when one does not, or nothing answers: see [health](control-plane.md#health).

A workspace whose files do not read starts nothing.
`gmq` names every file that does not read, one per line, with the path of the key that failed, and exits with a failure.

## Workspace

A workspace is a directory of plain-text files.
The files are the source of truth.
The engine loads them once, when it starts, and works on the copy in its memory from there.
It writes edits from the UI back to them, and reads them again when someone asks for a [reload](#reloading).
It does not watch them.

```
gaslight/
├── gaslight.yaml            # workspace settings
├── environments/
│   ├── staging-proxy.yaml
│   └── orders-sim.yaml
├── selectors.yaml           # every selector, by name
├── presets.yaml             # every preset, by name
├── rules/
│   └── background-noise.yaml
├── scenarios/
│   ├── leader-election.yaml
│   └── producer-recovers-from-leader-churn.yaml
├── layouts/
│   └── order-desk.yaml
├── worlds/
│   └── orders-world.yaml
├── schemas/                 # record schemas: Avro, Protobuf, JSON Schema
│   └── order.avsc
├── templates/               # how the broker fills a record
│   └── order.json
├── data/                    # fixed record sets for a World
│   └── payments.jsonl
├── secrets/                 # gitignored
├── recordings/              # gitignored, one directory for each recording
│   └── orders-sim.2026-11-21T14-02-11.527Z/
└── .gaslight/               # gitignored
    └── scratch/
        └── orders-sim.yaml
```

`gmq init` creates this layout with a `.gitignore` for the three ignored directories.

`selectors.yaml` and `presets.yaml` hold a list each, and so does every file in `rules/`.
A file in `environments/`, `scenarios/`, `layouts/` or `worlds/` holds one definition.
The templates, the schemas and the data files are files of their own, which the worlds name by their paths below the directory of the workspace.
A directory holds the files in it that end in `.yaml` and whose name does not start with a `.`, and no file below them.
A file or a directory that is not there holds nothing, so an empty directory is an empty workspace.

The workspace works in git.
Teams review scenarios in pull requests,
and CI runs them with `gmq run`.

### Stores

The engine reaches definitions through a store, and each kind of definition has a store of its own.
The files of a workspace are one store of the definitions.
Memory is another: the engine keeps its definitions there [without a workspace](#without-a-workspace), and so do tests.
Every store keeps the same contract, so nothing else can tell which one it works with.
A store also says who uses a selector or a preset, and the engine asks that before a delete.
[Names](#names) and [validation](#validation) are the same for every store.
The layout above and [reading](#reading) are about files alone.
See [the store seam](crates.md#the-store-seam).

### Reading

When the engine cannot read a file, the error names the path of the key that failed:

```
trigger.every: a count is at least one
```

The path comes from the reader.
The message after it comes from the type of the value, which knows nothing about files.
The error names the file before the path, and a definition in a list starts its path with its place there:

```
rules/orders.yaml: [2].trigger.every: a count is at least one
```

The engine reads every definition of every file before it says what failed, so one start names every error.
A name that two definitions of a kind have is an error of the second one.

The files are YAML 1.2: `true` and `false` are the only booleans, so a selector named `on` keeps its name.

A key that a definition does not have is a reading error too.
A definition holds [what a person writes](identity.md#what-a-definition-holds), so no key holds something that GaslightMQ keeps: `revision` and `armed` are such keys.

### Names

- Every definition has a name, unique within its kind.
  A rule and a step may leave it out, and have the [name that identity gives them](identity.md#name).
  A selector and a rule can share a name, because every reference says which kind it means.
- A name is a slug, and it is the identity of its definition.
  See [names](../domains/rules.md#names).
- Definitions reference each other by name, and by nothing else.
- A file that holds one definition carries the name of that definition: `scenarios/leader-election.yaml`.
  The name inside the file is authoritative.
- A definition can have a `title`, which is free text.
  See [titles](../domains/rules.md#titles).
- A file holds what someone defined, and nothing that GaslightMQ keeps.
  The [revision](identity.md#revision) of a definition is live state: it sits beside the definition, in memory.
  See [what a definition holds](identity.md#what-a-definition-holds).
- Nothing renames a definition, so no change rewrites references.
  A definition under another name is a new definition.
  A reference to a name that no definition has is an error, as on every [validation](#validation).

### What files do not hold

A rule file defines a rule.
It does not say whether the rule is armed.
Workspace rules load disarmed, and a scenario, a step or a person arms them.

No file holds a secret.
See [secrets](#secrets).

### Validation

The engine validates the whole workspace when it loads it, when it [reloads](#reloading) it, and before every change:

- every reference resolves: the selector and the preset of a rule, the rules of a scenario and of its steps,
  the selectors and presets of the rules a scenario owns, the selector of a step that ends on calls,
  the rows and columns of a pad layout, and the world that the broker of an environment names,
- every world reads as the start of a World: the templates, the schemas and the data files that it names are there,
  and they fit each other, as [schemas](../domains/world.md#schemas) says;
  the engine reads the files of a world for that when it loads, when it reloads, and when someone changes that world,
- no two rules share a name, whether the workspace or a scenario holds them,
- every selector uses known fields,
- every secret is a reference, not a value.

The workspace does not ask whether a backend supports the incidents of a scenario.
A workspace serves every environment, and each has a backend of its own.
The backend of an environment checks that when someone [activates the scenario](../domains/scenarios.md#portability) there.

The engine only ever holds a valid workspace.

- **A process does not start on an invalid workspace.**
  `gmq` names every error with its file and the path of its key, and ends.
- **A change that would make the workspace invalid changes nothing.**
  That holds for a request of the control plane and for a reload.

### Loading

The engine reads the files of the workspace once, when it starts.
From there, its memory is the working copy: every answer of the control plane, every armed rule and every ⌘K sentence comes from it.

- **A file that someone edits while the engine runs changes nothing.**
  The engine does not watch the files.
  It takes the edit in with the next [reload](#reloading), or with the next start.
- **An edit by hand never changes a fault behind someone's back.**
  A branch that someone checks out, a file that an editor saved half-way and a pull from a colleague leave every armed rule as it is.
- **The engine never overwrites an edit that it has not read.**
  See [the check before a write](#the-check-before-a-write).

### Reloading

A reload reads the files of the workspace again, and takes what changed as one change.
It is an [operation of the control plane](control-plane.md#resources): `gmq reload` asks for it, and so does the UI.

- **A reload compares what the files hold with what the engine holds, by name.**
  A definition whose content differs is an update.
  A name that the files no longer hold is a delete, and a new name is a create.
  A definition that did not change keeps its [revision](identity.md#revision).
- **A reload is one change.**
  Every definition that it creates or updates gets the revision of the reload.
  It applies as a whole or not at all.
- **A reload that does not fit changes nothing.**
  When the files cannot be read, or the definitions in them do not [fit each other](#validation), the reload fails with every error.
  It also fails when a new rule of the files has the name of a [live rule](control-plane.md#resources) of an environment that runs,
  whether the workspace or a scenario holds that rule,
  and when a live rule that is armed would not resolve against the files, because they no longer have its selector or its preset.
  It fails too when a rule that is armed would fire an incident with what the files hold, in an environment whose backend does not apply it:
  [incidents need a broker](control-plane.md#resources), so no rule that is armed in front of a real cluster turns into one that fires an incident.
  The engine keeps what it holds, armed rules included.
- **An armed rule follows a reload.**
  The engine resolves every armed rule of every environment that runs against what the files hold,
  and replaces each one that resolves to another rule than the one that is armed: its definition changed, or a selector or a preset that it uses.
  The rule stays armed, and it keeps its counters and its budget, as after a change of a parameter.
  A rule of the workspace that the reload takes away while it is armed disarms, and the journal records that too.
- **A change that a reload takes in has the surface `file`.**
  The [journal](../domains/observation.md#journal) records each one, whoever asked for the reload.
  Nobody undoes it in the UI.
- **A World that runs keeps the definition it started with.**
  A reload takes in a world that changed, as it takes in every definition, and the journal records it.
  The broker of an environment that runs goes on with the World that it has: its topics, its records and its clock.
  The next start of the environment reads the new definition.
  A world that an environment of the workspace names is not deleted, by a reload or by a request.
- **A store in memory has nothing to reload**, so a reload [without a workspace](#without-a-workspace) changes nothing.
- **Nothing changes before the reload is taken.**
  Every store reads its files again and holds what it read aside, and the workspace compares and validates.
  Whoever asked for the reload sees what it would change, and can still refuse it for what only it knows.
  The host checks there that no new rule has the name of a live rule, and refuses the reload when one does.
  Nothing else changes the workspace in between, so what the host checked is what it takes in.
  Until it takes the reload in, every store holds what it held, and the files that changed hold up the writes to them.

- **A reload lets go of an edit that waits for a save only when it is asked to.**
  In a workspace that [writes on save](#saving), the engine can hold edits that the files do not have yet.
  A reload would take what the files hold, so it fails with `unsaved` and names those edits.
  A reload that is asked to let go of them takes what the files hold, and each edit comes back as a change of the reload.

Something can ask for a reload on its own later, such as a watcher of the files.
It would be one more sender of this operation, and nothing else would change.

### Writing back

The UI writes its edits back to files that people also write by hand.
GaslightMQ never talks to git: it reads and writes the files of the directory, and people commit them.
So what it writes has to read well in a diff.

- **A write changes one definition.**
  The store of files writes the definition that changed, and leaves every other byte of the file as it was.
  An edit of one selector in `selectors.yaml` keeps the comments and the layout of every other selector.
- **A definition has one written form.**
  Its keys come in a fixed order, the order of the examples in these documents.
  A definition that GaslightMQ wrote once never changes again in a diff, unless its content changes.
  In a list, it is an item that starts with `- `, and it keeps the indentation of the list.
  Its lines end as the lines of its file do, in `\n` or in `\r\n`, so a file never mixes them.
- **A new definition goes where its kind goes.**
  A selector or a preset comes after the last one of its file, with an empty line before it when the first two have one between them.
  A rule goes to `rules/<name>.yaml`, after the rules that the file holds already.
  A scenario, a pad layout and an environment get a file of their own name.
- **A delete takes the lines of the definition away**, with one empty line next to them.
  A file that holds nothing else after it goes too.
- **A list in flow style is not edited.**
  A file that holds its definitions as `[…]` reads as any other, and a write of one of them fails.
- **A write loses the comments inside the definition it writes.**
  The store knows whether the text of a definition holds a comment, and the control plane says so with the definition.
  The UI asks before it saves an edit of such a definition.
- **A file holds nothing that GaslightMQ keeps.**
  No revision and no time of the last change, so a file changes only when someone changed a definition.

#### The check before a write

Someone can edit a file while the engine runs, and the engine does not see it.
The store of files therefore checks each file before it writes it.

- **The store remembers what it read.**
  It keeps a hash of the bytes of every file that it read, and of every file that it wrote.
- **The store reads the file again before it writes.**
  When the bytes have another hash, someone changed the file since, and the store writes nothing.
  A file that should be there and is gone, and a file that should not exist and does, count as changed.
- **A refused write changes nothing.**
  Neither the file nor the memory of the engine changes, and the operation fails with `changed-outside`.
  The error says which file changed, and how: its bytes changed, it is gone, or it exists now.
  A [reload](#reloading) takes the edit in, and whoever made the change makes it again on top of it.
- **The check is per file.**
  An edit of one selector in `selectors.yaml` holds up the write of every other selector, until someone reloads.
- **A write replaces the file in one step.**
  The store writes the new content to a temporary file next to it, waits until its bytes are on the disk, and renames that over the file.
  Then it asks the system to keep the entries of the directory on the disk, so the rename survives a crash too.
  A reader never sees half a file, and a crash leaves the old file or the new one.
  The name of the temporary file starts with a `.`, so the engine never reads it as a definition.
- **A write reads back.**
  The store reads the new text before it writes it, and writes nothing when it does not read back as the definitions of the file with the change.

An edit that lands between the check and the rename is still lost.
An editor takes no lock that the store could wait for, so the store cannot rule that out, and the window is as short as one rename.

#### Saving

Whoever starts the process picks when the engine writes an edit of the UI: `write_back` of the [process configuration](#process-configuration).

| `write_back` | An edit |
|---|---|
| `each-change`, until someone sets it | Writes its definition to its file before it answers, as above. |
| `on-save` | Waits in memory, and one save writes every edit that waits, in one go. |

- **An edit that waits is there at once.**
  The engine holds it: every answer and the live stream show it, and a rule arms with it.
  Only the files do not have it yet.
- **The engine says what waits.**
  The control plane names every definition that someone created, updated or deleted since the last save.
- **A save checks every file that an edit touched before it writes one.**
  It makes the [check before a write](#the-check-before-a-write) for every one of them.
  When someone edited one since the engine read it, the save fails with `changed-outside`, names every such file, and writes nothing.
- **Then it writes every file beside its place.**
  The text of each file goes to a temporary file next to it, and its bytes are on the disk before the next step.
  Each file gets the one written form of what changed, and keeps every other byte as it was.
  A temporary file that the system refuses to write stops the save: it takes every temporary file away, and no file changed.
- **Then it renames each temporary file over its file, one at a time.**
  After each rename it asks the system to keep the entries of the directory on the disk too, so a rename survives a crash.
  A single write of a workspace that writes each change does the same.
- **A save is not one step across files.**
  Each file changes in one step, and the renames come one after the other.
  A rename that fails stops the save there: it fails with `partly-saved`, names the definitions it saved before, and every other edit still waits for the next save.
  A crash during the renames leaves some files with their edits and some without, and the engine that starts again reads what each file holds.
- **A save changes no definition.**
  Every definition keeps its revision, no journal records the save, and nobody undoes it.
- **An edit that waits is live state.**
  It is lost when the engine stops, as every armed rule is.

### Without a workspace

The engine starts without a workspace.
`gmq start --upstream kafka:9092` is enough to put GaslightMQ in front of a cluster.
Without `--workspace`, its workspace is in memory.

Everything is then live state:
rules are live rules, and nothing is written to disk.
A recording lives in memory too, and goes with the process.
The UI offers to save the session as a new workspace.

### Read-only workspaces

In CI, the workspace is often mounted read-only.
The engine then loads and validates it, and never writes back.
Pads and ⌘K still create live rules in memory.
Keeping a rule, saving a scenario and the scratch file are switched off.
A reload still works, because it only reads.

Whoever starts the process says that the workspace is read-only: `gmq start --workspace ci --read-only`.
The engine does not guess it from the permissions of the files.
The stores of the files then refuse every write, and the error says that the workspace is read-only.
That holds with either `write_back`: a read-only workspace refuses every edit, so no edit ever [waits for a save](#saving).
The [snapshot](control-plane.md#live-stream) says it beforehand, so a surface can leave out what would write.

## Environments

An environment describes the instances that run together:
a proxy in front of a real cluster, or a proxy in front of a broker.
It says where the proxy listens and what stands behind it.
Environments are definitions in the workspace.

A proxy in front of a real cluster:

```yaml
# environments/staging-proxy.yaml
name: staging-proxy
proxy:
  upstream:
    bootstrap: kafka-1.staging:9092
    tls:
      ca: /run/secrets/kafka-ca.pem
    sasl:
      mechanism: SCRAM-SHA-512
      username: gaslight
      password: { file: /run/secrets/kafka-password }
  listen:
    bootstrap: 0.0.0.0:9092
    brokers: 0.0.0.0:19092-19191   # one port per broker
    advertise: gaslight.staging    # the host clients see in Metadata
  recording: metadata-only
```

A proxy in front of a broker.
The proxy has no `upstream`, so its backend is the broker of the same environment:

```yaml
# environments/orders-sim.yaml
name: orders-sim
broker:
  world: orders-world
proxy:
  listen:
    bootstrap: 0.0.0.0:29092
    brokers: 0.0.0.0:29093-29192
    advertise: localhost
```

A broker needs no world.
`broker: {}` starts from the [empty World](../domains/world.md): one broker node, no topic, and Kafka's defaults.

A broker never stands alone: clients reach it through its proxy.
An environment with a `broker` and no `proxy` does not read, and neither does a `broker` with a `listen` of its own.
A fake cluster that nobody lies about is the environment above with no rule armed.

The name of an environment follows the same rule as the [name of a rule](../domains/rules.md#names),
and so does the name of the world that a broker names.
An environment can have a `title`, which follows the rule for the [title of a rule](../domains/rules.md#titles).

An environment is one of these two.
A proxy stands in front of its `upstream` or in front of the broker of its environment, and never in front of both.
A broker has no listeners of its own, because clients reach it through the proxy.

A broker keeps what clients produce in memory, and nothing bounds that until `storage` does:

```yaml
broker:
  world: orders-world
  storage: 1GiB        # the bytes of produced records that the World keeps at most
```

Without `storage`, the World keeps every record that clients produce.
With it, a Produce that finds no room is answered with `KAFKA_STORAGE_ERROR`, as on a broker whose disk is full, and the World stays as it was.
See [the configuration of a simulated cluster](backends.md#the-configuration-of-a-simulated-cluster).

The bootstrap listener and the broker listeners use different ports.
A listener on port `0` takes a free port that the system picks.

An environment can also name a [schema registry](backends.md#schema-registry):
a built-in one next to a broker, or the real one of a real cluster.

The [examples](../../../examples/README.md) show workspaces from one file to a complete setup
with Docker Compose, Kubernetes and CI files around it.

### Brokers

Nobody lists the brokers of a real cluster.
The proxy asks the bootstrap address for Metadata,
discovers the brokers and opens one listener per broker from the port range.
It assigns ports in the order of the broker IDs, over every broker that it has seen since it started.
A broker that goes down keeps its port, as a broker of Kafka keeps its address:
the port refuses connections, no other broker gets it, and the broker has it again once it is back.
The brokers behind it keep their ports, and their clients keep their connections.
A broker with an ID that the cluster never had, and that joins it, moves the brokers behind it to the next port.
A cluster with more brokers than the range has ports is an error.

An environment that names port 0 instead of a range gives each broker a free port that the system picks:

```yaml
listen:
  brokers: 127.0.0.1:0
```

Every broker that the proxy discovers gets a listener on that IP address, and so does a broker that joins later.
Nobody knows the port before the listener is open, so the engine tells the backend the port it got, as [endpoints](backends.md#endpoints) says,
and clients learn it from Metadata.
A broker keeps its listener while it stays in the cluster, whichever brokers join or leave.
The ports change when the proxy starts again, so this suits a test, and not ports that are published.

A broker whose clients reach its listener through another port, such as a port that a container publishes, has an
advertised listener: the address that Metadata names for the port it listens on, as `advertised.listeners` of Kafka does.

```yaml
listen:
  bootstrap: 0.0.0.0:9092
  brokers: 0.0.0.0:19092-19094
  advertise: localhost
  advertised_listeners:
    19092: localhost:55002
    19093: localhost:55003
```

A broker whose port has none is named under `advertise` and the port of its listener.

An environment can pin a broker to a port when the ports are published one by one:

```yaml
listen:
  brokers:
    1: 0.0.0.0:19092
    2: 0.0.0.0:19093
    3: 0.0.0.0:19094
```

Every broker of the cluster then needs a pin.

The brokers of a simulated cluster come from the [world definition](../domains/world.md#seeding).
Every node of the World gets a listener, with the ports of a range in the order of the node IDs, a free port each, or its pin.
The nodes of a World never change, so a range or the pins that do not hold them all are an error at the start,
and a node has one address for the life of its World: while it is down, its port refuses connections and stays its own.
See [the nodes of a simulated cluster](backends.md#the-nodes-of-a-simulated-cluster).

### Several environments in one process

A process starts one environment or several.

- **Each environment is separate.**
  It has its own listeners, sessions, armed rules, live set, active scenario, counters, journal and recordings.
  Arming a rule in one environment does not arm it in another.
- **Environments share the workspace.**
  The same selectors, rules, scenarios and layouts are available in every environment.
- **Environments share the control plane.**
  One UI address shows all of them.
  The environment switcher changes which one the UI shows.
  Nothing restarts, and no client loses its connection.
- **Listeners must not overlap.**
  The process refuses to start two environments that claim the same port.
  Two listeners claim the same port when they name it on the same address.
  `0.0.0.0` and `::` each stand for every address of the machine, IPv4 and IPv6, so they share a port with every address.
  A listener on `0.0.0.0` takes both families, as the listener of a Kafka broker that names no host does, and IPv4 alone on a machine without IPv6.
  A client on the machine therefore reaches it as `localhost`, whichever of `127.0.0.1` and `::1` that name gives it first.
  A built-in schema registry is a listener too.

`gmq start` describes an environment without a file, when it names none: see [the flags of gmq](#the-flags-of-gmq).
See [deployments](README.md#deployments).

## Secrets

A secret is a password, a private key or a token.

- **A secret field takes a reference, never a value.**
  The reference names a file, or an environment variable for quick local runs.
  The engine rejects a literal, so a secret cannot land in git by accident.
  No error about a secret reference repeats what it read: not the literal, and not a key, a path or a name.
- **Files are the default.**
  Container platforms mount secrets as files, and TLS material is files anyway.
- **The engine reads a secret when it needs it.**
  It reads the file again for every new upstream connection,
  so a rotated secret works without a restart.
- **The engine only reads secrets.**
  It never writes them.
  The control plane and the UI show the reference, not the value.

```yaml
password: { file: /run/secrets/kafka-password }
password: { env: KAFKA_PASSWORD }
```

A relative path resolves against the workspace.
The `secrets/` directory of a workspace is for local development, and git ignores it.

## Live state

Live state stays in memory.
It is lost when the engine stops,
unless someone saves it:

- **Keep rule** saves a live rule as a workspace rule.
- **Save as scenario** saves the current armed rules as a Chain scenario,
  with the most recently armed rule first, so conflicts resolve as they did live.
- **Capture** saves the live set's changes over time as a Sequence scenario.
- **Save world** saves the current World as a world definition: [its structure, and not the records that clients produced](../domains/world.md#saving-a-world).

Pad presses and ⌘K create live rules.
They never write to the workspace by themselves,
so playing with the pads leaves git clean.

### A restart is a clean slate

Nothing is armed after a restart.
The engine does not remember which rules were armed, which scenario was active or how far its counters were.
It is a new [run](identity.md#run): it has a new run ID, and its [revisions](identity.md#revision) start again.
A fault injector that resumes on its own is a hazard:
someone restarts it after an outage and the faults are back.

A command can name a scenario to activate at start,
such as `gmq run <environment> --scenario <scenario>` or `gmq start --scenario <scenario>`.
That is a decision of the person who runs the command.

### Scratch

The scratch file keeps the definitions of live rules, so a crash does not lose them.

- The engine writes `.gaslight/scratch/<environment>.yaml` whenever a live rule changes.
- On start, the engine loads the rules in the scratch file as live rules, disarmed.
  It leaves out a rule whose name a rule of the workspace has by then, and one that no longer resolves against it, and says which.
  A file that does not read, such as one that someone edited by hand, is set aside as `.gaslight/scratch/<environment>.unreadable.yaml`, in the place of an older one, and the engine says where it went and starts without its rules.
- Keeping or deleting a live rule removes it from the scratch file. An environment without live rules has no file.
- The file holds the live rules as a list, in the [written form](#writing-back) of a file in `rules/`.
- Git ignores the file. There is none [without a workspace](#without-a-workspace) and in a [read-only workspace](#read-only-workspaces).

The scratch file holds definitions only.
It does not hold armed state.

## Recordings

A recording is append-only.
It holds a description, the sessions, and the calls and [journal](../domains/observation.md#journal) entries in the order they happened.

The engine keeps a recording through a [storage contract](recording-storage.md#the-storage-contract), and names no format.
The first layout behind it keeps a recording as [data segments, index chunks and a manifest](recording-storage.md#the-segment-layout), in a directory of its own under `recordings.directory`.
A segment is [compressed](recording-storage.md#the-codec), with Zstandard unless someone sets another codec.
That layout asks a [second contract](recording-storage.md#the-segment-backing) for the place of its bytes: files first, and memory for tests.

A recording is a directory, and it can hold many gigabytes.
Whoever reads one reads it through the storage contract: a query, a replay, and [seeding a World](../domains/world.md#seeding).

Each call holds:

- session reference and timing,
- the raw request and response frames, or their metadata only,
- the decoded fields,
- the truth and the delivered response,
- the real cluster's response, when the overlay changed it,
- the verdict and the explanation.

The name of its directory is the [ID of the recording](identity.md#recording-id): its environment and the instant it started.

The engine hands the recorder the raw frames of a call next to the call, and only while a recording runs.
A call itself holds no frames, so a call that nobody records costs no copy of its bytes.
What it hands over [shares the bytes](recording-storage.md#handing-frames-to-the-recorder) that the session holds already, so a call that someone records costs no copy in its session either.

The recorder writes on a thread of its own, behind a queue of the calls and journal entries it has not written yet.
The queue holds as many entries as `recordings.queue_entries` says, and no more bytes of frames than `recordings.queue_size` says.
A count alone would not bound the memory of the queue, because a frame can be many megabytes.
A session never waits for the disk.
When the queue is full, the recording stops, and its last entry and the control plane say why.
What the recording holds up to there is a complete recording.

The recorder commits what it wrote every `recordings.commit_interval`.
What a commit covers is in the recording for good, and a reader sees it while the recording runs.
A recording that a crash cut short opens up to its last commit.

A recording is split into segments, so nothing in it grows without a bound.
A segment is split into [blocks](recording-storage.md#blocks-and-chunks), each compressed by itself, and a reader starts a stream at any of them.
A block is small, because a reader holds one at a time: what one reader holds, and what all readers of a process hold together, each has a [budget](recording-storage.md#memory) that a property names.
Nothing waits for memory: a stream that finds no room for one block is refused, with an error that names the budget.
Every stretch of a recording carries a [summary](recording-storage.md#summary) of the field values it contains: a [span of blocks](recording-storage.md#spans), a segment and an index chunk.
A query with a selector reads the manifest, then the index chunks that can match, and then streams the spans that can match, and skips the rest.

Every reader is a stream: a replay, the index, a seed and a query each read a stretch of the recording in order.
[Nothing is copied twice](recording-storage.md#nothing-is-copied-twice) on the way: the decompressor writes the bytes of an entry once, a reader checks the block once, and from there it reads the fields, the verdict and the explanation of a call through views, and a frame as a slice.
A reader that asks for a call as its type gets one built.
Whoever keeps a view keeps its block, so a reader that keeps a call beyond its stream asks for the type.

An entry is written as its type lies in memory, so it cannot grow.
The encoding of a recording has [versions](recording-storage.md#versions): a recording says the version it was written in, and a build converts a recording of an older version when it reads it.
No tool in another language reads a recording, which is a [known limit](recording-storage.md#known-limits).

The [index](../domains/observation.md#index) of the engine, with its facets, is not stored.
The engine rebuilds it when it opens a recording.

### Privacy

Records can hold personal or secret data.
A **metadata-only** recording drops record keys, values and headers,
and keeps everything else.
It keeps the frames: a frame with records is there [without their contents](recording-storage.md#what-a-recording-must-not-keep), and still decodes.

| Backend | Default | Reason |
|---|---|---|
| Upstream | Metadata-only | The real cluster can carry production-like data. |
| Simulated | Full | The World's data is synthetic or was already recorded. |

An environment or a workspace setting overrides the default.

### Credentials on the wire

A `SaslAuthenticate` request carries a client's password or token.
The engine blanks that payload in every recording, full ones included,
and in every call it streams to the UI.
A client's credentials never reach the disk.

The crate that holds the [entries of a recording](recording-storage.md#what-a-recording-must-not-keep) does the blanking and applies privacy where an entry is made, so no caller and no storage can forget either.
It blanks what the server answers to `SaslAuthenticate` too.

## Browser

The browser keeps view preferences: the open view and display options.
A tab also keeps its [undo history](../domains/control-surfaces.md#undo-and-redo) in memory, and loses it when it closes.
Nothing else lives there.
Pad layouts are definitions in the workspace, so a team shares them.
