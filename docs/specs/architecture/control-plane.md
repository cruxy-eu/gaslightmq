# Control plane

The control plane exposes a process to the UI, the CLI and tests.
It is an HTTP API with a WebSocket for live updates.
Every control surface uses it,
and nothing reaches a proxy or a broker any other way.

A process has one control plane for all its [environments](storage.md#several-environments-in-one-process).
Definitions belong to the workspace, so every environment shares them.
Everything live belongs to one environment:
armed rules, the active scenario, sessions, recordings, the journal and the World.
A command on something live names its environment.

A process can run without a control plane.
It is then set up by flags and files alone.

## Resources

| Resource | Operations |
|---|---|
| `selectors` | List, get, create, update, delete. Test against the current recording. |
| `presets` | List, get, create, update, delete. |
| `rules` | List, get, create, update, delete. List the rules of an environment with their state. Create a live rule, armed when the request says so. Update and delete a live rule. Arm, disarm, fire. Keep a live rule. |
| `scenarios` | List, get, create, update, delete. Activate, deactivate, step. |
| `layouts` | List, get, create, update, delete. |
| `workspace` | [Reload](#reloading) the definitions from the files of the workspace. [Save](#saving) the edits that wait for a save. |
| `sessions` | List the open sessions with their identity. Close one. |
| `clients` | List the [clients](#clients) that an environment has seen, each with its connections and what it called. |
| `recordings` | Start, stop, list, open. Query calls with a selector, saved or [draft](#drafts). Get the index. |
| `world` | Only for an environment with a broker. Get the state of its [World](#the-world), [apply an incident](#an-incident-by-hand), save it as a world definition, set its clock. Ask [what its authorizer lets a client do](#access). [Preview the records](#drafts) at an offset. List the worlds of the workspace, and seed one from a recording. |
| `backend` | Get the backend kind, its endpoints, its brokers with their state, and its capabilities. |
| `environments` | List and get the environments of the workspace. Start and stop one. Say whether every environment that the process was started with runs: [`check-health`](#health). |
| `journal` | [Query what changed](#the-journal) in an environment: arms, disarms, parameter changes, definitions, steps and incidents. |
| `capture` | [Start, stop and save as a scenario](#capture). |
| `quick-inject` | [Parse a ⌘K sentence](#drafts) into a rule definition, with completions. |

Every operation on a definition names it by its [name](../domains/rules.md#names).
A definition has no other identity, so no operation names it by anything else.
No operation renames a definition.
An update changes everything but the name, the [title](../domains/rules.md#titles) included.
Whoever wants another name creates a new definition and deletes the old one.

Create, update and delete operations on definitions write to the workspace files:
before they answer, or with the next [save](#saving) when the workspace writes on save.
See [writing back](storage.md#writing-back).
Live rules are the exception.
They stay in memory until *keep* saves them as workspace rules.

An armed rule follows a change of the workspace, as it follows a [reload](storage.md#reloading):

- **An update replaces every armed rule that it changes.**
  A rule of the workspace whose definition changed, and a rule that uses a selector or a preset that changed, stays armed in every environment that armed it, with its counters and its budget.
  An armed rule of the workspace that the update changed is a `rule-changed` too.
- **A delete of a rule of the workspace disarms it** wherever it is armed.
  The journal records that it disarmed, and then that it went, both with the revision of the delete.
- **A change that an armed live rule could not follow changes nothing.**
  An update that leaves a selector or a preset that an armed live rule cannot fire with, and a delete of one that it uses, fail with `live-rule-does-not-fit`.
  Whoever wants the change disarms or deletes the live rule first.
- **A change that would make an armed rule fire an incident where no broker applies it changes nothing.**
  An update of a rule, or of the preset that it names, fails with `unsupported` while the rule is armed in an environment whose backend does not apply the incident, as in front of a real cluster.
  The error names the definition, and the environment, the rule and the incidents, as a rule that does not arm there names them.
  Whoever wants the change disarms the rule there first.

A live rule belongs to one environment, and its name is a name that no rule of the workspace has.
Two environments can each have a live rule of one name, because each holds its own.
*Keep* saves a live rule in the workspace under the same name.
It stays in the state it has in its environment, and every other environment holds it disarmed.

A rule of the workspace is in every environment, so it never stands next to a live rule of its name.
Rule names are also unique among all rules, so no rule has the name of a rule that a [scenario owns](../domains/scenarios.md#scenario):

- **Creating a live rule refuses a name that a rule of the workspace or of a scenario has.**
- **Creating a rule of the workspace refuses a name that a live rule has**, in any environment that runs,
  **or a rule of a scenario.**
- **Keep refuses a name that a live rule of another environment, or a rule of a scenario, has.**
- **Creating or updating a scenario refuses a rule that it owns under the name of a live rule**, in any environment
  that runs. The error names that rule, and the environment as its holder.

Each error is `name-taken`, and each names what holds the other rule in the same way:
`{ "holder": { "environment": "canary-proxy" } }` for a live rule of that environment,
and `{ "holder": { "scenario": "leader-election" } }` for a rule of that scenario.
A live rule that is not created names its own environment as the holder when a live rule of the environment has the name,
or a rule of that name is armed there.
The same error without a holder says that the workspace has a rule of that name.
Whoever wants the rule in the workspace deletes the other live rule first.
The check and the write are one step, so a live rule never gets the name in between.

Activating a scenario asks the backend of the environment whether it supports the incidents that the scenario uses.
The activation fails with the list of those it does not.
See [portability](../domains/scenarios.md#portability).
Arming a rule that fires an incident asks the same, and so do creating a live rule armed and changing an armed live rule:
the rule does not arm where the backend does not apply its incident.
Each fails with `unsupported` too, which names the rule in place of the scenario.

```json
{ "from": { "surface": "test" }, "operation": "activate-scenario", "environment": "staging-proxy", "scenario": "leader-election" }
```

```json
{ "error": "unsupported", "environment": "staging-proxy", "scenario": "leader-election", "incidents": ["leader-moves"] }
```

```json
{ "from": { "surface": "pad" }, "operation": "arm-rule", "environment": "staging-proxy", "rule": "leader-flap" }
```

```json
{ "error": "unsupported", "environment": "staging-proxy", "rule": "leader-flap", "incidents": ["leader-moves"] }
```

`activate-scenario` names the environment and the scenario, and `deactivate-scenario` and `step-scenario` name the
environment, whose one active scenario they mean.

- **One scenario is active at a time.** An activation while a scenario is active fails with `already-active`, which
  names the active one. Whoever wants another deactivates it first, so the undo of an activation is a deactivation and
  nothing else.
- **A scenario runs as it was activated.** An update or a delete of the scenario leaves the run as it is, until
  someone deactivates it.
- **A step by hand ends the step that runs**, whatever its condition says, and starts the next one. After the last
  step no step runs, and the rules of the scenario stay armed until someone deactivates it. A step of a scenario
  without a step that runs fails with `no-step`.
- **A rule that someone armed by hand stays in the live set.** The scenario does not arm it again, and its
  deactivation does not disarm it. A disarm by hand takes a rule of the scenario away, until the scenario arms it
  again.

*Fire* skips a rule's trigger once.
An incident fires immediately.
A lie applies to the next call the rule matches.
See [manual firing](../domains/rules.md#manual-firing).

## Operations

Every operation is one request, and it gets one answer or one error.
The crate `control_api` holds each operation as a type, with the type of its answer and of its error,
and a client and a server share them.
[Over the network](#over-the-network) says how they travel between a client and the server.

- **An error holds what can go wrong with its operation, and nothing else.**
  A client decides on each variant: it starts an environment that does not run, or picks another name for a rule.
  The rest is text.
  Operations that fail in the same ways share an error.
- **A command on something live names an environment that runs.**
  Every such command fails the same way when the environment does not run,
  whether it stopped or never existed.
- **A definition travels as its file holds it.**
  It holds [what a person writes](identity.md#what-a-definition-holds), in a request as in a file.
- **Live state travels beside a definition, never inside it.**
  An answer, the snapshot and a message of a change hold two things next to the definition:
  its [revision](#revisions), and whether [a write would lose a comment](storage.md#writing-back) of its file.
  The definition is one key of the answer, and each of the two is a key next to it: `{ "definition": { … }, "revision": 7, … }`.
- **One gesture is one operation.**
  Whatever a surface does in one gesture is one request, so it applies as a whole or not at all.
  A ⌘K sentence creates its live rule armed, with one operation.
  A rule that does not arm is no live rule either: creating it fails with `name-taken` when a rule of its name is armed in the environment already.

## Where a request comes from

Every request says which surface sends it.

```json
{ "from": { "surface": "pad" }, "operation": "arm-rule", "environment": "orders-sim", "rule": "slow-order-producers" }
```

| Part of `from` | Says |
|---|---|
| `surface` | Where the request comes from: `pad`, `quick-inject`, `ui`, `cli`, `test` or `api`. See [surfaces](../domains/observation.md#surfaces). |
| `cause` | `undo` or `redo`, when the request takes back or repeats an earlier change of its sender. A request leaves it out otherwise. |
| `presence` | The ID of the [presence](#presence) of its sender, when the sender has one. A request leaves it out otherwise. |

The [journal](../domains/observation.md#journal) records the surface and the cause with every change that the request makes.
It records no presence: an entry says where a change came from, and not who was there.
The control plane has no users, so `from` is what the sender says about itself.

A client says once which surface it is, and every request of it says so.
One request can name another source: the UI is one client, and its pads and ⌘K name themselves with each request, as an undo names its cause.
A client that says nothing about itself is `api`.

The engine names three surfaces itself, and a request that claims one is unreadable.
A change that no request made has the surface `step` or `lifetime`.
A change that a [reload](storage.md#reloading) takes in has the surface `file`, whoever asked for the reload.

## Presence

A client of the control plane that is there is a presence.
A tab of the UI is one, from the moment it opens its [live stream](#live-stream) until it is gone.
The word *session* belongs to a Kafka client: a [session](../domains/session.md) is the runtime of one of its connections.
A client of the control plane has no session, and a presence is not one.

A presence stands above the connection of its client.
It begins with the first live stream of the client, outlives a stream that ends while the client opens a new one,
and ends when the client stays away.

```json
{ "from": { "surface": "pad", "presence": "9f86d081884c7d659a2feaa0c55ad015" }, "operation": "send-intent", "environment": "orders-sim", "intent": { "intent": "hold", "pad": { "layout": "order-desk", "layer": "order-ingest", "row": 0, "column": 3 } } }
```

- **Every live stream belongs to a presence.**
  A stream that asks for none opens a new one.
  The first message of the stream names the presence of its client.
- **A presence has an ID.**
  It is 128 random bits, written as 32 hexadecimal digits in lower case, as the ID of a [run](identity.md#run) is.
  The server makes it from the randomness of the system, for each client that is new.
  It is no number that the process counts: a tab that comes back after a restart never takes the presence of another tab for its own.
- **A request says which presence it comes from.**
  `from` holds the ID.
  A [hold](../domains/control-surfaces.md#modes-of-play) that the request adds belongs to that presence.
- **A presence outlives a stream that ends.**
  When the last stream of a presence ends, the server keeps the presence for a grace period.
  That is `presence_grace` of the server's configuration, and 10 seconds until someone sets it.
  The server cannot tell a tab that closed from one whose connection dropped, so every stream that ends gets the grace period.
- **A client that comes back names its presence.**
  It opens its new stream as the presence that it was.
  When the server still holds that presence, the client goes on as it, and everything of the presence stays.
  A client can come back before the server noticed that its earlier stream is gone: the presence then has two streams, and is there until the last of them ends.
- **A client that comes back too late is new.**
  The server no longer holds its presence: the grace period is over, or the process is another one.
  The stream opens a new presence, and its first message names another ID than the client asked for.
  The client reads from that that the presence it was has ended, with everything that belonged to it.
- **The holds of a presence end with it.**
  The engine takes away every hold of a presence that ended, in every environment, as the release of each would.
  A rule that disarms with its last hold takes one number, as with a release, and its `rule-changed` reaches every client.
  A hold that names a presence which has ended is refused, because nothing would end it.
- **A reload is a new presence.**
  A page keeps the ID of its presence in memory, so a page that loads again asks for none.
  The presence of the page before it ends with its grace period.
- **A client that names no presence has none.**
  `gmq` and a test send requests without one.
  A hold of such a request ends by its release or by a disarm, and by nothing else.
- **Every presence ends when the server stops.**
  No client comes back to a server that stopped, and the host may live on with the pads that its clients held.
  The server ends every presence at once, without a grace period.

A stream ends when its connection closes, and also when its client goes silent.
A connection can go silent without closing: the network of a client on another machine drops, or its laptop sleeps.

- **The server pings every client of the stream.**
  It does so at an interval: `ping_interval` of the server's configuration, and 15 seconds until someone sets it.
  A browser answers a ping itself, and so does a client that waits for the next message of its stream.
- **A client that sends nothing between one ping and the next has gone silent.**
  Whatever the client sends says that it is there: the answer to a ping, or a subscription.
- **A client that takes no message for a whole interval has gone silent too.**
  A client that reads nothing would hold its stream up for as long as its connection stays.
- **The stream of a silent client ends, and the grace period begins.**
  The server lets go of the connection without a word.
  A client that went away without closing anything is therefore gone within two intervals, and its presence ends a grace period later.
  The grace period counts from the instant at which the silence was a whole interval long.

## Revisions

Several clients change one process: two tabs of the UI, `gmq`, a scenario, a lifetime, and a reload after someone edited a file.
A revision keeps one of them from overwriting what it has not seen.

Whatever a request changes has a [revision](identity.md#revision):
a definition, a rule in an environment, and the scenario of an environment.
One counter of the process gives all of them, so a revision never comes back within a [run](identity.md#run).

- **Whoever reads something gets its revision.**
  An answer, the snapshot and every message of a change hold it, beside what it belongs to.
- **The snapshot names the run.**
  A revision means something in the run that gave it, and in no other.
- **A change answers with the new revision.**
  The answer of every change is `{ "revision": 8 }`.
  A client that changes one thing twice in a row waits for no message of the stream in between.
- **A delete answers with the revision of the delete.**
  The delete is a change, so it takes a number, and nothing has that revision afterwards.
- **A change can say what it expects.**
  `expects` holds two things: the run that the client read from, and the revision that it saw.
- **A change that expects another revision changes nothing.**
  Its error is `changed`, with the revision that the thing has now.
  It names the thing too: a definition by its kind and its name, and a rule of an environment by both names.
- **A change that expects another run changes nothing.**
  Its error is `other-run`, with the run ID of the process.
  The process started again since the client read, and nothing that the client holds is certain any more: it reads the snapshot again.
  A change learns of the other run before anything else that is wrong with it, such as an environment that does not run any more.
- **Without `expects`, the last change wins.**
  `gmq` and a test that has its process to itself leave it out.
  The UI sends it with every change.
- **A create expects nothing.**
  It refuses a name that is taken, so it never overwrites.
  A live rule that is created armed is one change, and takes one number.
- **A firing expects nothing, and leaves no revision.**
  It is what happens, and no change of what someone set.

```json
{ "from": { "surface": "ui" }, "operation": "update-rule", "expects": { "run": "4be0643f1d98573b97cdca98a65347dd", "revision": 7 }, "definition": { "name": "slow-order-producers", "selector": "order-producers", "action": "delay-1s" } }
```

| An operation | Expects the revision of |
|---|---|
| Update or delete a definition | The definition. |
| Arm or disarm a rule | The rule in its environment. |
| Update, delete or keep a live rule | The rule in its environment. |
| Activate or deactivate a scenario, or step | The scenario of the environment. |

- **A rule in an environment has one revision, for its definition and its state together.**
  Someone who arms a rule of the workspace after another client changed its definition gets `changed`, and arms nothing they have not seen.
- **Keep expects the live rule as its sender saw it.**
  A turn of an encoder by someone else in between is a change, so the workspace never gets a rule that nobody looked at.
- **A step expects the scenario as its sender saw it.**
  Two clients that both step from the same step advance the scenario once, and the second one gets `changed`.
- **A revision does not cover what a definition refers to.**
  A rule whose selector someone changed has the revision it had.
- **A change that nobody asked for takes a number too.**
  A rule whose lifetime ended or whose budget is spent has a higher revision than it had while it was armed.
  Whoever still expects the armed rule changes nothing.
  The rule disarms inside its proxy, and takes its number when the process next looks at the armed rules:
  a moment later, or when someone reads or changes a rule of the environment before that.
  Nobody reads the rule disarmed at the revision it had while it was armed.

A write to a file can also fail because [someone edited the file](storage.md#the-check-before-a-write) while the process ran.
Its error is `changed-outside`, and no revision is involved: the engine does not hold what the file holds now, until someone asks for a [reload](#reloading).
Create, update and delete of a definition and keep each fail that way, with the name of what they changed and a `reason` that says which file changed, and how.

```json
{ "error": "changed-outside", "name": { "selector": "order-producers" }, "reason": "selectors.yaml changed since the store read it" }
```

A [read-only workspace](storage.md#read-only-workspaces) refuses each of them with `store-failed`, and the snapshot says beforehand that it is read-only.

A pad intent expects nothing.
It acts on the rule as the rule is, and it says the state that it wants.

- **A press never says *the other state*.**
  It says *arm the rule of this position* or *disarm it*.
  Two people who press the same pad to arm it both find it armed, and the second press changes nothing.
- **The answer says what the intent did.**
  It holds the rule it acted on, whether it made that rule, whether it changed the state of the rule,
  the definition, the state and the revision that the rule has now,
  and the revision that the intent found the rule at, before it changed it: `found`, which a press that made the rule leaves out.
  A surface compares `found` with the revision it showed, and so knows that the rule it held is the one that the intent changed.
- **An intent that changes a rule takes one number.**
  A press that makes the live rule of its pad and arms it is one change.
  An intent that finds the state it wants takes none, and answers with the revision that the rule had.
  A disarm or a release of a pad that points at no rule finds no rule, and changes nothing.
- **A press in hold answers with its hold.**
  The engine numbers every hold, and no number comes back within a run.
  The release names the hold of its press, so it never takes away the hold of someone else.
- **A surface never works out what a press or a turn did.**
  The name of a rule that a pad makes and the bounds of an encoder belong to the engine.

## Reloading

`reload-workspace` reads the files of the workspace again, and takes in what changed as one change.
[Reloading](storage.md#reloading) says what it compares, and what it does to the armed rules.
It names nothing and expects nothing: what it changes comes from the files.

```json
{ "from": { "surface": "cli" }, "operation": "reload-workspace" }
```

It answers with its revision, and with what it changed, by the kind and the name of each definition:

```json
{ "revision": 12, "changes": [{ "updated": { "selector": "order-producers" } }, { "deleted": { "preset": "blackhole" } }] }
```

- **A reload that changed nothing answers with its revision alone.**
  It is a change all the same, and takes a number.
- **Every client hears of each change.**
  A definition that the reload created or updated is a `definition-changed`, and one that went is a `definition-deleted`.
  An armed rule of the workspace whose definition changed is a `rule-changed` too.
- **The journal of every environment that runs records each change with the surface `file`**, whoever asked for the reload, and with the revision of the reload.
  A rule of the workspace that disarms because the reload took it away is a `rule-disarmed` before its `definition-deleted`.
- **A change that still expects a definition as it was before the reload changes nothing.**
  The reload gave the definition a new revision, so the change fails with `changed`.

| Error | When | The other keys |
|---|---|---|
| `name-taken` | A rule of the files has the name of a live rule of an environment that runs. | `rule`, and the `holder`: `{ "environment": "canary-proxy" }`. |
| `live-rule-does-not-fit` | A live rule that is armed would not resolve against the files. | `environment`, `rule`, and the `reason`. |
| `unsupported` | A rule that is armed would fire an incident with what the files hold, and the backend of its environment does not apply it. | `environment`, `rule`, and the `incidents`. |
| `does-not-fit` | The definitions of the files do not fit each other. | The `reason`, with every error. |
| `store-failed` | A file does not read. | The `reason`, with every file and the path of its key that failed. |
| `unsaved` | The workspace [writes on save](storage.md#saving), and holds edits that nobody saved. | `definitions`: each with its kind, as `{ "selector": "order-producers" }`. |

A reload that fails changes nothing.
Whoever deletes the live rule, disarms the rule that would fire an incident, or fixes the files, reloads again.
Whoever saves the edits that wait, or lets go of them, reloads again: a reload with `"discard-unsaved": true` takes what the files hold,
and each edit that it lets go of comes back as one of its changes.

## Saving

A workspace that [writes on save](storage.md#saving) holds every edit in memory until someone saves.
`save-workspace` writes every edit that waits, in one go.

```json
{ "from": { "surface": "ui" }, "operation": "save-workspace" }
```

It answers with the definitions whose edits it wrote, each with its kind: `{ "saved": [{ "selector": "order-producers" }] }`.
A save that had nothing to write answers `{}`.

- **The snapshot says what waits.**
  Its `workspace` holds when the workspace writes back, whether it is read-only, and every definition whose edit waits:
  `{ "write-back": "on-save", "unsaved": [{ "selector": "order-producers" }] }`.
- **A `workspace-changed` says what waits after a change.**
  It comes after every change of a definition of a workspace that writes on save, after a save, and after a reload,
  and it holds the `workspace` as the snapshot does.
- **A save expects nothing, and leaves no revision.**
  It changes no definition, so every one keeps its revision, and no journal records it.

| Error | When | The other keys |
|---|---|---|
| `changed-outside` | Someone edited a file that the save would write, since the process read it. The save wrote nothing. | The `reason`, with every such file and how it changed. |
| `store-failed` | A temporary file could not be written, so the save changed no file. Every edit still waits. | The `reason`, with the file and what the system said. |
| `partly-saved` | A rename failed after earlier ones went through. Every edit that is not in `saved` still waits. | `saved`, each with its kind, and the `reason`, with the file and what the system said. |

A workspace that writes each change has nothing to save, and a save there answers `{}`.

## Health

`check-health` says whether every environment that the process was started with runs.
Whoever starts the process names those environments: the ones of `gmq start`, or the one of a test.
An environment that someone starts later counts for nothing, and one of the start that someone stops makes the process unhealthy until someone starts it again.
A process that started with no environment is healthy.

```json
{ "from": { "surface": "cli" }, "operation": "check-health" }
```

It answers with every environment of the start, in the order of their start, each with whether it runs.
When one of them does not run, it fails with `unhealthy`, which holds the same list:

```json
{ "environments": [{ "environment": "staging-proxy", "running": true }, { "environment": "orders-sim", "running": false }] }
```

It reads what the process holds in memory, and fails in no other way.

A probe of Kubernetes or of a load balancer sends no operation: it asks `GET /health`.
The server answers from the same state, with `200 OK` when every environment of the start runs and `503 Service Unavailable` when one does not, and with the list as the body either way.
`gmq health` asks `check-health`, and exits with a failure when an environment does not run or nothing answers.
The image of GaslightMQ checks its health with it, over `http` on the loopback of the container, so it holds no certificates of authorities.

## Capture

A [capture](../domains/scenarios.md#capture) turns what someone plays live in an environment into a Sequence scenario.
Three operations name the environment, which runs one capture at a time.

| Operation | Does | Answers |
|---|---|---|
| `start-capture` | Starts the capture with the live set as it stands. | `null` |
| `stop-capture` | Stops it, and keeps what it captured until a capture of the environment starts again. | The `steps` of the Sequence, and the live `rules` that they arm, as they were armed. |
| `save-capture` | Saves what the last capture of the environment captured as a scenario of the workspace: `scenario` names it, and `title` gives it one when the request has it. It keeps the live rules that the scenario uses. | The revision of the scenario. |

```json
{ "from": { "surface": "ui" }, "operation": "save-capture", "environment": "orders-sim", "scenario": "slow-then-refused", "title": "Slow, then refused" }
```

```json
{ "steps": [{ "name": "step-1", "until": { "after": "2s" } }, { "name": "step-2", "title": "Armed slow-produce", "arm": ["slow-produce"], "until": { "after": "3s" } }], "rules": [{ "name": "slow-produce", "selector": { "api": "Produce" }, "action": { "lie": "timing", "delay": "1s" } }] }
```

- **A start and a stop leave no revision and have no inverse.**
  The journal records each, as `capture-started` and `capture-stopped` with the surface of the request,
  and every client learns of them from the `journal-entry` of the live stream.
  The snapshot says of every environment whether it captures, as `"capturing": true`, which it leaves out while none runs,
  so a client that connects during a capture knows of it.
- **A save is several changes.**
  It checks the name of the scenario first, then keeps every live rule of the capture that the environment still holds as it was armed,
  creates the others, and creates the scenario last, each with a revision and a journal entry of its own.
  The workspace stays taken from the first check to the last write.
  A live rule that it kept before a later part failed stays a rule of the workspace.
- **A save expects nothing.** A live rule that someone changed since the capture armed it fails the save with `rule-changed`,
  so the workspace never gets a rule that nobody armed.

| Error | When | The other keys |
|---|---|---|
| `already-capturing` | `start-capture` in an environment that captures. | `environment` |
| `not-capturing` | `stop-capture` in an environment that captures nothing. | `environment` |
| `nothing-captured` | `save-capture` in an environment where no capture stopped since the last one started. | `environment` |
| `rule-changed` | A live rule of the capture changed since it armed, or went while the save looked at it. | `environment`, `rule` |
| `name-taken` | A scenario has the name, or a definition has the name of a rule of the capture. | `name`, with its kind, and the `holder` of a rule outside the workspace. |
| `does-not-fit`, `changed-outside`, `store-failed` | As for a create, of the scenario or of a rule. | `name`, with its kind, and the `reason`. |

Each also fails with `not-running` when the environment does not run.

## Undo

The control plane has no operation that undoes, and it keeps no history for it.
A surface keeps the history of its own changes, as the [UI](../domains/control-surfaces.md#undo-and-redo) does for each tab.
An undo is an ordinary operation: the inverse of the change, with the cause `undo`.
Its `expects` names the run of the change and the revision that the change left,
or the one that a later undo or redo of the same thing by the same surface left.

| A change | Its inverse |
|---|---|
| Create a definition | Delete it. |
| Update a definition | Update it to the definition before. |
| Delete a definition | Create it again. |
| Create a live rule | Delete it. |
| Update a live rule | Update it to the definition before. |
| Delete a live rule | Create it again, armed when it was armed. |
| Arm, disarm | Disarm, arm. |
| Activate a scenario, deactivate it | Deactivate it, activate it. |
| A pad press that armed a rule | Disarm it, or delete the live rule when the answer says that the press made it. |
| A pad press that disarmed a rule | Arm it. |
| A pad press that changed nothing | Nothing. The answer says so, and the surface keeps no step. |
| A pad press in hold that made a rule, and its release that disarmed it | Delete the live rule. |
| Turns of an encoder | Update the live rule to the definition before the first turn. |

A redo is the change again, with the revision that the undo left and the cause `redo`.
The redo of a pad press or a turn is no intent, because an intent expects nothing:
it arms, disarms, creates or updates the rule as the press or the turn left it.

- **The inverse restores a state, and never replays a gesture.**
  The undo of a turn of +3 is no turn of −3: an encoder stops at its bounds, and the turn may have changed less.
- **A surface reads the inverse from answers.**
  The definition before an update is the one whose revision the update expected, so a success says that the surface held the right one.
- **A definition that comes back is a new definition.**
  It has the name and the content of the one that went, and a higher revision than that one ever had.
  A change that still expects the one that went changes nothing.
- **A scenario that comes back starts again.**
  Activating it starts it at its first step, whichever step it was at.
- **A state that moved on is no state to undo.**
  When someone else changed the thing since, the inverse fails with `changed` and changes nothing.
  The surface drops the step.
- **A history ends with its run.**
  An inverse that names another run fails with `other-run`, and the surface drops its whole history.
  A process that started again armed nothing, and no undo of an earlier run arms a fault in it.
- **Some operations have no inverse.**
  Fire, a step, keep, a reload, a save, the start and the stop of an environment, of a recording and of a capture, and closing a session.
  An incident by hand, a change of the clock of a broker, and a world that someone saved or seeded.
  What they did has happened.

The [journal](../domains/observation.md#the-journal-only-grows) records an undo as a new change with its cause, next to the change it took back.

## The journal

Each environment that runs has a [journal](../domains/observation.md#journal) of its own.
The engine keeps its recent entries in memory, and the control plane hands them out as they are.

```json
{ "from": { "surface": "cli" }, "operation": "query-journal", "environment": "orders-sim", "after": 41 }
```

```json
[
  { "id": 42, "at": 4200000000, "revision": 12, "from": { "surface": "pad" }, "change": "rule-armed", "rule": "slow-order-producers" },
  { "id": 43, "at": 9700000000, "revision": 13, "from": { "surface": "ui", "cause": "undo" }, "change": "rule-disarmed", "rule": "slow-order-producers" }
]
```

| Part of an entry | Says |
|---|---|
| `id` | The [ID](identity.md#journal-entry-id) of the entry: a number that the environment counts from 1. |
| `at` | The time, in nanoseconds on the clock of the environment, as the timing of a call says it. |
| `revision` | The [revision](#revisions) that the change left. An entry of what left none, such as a firing, leaves the key out. |
| `from` | The surface that the change came from, and its cause when it has one, in the form of the `from` of a [request](#where-a-request-comes-from). The surface can be one that no request names: `step`, `lifetime` or `file`. |
| `change` | Which change it is, such as `rule-armed`. The other keys of the entry belong to the change. |

| `change` | Other keys |
|---|---|
| `rule-armed`, `rule-disarmed`, `rule-fired-by-hand` | `rule`: the name of the rule. |
| `parameter-changed` | `rule`, `parameter`, `old` and `new`. The parameter is `chance`, `every`, `delay`, `jitter`, `throttle`, `error` or `lifetime`, and both values are text. |
| `live-rule-made`, `live-rule-changed`, `live-rule-kept`, `live-rule-deleted` | `rule`. |
| `definition-created`, `definition-changed`, `definition-deleted` | `definition`: the kind and the name, such as `{ "rule": "slow-order-producers" }`. |
| `scenario-activated`, `scenario-deactivated` | `scenario`: the name of the scenario, and `step`: the step it starts at or stood at, when a step runs. |
| `step-advanced` | `scenario`, and `step`: the step that starts, which the key leaves out after the last step. |
| `incident-applied` | `incident`: the incident, with its `consequences`. |
| `recording-stopped` | `why`: `fell-behind` or `could-not-write`. The recording of the environment stopped, and nobody stopped it. It has the surface of the start of the recording, and no revision. |
| `capture-started`, `capture-stopped` | None. Someone started or stopped the [capture](#capture) of the environment. Neither has a revision. |
| `clock-speed-set` | `speed`: how many times real time the [clock of the broker](#the-clock) runs from here on, and `0` for a clock that stands still. It has no revision. |
| `clock-stepped` | `by`: the duration that someone stepped the clock by. The `at` of the entry is the time after the step. It has no revision. |

- **A query answers with the entries that the engine keeps, the oldest first.**
  With `after`, it answers with the entries that came after the entry of that ID.
  An environment that does not run has no journal, and the query fails as every command on something live does.
- **Every new entry is a `journal-entry` of the [live stream](#live-stream).**
  It reaches every client, and the entries of one environment come in the order of their IDs.
  A change of a definition comes once for every environment that runs.
- **The snapshot holds no journal.**
  A client that shows a journal reads it with a query, and takes every later entry from the stream.
  An entry can come twice that way, and the client knows it by its ID.
  A client that got a new snapshot asks for the entries after the last one it holds.
- **The IDs have no gap.**
  A client that gets an entry whose ID is not the next one knows that the engine let go of the entries in between.
- **The revision ties an entry to an answer.**
  A change answers with the revision it left, and the entry of that change holds the same one.
- **A change of the scenario is several entries with one revision.**
  An activation is `scenario-activated` and a `rule-armed` for every rule that it armed. A deactivation is a
  `rule-disarmed` for every rule that it disarmed and `scenario-deactivated`. A step is a `rule-disarmed` for every rule
  of the step that ended, `step-advanced` and a `rule-armed` for every rule of the next one.
  A step that its condition ended has the surface `step`, and a step by hand the surface of its request.
- **An incident that a rule fires on a call has the surface `step`.**
  Arming the rule was a request, and its firing on a call is none.
  The broker applies the incident before it takes its next request, and the entry is an `incident-applied` without a revision.
  An incident that someone fires by hand has the surface of that request, before the `rule-fired-by-hand` of its rule.

## An incident by hand

`apply-incident` hands one incident to the broker of an environment.
Nobody needs a rule for it: a person breaks a broker node in the UI, and a test moves a leader between two calls of its client.

```json
{ "from": { "surface": "ui" }, "operation": "apply-incident", "environment": "orders-sim",
  "incident": { "incident": "broker-goes-down", "broker": 2, "failover": true } }
```

```json
{ "incident": "broker-goes-down", "broker": 2, "failover": true,
  "consequences": [{ "incident": "leader-moves", "partition": "orders.eu/3", "to": 3 }] }
```

- **The incident is written as the action of a rule writes it**, with everything that it is about.
  A rule may leave out what its call says, such as the partition, and an incident by hand has no call.
  An incident that leaves something out fails with `incomplete`, and the reason names the key.
- **The answer is what the broker applied**: the incident with its [consequences](../domains/lies-and-incidents.md#consequences).
- **A broker that rejects the incident changed nothing.**
  The operation fails with `impossible` and the reason: the cluster has no broker 9, or the broker is down already.
  It fails with `unsupported` and the incidents that the broker cannot apply yet, as an activation does.
- **Incidents need a broker.**
  In front of a real cluster the backend rejects every incident, so the operation fails with `unsupported` there too, and the UI does not offer it.
- **Bindings by hand are an incident too.**
  `{ "incident": "acls-added", "deny": ["WRITE", "DELETE"], "resource": "topic:orders.eu" }` adds a [set of ACL bindings](../domains/acls.md#incidents), `acls-removed` takes a set away,
  and `acls-replaced` puts another set in the place of the bindings of a principal or of a resource.
  One request holds the whole set, however many entries and operations it has, and the journal records one entry for it.
  The answer holds every binding with one operation and with every part written out, as [`get-world`](#the-state-of-a-world) writes a binding.
  The set of an `acls-added` and of an `acls-removed` in the answer is [what the incident changed](../domains/acls.md#the-set-of-an-incident): the bindings that were added, or that were removed, and not the ones that the request named in vain.
  The answer to a replacement says what went and what came: its `consequences` hold an `acls-removed` and an `acls-added`, as [the scope of a replacement](../domains/acls.md#the-scope-of-a-replacement) says.
- **It is no change of what someone set.**
  The journal records it as `incident-applied`, with the surface of the request and no revision.
  The request takes no `expects`, and nothing undoes it.
  Whoever wants the broker back applies "broker comes back".
- **The stream tells it.**
  Every client gets `world-changed` for the environment, next to the entry of the journal.

## The World

An environment with a broker has a [World](../domains/world.md), and these operations read it and move its clock.
Each names an environment that runs.
In front of a real cluster each fails with `no-broker`: a real cluster holds its own truth.
Each fails with `broker-stopped` when the broker of the environment failed: its World went with it,
and whoever wants one stops the environment and starts it again.
An [incident by hand](#an-incident-by-hand) belongs to the World too.

| Operation | Takes | Answers with |
|---|---|---|
| `get-world` | An environment. | The state of its World. |
| `set-clock` | An environment, and a `speed` or a `step`. | The clock afterwards. |
| `preview-records` | An environment, a topic, a partition, an offset and a count. | The [records](#drafts) from that offset on. |
| `get-access` | An environment, and who the client is: its `client.id` or its principal, and its host. | [What the authorizer lets that client do](#access). |
| `explain-access` | An environment, who the client is, an operation and a resource. | Whether the client may, and what decided it. |
| `save-world` | An environment, and the name and the title of the new world. | The world that the workspace has now. |
| `seed-world` | A recording, the name and the title of the new world, and whether it takes the records. | The world that the workspace has now. |
| `list-worlds` | Nothing. | The worlds of the workspace. |

### The state of a World

```json
{ "from": { "surface": "ui" }, "operation": "get-world", "environment": "orders-sim" }
```

```json
{ "world": "orders-world", "cluster": "BdoTmaWXRK-i_lgFwYKMMg",
  "clock": { "now": "2026-01-01T00:03:20.000Z", "at": 200000000000, "speed": 1 },
  "authorizer": { "allow_everyone_if_no_acl_found": false },
  "principals": [{ "principal": "User:orders-producer", "client.id": "orders-producer" }],
  "acls": [{ "allow": "ALL", "resource": "topic:*", "pattern": "LITERAL", "principal": "User:*", "host": "*" },
    { "deny": "WRITE", "resource": "topic:orders.eu", "pattern": "LITERAL", "principal": "User:*", "host": "*" }],
  "topics": [{ "topic": "orders.eu", "id": "IIRwvEHWSnmOoTQDJ1KZNw", "acls": [0, 1],
    "records": { "source": "virtual", "existing": 100000000, "arriving": "50/s", "format": "avro" },
    "partitions": [{ "partition": 0, "leader": 1, "epoch": 0, "replicas": [1, 2, 3], "in_sync": [1, 2, 3],
      "log_start": 0, "end": 16666700 }] }],
  "groups": [{ "group": "analytics-etl", "protocol": "classic", "epoch": 4, "members": 2, "coordinator": 2,
    "committed": [{ "partition": "orders.eu/0", "offset": 16666000 }] }] }
```

| Part | Says |
|---|---|
| `world`, `cluster` | The name of the world definition that the World started from, which the key leaves out for a World that started [empty](../domains/world.md), and the ID of its cluster. |
| `clock` | [The clock](#the-clock) of the environment. |
| `authorizer` | Whether the cluster has an [authorizer](../domains/acls.md#the-authorizer), and its `allow.everyone.if.no.acl.found`. The key is left out for a cluster without one, and so are `principals` and `acls`. |
| `principals` | [Who the World takes its clients for](../domains/acls.md#the-principals-of-a-world), as its definition wrote them and in its order. The key is left out for a World without them. A client that shows them holds no `client.id` against an entry itself: [`get-access`](#access) says who one client is. |
| `acls` | Every [ACL binding](../domains/acls.md#writing-a-binding) of the World, each with one operation and with every part written out, in the order in which a [saved world](../domains/world.md#saving-a-world) writes them. A topic and a group each name the bindings that cover them, by their places in this list, counted from zero. |
| `topics` | Every topic, with its ID, where its `records` come from, and its partitions. The `source` is `virtual`, `file`, `recording` or `produced`, next to what that source says: the `existing`, `arriving` and `format` of virtual records, the `file` and `format` of a data file, and the ID of a `recording`. |
| `partitions` | For each partition: its leader, which the key leaves out while it has none, its leader epoch, its replicas, the ones in sync, and where its log starts and ends. |
| `groups` | Every group: its protocol, `classic` or `consumer`, which the key leaves out while the group never had a member, its generation or group epoch, how many members it has, its coordinator, and its committed offsets. |

- **The brokers are not here.**
  They belong to the [backend](#resources) of every environment, real or simulated, and `get-backend` answers with them:
  each broker with its ID, its state, the address of its listener, and its address in the real cluster when it has one:
  `{ "broker": 2, "state": "live", "listener": "127.0.0.1:9094", "address": "kafka-2.staging:9092" }`.
  A broker of a real cluster is always live there: nothing of GaslightMQ changes its state.
  A node of a World is `live`, `unresponsive` or `down`, and one that is down has no listener: its endpoint is closed.
- **The view is the control plane's own.**
  `control_api` holds these types, and shares none with the crate of the World, which [the browser never builds](crates.md#what-compiles-to-webassembly).
- **Reading changes nothing**, and it waits for no call of a client.
- **`world-changed` says when to ask again.**
  The stream sends it for an environment when something changed there that is no offset:
  an incident, a topic, the partitions of a topic, a leader, the state of a broker, the members of a group, an ACL binding, or the clock.
  It names the environment and holds no state, as [every change](#where-the-changes-come-from) does.
  Offsets move with every Produce and with every tick of an arriving topic, and no message says so:
  a client that shows them asks `get-world` again with every `stats`, for as long as it shows them.

### Access

`get-access` and `explain-access` ask the [authorizer](../domains/acls.md) of a World, on behalf of a client that is not there.

```json
{ "from": { "surface": "ui" }, "operation": "get-access", "environment": "orders-sim",
  "client": "orders-producer", "host": "10.0.4.27" }
```

```json
{ "principal": "User:orders-producer",
  "cluster": ["CREATE", "ALTER", "DESCRIBE", "CLUSTER_ACTION", "DESCRIBE_CONFIGS", "ALTER_CONFIGS", "IDEMPOTENT_WRITE"],
  "topics": [{ "topic": "orders.eu", "operations": ["READ", "CREATE", "DELETE", "ALTER", "DESCRIBE", "DESCRIBE_CONFIGS", "ALTER_CONFIGS"] }],
  "groups": [{ "group": "analytics-etl", "operations": ["READ", "DELETE", "DESCRIBE", "DESCRIBE_CONFIGS", "ALTER_CONFIGS"] }] }
```

```json
{ "from": { "surface": "ui" }, "operation": "explain-access", "environment": "orders-sim",
  "client": "orders-producer", "host": "10.0.4.27", "may": "WRITE", "resource": "topic:orders.eu" }
```

```json
{ "principal": "User:orders-producer", "allowed": false, "decided_by": "binding",
  "binding": { "deny": "WRITE", "resource": "topic:orders.eu", "pattern": "LITERAL", "principal": "User:orders-producer", "host": "*" } }
```

A request says who the client is in one of three ways.

| The request names | The authorizer answers for |
|---|---|
| `client` | A client that sends this `client.id`: the principal that [the World gives it](../domains/acls.md#the-principals-of-a-world), and `User:ANONYMOUS` when it gives none. |
| `principal` | This principal, whichever `client.id` makes a client it, and also when none does. |
| Neither | A client that sends no `client.id`, which is `User:ANONYMOUS`. |

| `decided_by` | Says |
|---|---|
| `binding` | A binding matched: a `DENY`, or an `ALLOW` with no `DENY` beside it. `binding` holds it. |
| `no-match` | Bindings cover the resource, and none matches this client and this operation. The client may not. |
| `no-binding` | No binding covers the resource, and `allow.everyone.if.no.acl.found` decided. |
| `no-authorizer` | The cluster has no authorizer, so the client may. |

- **`get-access` answers with the [authorized operations](../domains/acls.md#authorized-operations)** of the cluster, of every topic and of every group, as the broker would name them in an answer to that client.
  They are the same bits, written as the names of their operations, so the UI shows what the client is told.
  A cluster without an authorizer answers with every operation of each kind.
- **Both answers name the principal that the authorizer answered for.**
  A request with a `client` learns from it whom the World takes that client for.
  The control plane asks the World, so no client of it holds a `client.id` against a pattern itself.
- **A principal does not have to be one that the World gives.**
  The authorizer decides on what a binding names, so a request may ask about a principal before any `client.id` makes a client it.
- **The host is an address, as a [client](#clients) has one.**
  A request without a host asks for a client whose host the broker does not know: only a binding for every host matches it.
- **`explain-access` asks one question, as a call would ask it.**
  `may` is the operation, and `resource` the resource, [written as in a binding](../domains/acls.md#writing-a-binding).
  The resource does not have to be there: the authorizer decides on names.
  An `ALLOW` that allows by implying, as `WRITE` implies `DESCRIBE`, is the `binding` of the answer.
- **Neither is a call, and neither changes anything.**
  No node is asked, the journal records nothing, and both read while a node is down.
- **Both fail as every operation on a World does**: with `not-running`, `no-broker` and `broker-stopped`.
- **A question that does not read fails with `does-not-read`**, and the reason names the key and what is wrong with it:
  a `resource` without a kind that Kafka has, or without a name where its kind needs one, a `may` that is no operation of Kafka, a `host` that is empty,
  a `principal` without a colon, and a request that names both a `client` and a `principal`.
  `get-access` fails the same way for who its client is.
  An operation that Kafka does not support for the kind of the resource is a question still, and the authorizer answers it.
- **`world-changed` says when to ask again**, as for the state of the World.

### The clock

```json
{ "from": { "surface": "ui" }, "operation": "set-clock", "environment": "orders-sim", "speed": 10 }
```

```json
{ "now": "2026-01-01T00:03:20.000Z", "at": 200000000000, "speed": 10 }
```

| Part | Says |
|---|---|
| `now` | The instant of the clock in UTC: the `start` of the world and the time that the clock has run. |
| `at` | The time that the clock has run, in nanoseconds, as the `at` of a [journal entry](#the-journal) and the timing of a call say it. |
| `speed` | How many times real time the clock runs. `0` is a clock that stands still. |

- **A request sets the speed, or steps the clock, and never both.**
  `"speed": 0` pauses the clock, and `"speed": 1` lets it run as real time does.
  `"step": "30s"` moves it forward by that duration at once, whether it runs or stands still.
  A speed is a whole number, and a step is longer than nothing.
- **A step skips nothing**, as [the clock of a broker](backends.md#simulated) says.
  The operation answers once the clock stands at its new time.
- **The journal records both**, as `clock-speed-set` and `clock-stepped`, with the surface of the request and no revision.
  Nothing undoes a change of the clock: time that passed has passed.
  Whoever paused the clock lets it run again.
- **Every client hears of it**, as a `world-changed` of the environment.

### Saving and seeding a world

`save-world` writes [the World of an environment](../domains/world.md#saving-a-world) as a new world definition,
and `seed-world` writes one [from a recording](../domains/world.md#seeded-from-a-recording).

```json
{ "from": { "surface": "ui" }, "operation": "seed-world", "recording": "staging-proxy.2026-11-21T14-02-11.527Z",
  "name": "staging-copy", "title": "Staging, as recorded on 21 November", "records": true }
```

```json
{ "world": "staging-copy", "title": "Staging, as recorded on 21 November", "revision": 31, "records": true }
```

- **Both create a definition, and neither overwrites one.**
  A name that a world of the workspace has fails with `name-taken`.
  A workspace that is [read-only](storage.md#read-only-workspaces) refuses with `read-only`, and a file that is there already with [`changed-outside`](storage.md#the-check-before-a-write).
  A store that did not write fails with `store-failed`, and the reason.
- **A save fails as every operation on a World does.**
  An environment that does not run fails with `not-running`, one in front of a real cluster with `no-broker`, and one whose broker failed with `broker-stopped`.
  A World that no longer reads as a world of the workspace fails with `does-not-fit`, and the reason says what does not fit:
  it started with a template whose file is gone since.
- **The new world is a definition like every other.**
  It has a [revision](#revisions), the journal of every environment that runs records `definition-created`, and the stream tells it.
- **A world travels by its name.**
  The control plane carries no world definition: no operation creates, updates or reads one.
  A person writes a world as a file, and a [reload](#reloading) takes it in.
  `list-worlds`, the snapshot and `definition-changed` hold the name, the title and the revision of a world, and nothing of its content.
- **A world that is created is not deleted here.**
  No operation deletes a world, so nothing undoes a save or a seed.
  Whoever wants it gone deletes its file and reloads.
- **`records` of a seed asks for the records.**
  The answer says whether the world got them: a recording that is [metadata-only](storage.md#privacy) holds none, and the seed then writes the structure alone.
  A recording that the storage does not have fails with `no-recording`.
  One that the storage has and does not hand out fails with `store-failed`, and the reason: this build cannot read it, or the readers of the process hold as much memory as they may.
- **A seed needs no environment.**
  It reads a recording of the process, whichever environment wrote it and whether that one still runs.
  A recording that still runs seeds what it holds until the request.

## Clients

`list-clients` answers with the clients that an environment has seen.
A client is a [client context](../domains/session.md#client-context): one `client.id` on one host, over all its connections.

```json
{ "from": { "surface": "ui" }, "operation": "list-clients", "environment": "orders-sim" }
```

```json
[{ "client": "order-ingest", "host": "10.0.4.27",
   "software": "apache-kafka-java 3.8.0",
   "group": ["order-ingest-v2"], "member": ["consumer-1-0f3a"], "connections": [7, 9, 12],
   "calls": { "Produce": 1204, "Metadata": 14, "ApiVersions": 3 },
   "topics": ["orders.eu", "orders.us"] }]
```

| Part | Says |
|---|---|
| `client`, `host` | The `client.id` and the host of the client. A client that sends no `client.id` leaves the key out. |
| `software` | The client software that one of its sessions named. |
| `group`, `member`, `instance`, `transactional_id` | What its sessions [learned](../domains/session.md#client-context): a list of each, since a client can name several, left out until one did. |
| `connections` | The connection numbers of its open [sessions](#resources). The session of each says its endpoint. |
| `calls` | How many calls it made of each API, since the environment saw it first. |
| `topics` | The topics that its calls named, in the order of their names. |

- **A client is there as long as its context is.**
  It leaves the list a while after its last session closed, when the engine lets go of the context.
- **The topics of a client are bounded.**
  The environment keeps as many topics for a client as its configuration says, and lets go of the one seen longest ago.
- **Nothing about a client is a change.**
  The list has no revision, the journal records none of it, and no message of the stream carries it.
  A client that shows the list asks again when a session opens, is identified or closes, and with every `stats`.

## Drafts

A control surface holds none of the engine's logic.
It shares the engine's definition types,
and it asks the control plane for whatever needs the engine's behaviour.
See [what compiles to WebAssembly](crates.md#what-compiles-to-webassembly).

Three operations answer while someone is still typing.
They change nothing: no file, no rule and no live state.

| Operation | Takes | Returns |
|---|---|---|
| **Query with a draft selector** | A recording, and a selector definition that nobody saved yet. | The calls the draft matches, and their count over the whole recording. |
| **Parse a ⌘K sentence** | An environment that runs, and the text typed so far. | The rule definition the sentence gives, the completions for the next word, and what the parser could not read. The sentence knows the names of the workspace and those that the traffic of the environment has seen. |
| **Preview records** | A topic and a partition of the World, an offset and a count. | The records from that offset on, decoded with the topic's [schema](../domains/world.md#schemas). |

The engine answers from the whole recording and the whole workspace.
A browser only holds a window of both, so it cannot give these answers itself.

A preview reads the log of a partition as a consumer would, without being one:
no call happens, no session opens, and no recording and no journal holds it.

```json
{ "from": { "surface": "ui" }, "operation": "preview-records", "environment": "orders-sim",
  "topic": "orders", "partition": 0, "offset": 30000000, "count": 1 }
```

```json
{ "log_start": 0, "end": 33333334,
  "records": [{ "offset": 30000000, "timestamp": "2025-09-07T06:13:21.000Z", "virtual": true, "key": "order-90000000",
    "value": { "id": "order-90000000", "customer": "globex", "amount": 233, "placed_at": 1757225601000 } }] }
```

- **A value is decoded when its topic says how.**
  A topic with a [format](../domains/world.md#schemas) gives the value as JSON.
  A value of a topic without one, and a value that does not decode, is given as text when it is UTF-8, and as `{ "bytes": "…" }` in Base64 when it is not.
  A key is given the same way, and so is the value of a header.
- **`virtual` says whether the broker made the record up** or holds it, and a record that it holds leaves the key out.
- **A timestamp is an instant in UTC.**
  A client writes any timestamp it likes: one before 1970 is given as the start of 1970, and one after the year 9999 as the last instant of that year.
- **Headers come in their order**, each as `{ "key": "trace-id", "value": "4bf92f35" }`, and a record without them leaves `headers` out.
- **An offset outside the log gives no record.**
  The answer still holds where the log starts and ends, so the surface offers an offset that is there.
- **An answer holds as many records as it was asked for**, and at most as many as `world.preview_records` of the process says, `100` until someone sets it.
- **A topic or a partition that the World does not have** fails with `unknown-partition`.

### Querying a recording

Two operations read a recording, and neither changes anything.

| Operation | Takes | Returns |
|---|---|---|
| `query-recording` | A recording, a `selector`, and a `draft` and a `skip` when the client has them. | `matched`, the count of the calls of the whole recording that the selector matches, and `calls`, the matched calls in the order of the recording behind the first `skip` of them, each with its verdict and its explanation. |
| `get-recording-index` | A recording, and a `filter` when the client has one. | The [index](../domains/observation.md#index) under the filter: how many calls the filter leaves, and a facet for every field that the process groups by, each with its values, their calls and the patterns they suggest. |

- **A selector is saved or a draft.**
  `selector` names a selector of the workspace, or holds inline conditions: a filter that someone built on the index.
  `draft` is a selector definition that nobody saved yet.
  It stands in the workspace for the selector of its name while the query resolves `selector`,
  so a query that names the draft tests it, and one that names a selector that includes it tests what the edit does there.
  A selector that does not resolve fails with `does-not-fit`.
- **An answer holds a page.**
  The count covers the whole recording, and `calls` holds as many as `recordings.query_calls` says, `100` until someone sets it.
  A client that wants the calls behind them asks again with `skip` at the number it has.
  The recording only grows, so the pages of a recording that ended never move.
- **A query reads a little.**
  The engine streams only the stretches whose [summaries](recording-storage.md#summary) can hold a call that the selector matches, reads no frame,
  and decides every call there as a rule would.
- **The engine is busy reading, or it answers.**
  When the readers of the process hold as much memory as their budget allows, the reading is refused at once with `busy`,
  whose reason names the budget and its property, and the client asks again.
  Nothing waits for memory.
- **A recording that runs** is read as far as its environment handed calls over until the request.
- **Damage is counted.** The entries that a storage could not read, because they are damaged, are left out,
  and `unreadable` says how many. An answer without damage leaves `unreadable` out.

```json
{ "from": { "surface": "ui" }, "operation": "query-recording", "recording": "orders-sim.2026-11-21T14-02-11.527Z",
  "selector": "order-producers", "draft": { "name": "order-producers", "match": { "api": "Produce", "topic": "orders.*" } } }
```

```json
{ "matched": 1204, "calls": [ … ] }
```

The control plane holds its own view of the index, so the UI renders it without the crate that builds it:
`{ "calls": 3, "facets": [{ "field": "topic", "values": [{ "value": { "topic": "orders.eu" }, "calls": 2 }], "patterns": [{ "pattern": "orders.*", "values": 2, "calls": 3 }] }] }`.

A parsed sentence is only a rule definition.
The surface creates the live rule with the `rules` resource.
The CLI and tests use the same three operations.

## Live stream

The WebSocket streams:

| Message | Carries |
|---|---|
| **Present** | The ID of the [presence](#presence) of this client. It is the first message, and comes once. |
| **Snapshot** | The full state, sent when a client connects: the [run ID](identity.md#run), every definition of the workspace, with a world [by its name](#saving-and-seeding-a-world), the workspace as a whole (when it [writes back](storage.md#saving), whether it is [read-only](storage.md#read-only-workspaces), and what waits for a save), and every environment that runs with its backend, its rules, its sessions, its scenario, the recording that it writes and whether it captures. Whatever has a revision comes with it. It holds no [journal](#the-journal). |
| **Call** | One call event: request summary, verdict and explanation. |
| **Stats** | Matches, firings and remaining budget per rule, calls per API, and calls per open session, at a fixed interval. |
| **Rule changed, removed** | A rule of an environment changed state, or a live rule was made or changed its definition, with its revision. A live rule left its environment: someone deleted or kept it. |
| **Definition changed, deleted** | Someone created, updated or deleted a definition of the workspace, through the control plane or with a [reload](storage.md#reloading). A change holds the revision of the definition. |
| **Workspace changed** | What waits for a [save](#saving) changed: an edit of a workspace that writes on save, a save, or a reload. It holds the workspace as the snapshot does. |
| **Scenario changed** | The active scenario changed, or advanced a step, with its revision: `{ "active": { "scenario": "leader-election", "step": "warm-up" }, "revision": 12 }`, which leaves `active` out while no scenario is active. |
| **Recording started, stopped** | A recording of an environment began or ended, and why it ended when nobody stopped it. |
| **World changed** | Something changed in the cluster of an environment that is no offset: an incident changed the World, a client changed a topic or a group, or someone changed the clock of the broker. It names the environment, and the client asks for the World. |
| **Session opened, identified, software named, closed** | Session lifecycle. The client software comes with the identification, or later with the first `ApiVersions` request that names it. |
| **Journal entry** | Something changed in an environment: the [entry](#the-journal) of its journal, with its ID, the time, the revision that the change left, and the surface and the cause that it came from. |
| **Environment started, stopped** | An environment came up, with its backend, its rules and its sessions, or went down. |
| **Following** | The last subscription of this client is in force: the server sends every call it names from here on. |
| **Subscription refused** | The last subscription of this client cannot be followed, and why. The client follows no calls. |

A message about something live names its environment.
A client that applies every message to the snapshot holds what the process holds.

Clients can subscribe to call events with a selector,
so a UI that only shows `orders.*` does not receive every call.
A client follows the calls of one environment at a time, and no calls until it subscribes.
A new subscription replaces the one before it.
A selector without conditions follows every call.
Every other message reaches every client, except two: the presence of a client and the answer to a subscription reach the client that they are about.

## Over the network

`control_server` serves the control plane, and `control_client` speaks to it.
The server listens on one address: `127.0.0.1:7092`, until its configuration names another.
Every body and every frame is JSON, and it is the `serde` form of a type of `control_api`.
No other form exists, so a client in the browser and one on a native target send the same bytes.

| What | Where |
|---|---|
| An operation | `POST /api/operations` |
| The live stream | `GET /api/stream`, which upgrades to a WebSocket |
| The live stream of a client that comes back | `GET /api/stream?presence=9f86d081884c7d659a2feaa0c55ad015`, with the ID of the [presence](#presence) that it was |
| The [health](#health) of the process, for a probe | `GET /health` |

The server serves the [UI](crates.md#what-compiles-to-webassembly) on the other paths, so the page and the control plane share one origin.

| A `GET` of | Gets |
|---|---|
| A path that names a file of the UI | The file, with a tag of its content, so a browser that holds it gets `304 Not Modified`. |
| Any other path | The page of the UI, which opens the view of that path, such as `/rules`. |
| A path below `/api` that the control plane does not serve | `404 Not Found`. |

Every other method on those paths is `405 Method Not Allowed`.
A release build of the server holds the files of the UI, so the UI ships with the binary.
A build without them serves a page that says how to build them.

### The address of a control plane

A client names its control plane with one URL, a `ControlPlaneAddress`: `http://127.0.0.1:7092`, or `https://gaslight.example.com`.

| The address | An operation goes to | The live stream opens at |
|---|---|---|
| `http://127.0.0.1:7092` | `http://127.0.0.1:7092/api/operations` | `ws://127.0.0.1:7092/api/stream` |
| `https://gaslight.example.com` | `https://gaslight.example.com/api/operations` | `wss://gaslight.example.com/api/stream` |

- **The scheme is `http` or `https`.**
  An address with another scheme is a `ControlPlaneAddressError::WrongScheme`.
  An address made from a socket address is `http`.
- **The stream is encrypted when the address is.**
  The stream of an `https` address is `wss`, and the one of an `http` address is `ws`.
  A browser opens no plain stream from a page that it loaded over `https`, so nothing else would work there.
- **The UI takes the origin of its page.**
  A page that the browser loaded from `https://gaslight.example.com/rules` has the control plane `https://gaslight.example.com`.
  A page whose origin is no address of a control plane, such as a file that someone opened, opens no stream:
  it shows why, with what is wrong with the origin.
- **In the browser, the browser encrypts.**
  The client sends through the browser's own fetch and WebSocket.
  The browser decides whom it trusts, and tells a page nothing about it: a certificate that it refuses is an `Unreachable`.
- **A native client trusts the authorities of its machine.**
  It encrypts an `https` address itself, with TLS 1.2 or 1.3, and with the [crypto provider](crates.md#the-crypto-provider-of-a-build) of its build.
  Whom it trusts and what it refuses is the same with either provider.
  It takes a certificate that an authority signed which its machine trusts, that is valid now, and that names the host of the address.
  No property turns one of these checks off.
- **`authorities` names other authorities.**
  It is a property of the configuration of a native client, a `CertificateAuthorities`, and none by default.
  A client that has it trusts those authorities alone, and not the ones of its machine.
  A certificate that signed itself is its own authority, so a client trusts it by naming it.
  The property does not exist in the browser, which asks nobody.
- **The client reads no file.**
  A `CertificateAuthorities` is made from the text of certificates in PEM, by whoever configures the client.
  Text that holds no certificate is a `CertificateAuthoritiesError::Empty`, and a certificate that does not read is a `CertificateAuthoritiesError::Malformed` with a `reason`.
  The value keeps its text, and hands it out again.
  Both types are types of `control_client`, in its module `authorities`, on native targets alone: see [what `tls` offers](crates.md#the-crypto-provider-of-a-build).
- **The authorities of the machine are read when the client is made.**
  `ControlClient::new` reads them once, when the address is `https` and the configuration names no `authorities`.
  It reads none for an `http` address, and none when `authorities` is there.
  A client is made without an error, as before, and connects when it first sends.
  When the machine does not hand its authorities out, the client is made all the same and trusts nobody: every operation and every stream ends with `NotTrusted`, without a connection, and the reason is `the authorities of the machine cannot be read: …`, with what the machine said.
  A client of an `http` address never fails for them, because it never reads them.
  The authorities of the machine are those that its system holds: the keychain of the system on macOS, and the bundle of certificates of the distribution on Linux.
  On both, the variable `SSL_CERT_FILE` names a file of certificates in PEM, and `SSL_CERT_DIR` directories of them, that the client reads in place of those of the system, as programs that use OpenSSL do.
  So a container that trusts a private authority names its file there, or `gmq` names it with `--control-ca`.
- **The binary carries no authorities.**
  A machine that has none trusts nobody, and every call to an `https` address ends with `NotTrusted` until the configuration names authorities.
  The image is such a machine, and its [health check](#health) needs none.
  Whoever runs `gmq` in the image against an `https` address mounts the certificates and names them with `--control-ca`.
- **A certificate that the client does not take is `NotTrusted`.**
  `SendError` and `StreamError` each get the variant `NotTrusted { reason }`:
  `the control plane is not trusted: …` and `the live stream is not trusted: …`.
  The reason is what was wrong with the certificate: no authority that the client trusts signed it, it is not valid now, or it names another host.
  A caller does not try again: the same certificate comes back.
  Every other failure of an encrypted connection is `Unreachable`, as it is for a plain one.
  The words of a test hold a `SendError` or a `StreamError`, so they carry the variant as it is.
  It never comes in the browser: a certificate that the browser refuses is an `Unreachable` there.
- **The client goes to the address, and nowhere else.**
  It follows no redirect: an answer that sends it to another address is no answer of the control plane, and is an `Unreadable`, so an operation for an `https` address never goes on to an `http` one.
  It takes no proxy from the variables of its environment, such as `HTTPS_PROXY`, `HTTP_PROXY` or `NO_PROXY`: it connects to the host of the address itself.
  It sends every request and every message of the stream at once, without waiting to fill a packet.
- **The client has no property of the protocol.**
  Whoever ends the encryption picks the lowest version and the ciphers, and the client takes what it offers of TLS 1.2 and 1.3.
  The handshake is part of the wait for an answer, so the `request_timeout` covers it.

| What `gmq` takes | Variable | Default | Sets |
|---|---|---|---|
| `--control` | `GMQ_CONTROL` | `http://127.0.0.1:7092` | The address of the control plane that `gmq health` and `gmq reload` ask, `http` or `https`. |
| `--control-ca` | `GMQ_CONTROL_CA` | None: the authorities of the machine. | A file of certificates in PEM: the `authorities` of the client of `gmq health` and `gmq reload`. A relative path is below the directory that the command runs in. |

`gmq` reads the file of `--control-ca` once, before it asks, also for an `http` address, where nothing uses it.
A `GMQ_CONTROL_CA` that is empty names no file, as one that is not set.
`HealthError` and `ReloadError` each get two variants, and the command exits with a failure:

| Variant | Means |
|---|---|
| `AuthoritiesUnread { path, reason }` | The file does not read. `reason` is what the system said. |
| `InvalidAuthorities { path, error }` | The file reads, and holds no certificate authorities. `error` is the `CertificateAuthoritiesError`. |

The tests. Every test that encrypts is in `tls`, in `control_client` or in one test of `gmq`, and runs with the default provider in `just test` and with the other one in `just test-ring`: see [the crypto provider of a build](crates.md#the-crypto-provider-of-a-build).

- **The address**, in `control_client`. `https` reads, keeps its port and its path, and gives a `wss` stream; any other scheme than `http` and `https` is a `WrongScheme`.
- **The authorities**, in `tls` and in `control_client`. Text with one certificate and with several reads; text without one is `Empty`; a certificate that is cut off is `Malformed`.
- **A real client over `https` and `wss`**, in `control_client`.
  The scripted control plane of its tests accepts encrypted connections, with a certificate that the test makes for `127.0.0.1`.
  A `ControlClient` with the address `https://127.0.0.1:<port>` and that certificate as its `authorities` sends `check-health` and gets the answer, and opens the live stream and gets its presence and its snapshot.
- **A certificate that the client does not trust**, in `control_client`.
  The same client without `authorities`, and one whose `authorities` hold another certificate, each get `SendError::NotTrusted` and `StreamError::NotTrusted`.
  So does a client with the right `authorities` when the certificate of the control plane names `gaslight.example.com` alone, and the client reaches it as `https://127.0.0.1:<port>`.
- **An `https` address where nothing encrypts**, in `control_client`.
  A client with an `https` address of the plain scripted control plane gets `Unreachable`, at once and not after its timeout.
- **What was wrong with a certificate**, in `tls`.
  A connection to a server whose certificate no authority of the client signed gives a reason, and so does one whose certificate names another host; a connection to a server that does not encrypt gives none.
- **A real server behind a proxy**, in `control_server`, with the default provider alone, because `control_server` has no provider to pick.
  The test starts the server, and in front of it a proxy that the test file holds: it accepts encrypted connections and carries the bytes to the server and back.
  A `ControlClient` reaches the server through it over `https` and `wss`. It stands in for the reverse proxy of a deployment.
- **`gmq`**, in its test `control_over_https`. It starts the binary, puts the same kind of proxy in front of its control plane, and runs `gmq health --control https://127.0.0.1:<port> --control-ca <file>`: it prints the environments and exits with success. Without `--control-ca` it exits with a failure that says that the control plane is not trusted. A file without a certificate is an `InvalidAuthorities`, and a file that is not there an `AuthoritiesUnread`, for an `http` address too.
  On a machine that does not hand its authorities out, `gmq health` of the `https` address fails with `the authorities of the machine cannot be read`, and `gmq health` of the `http` address of the same control plane succeeds: it reads no authorities.
- **The test libraries stay plain.** `test`, `testcontainers` and the facade start a control plane that speaks plain HTTP, so their clients need no authorities, and nothing of them changes but the features of the provider that they pass on.
- **Each test makes its certificate.**
  A test makes a key and a certificate that signs itself when it runs, and builds the server that holds it with the provider that `tls` hands out, so [no test names a provider](crates.md#the-crypto-provider-of-a-build).
  The repository holds no certificate and no key, so nothing expires and nothing looks like a leaked secret.
- **No test runs a browser.**
  What the UI decides is the address of its page, and tests cover that without one.

### Behind a reverse proxy

The server speaks plain HTTP and WebSocket.
A reverse proxy in front of it can hold a certificate and serve the control plane and the UI over `https`.

- **The proxy ends the encryption.**
  It holds the certificate, speaks `https` and `wss` with the clients, and plain HTTP and WebSocket with the server.
  Clients name the address of the proxy.
- **The proxy serves the control plane at the root of a host.**
  It forwards every path as it is: `/`, the files of the UI, the paths of its views, `/api` and `/health`.
  It adds no prefix and takes none away.
- **The proxy passes the upgrade.**
  `GET /api/stream` upgrades to a WebSocket, and the proxy carries that connection for as long as it is open.
- **The server knows nothing of the proxy.**
  It reads no `Host`, no `Origin` and no forwarded header, and it writes no URL of its own and no redirect.
  No property says that a proxy is there, and `gmq start` prints where the server listens, and not the address of the proxy.
- **The proxy reaches the server where it listens.**
  That is `control.listen`: the loopback by default, which a proxy on the same machine reaches.
- **The pings keep the stream open.**
  The server pings every client at its `ping_interval`, so a proxy that closes a silent connection needs a limit above that interval.
- **A proxy may change the tag of a file.**
  A proxy that packs the files of the UI can change their tags.
  The browser then gets a file again that it holds, and nothing else changes.
- **Not below a path.**
  A proxy that serves the control plane as `https://tools.example.com/gaslightmq/` does not work for the UI:
  the UI takes the origin of its page, and asks for its files and for `/api` at the root of it.
- **The health check of the image stays plain.**
  `gmq health` in the container asks [its own process](#health) over the loopback.
- **`gmq` reaches the proxy as any client does.**
  `gmq health --control https://gaslight.example.com` trusts the authorities of the machine it runs on, and `--control-ca` names others, such as the authority of a proxy that signs its own certificates.

### Operations

A request is one `POST /api/operations`.
Its body is one object, an `OperationRequest`: an `AnyOperation`, with [where the request comes from](#where-a-request-comes-from) next to its keys.
`{ "from": { "surface": "cli" }, "operation": "arm-rule", "environment": "orders-sim", "rule": "slow-order-producers" }`.
The status of the response says what its body is.

| Status | The body is |
|---|---|
| `200 OK` | The answer of the operation, in the form of its `Answer`. An answer of `()` is `null`. |
| `422 Unprocessable Content` | The error of the operation, in the form of its `Error`. |
| `501 Not Implemented` | A `RequestError::NotServed`: the process does not serve the operation yet. |
| `400 Bad Request` | A `RequestError::Unreadable`: the body is larger than the server takes, it is no operation that the server knows, it does not say where it comes from, or it claims a surface that the engine names itself. |

A client knows which operation it sent, so it reads `200` with the type of the answer and `422` with the type of the error.
A `RequestError` is the same for every operation, and its `error` key names the variant.
The server answers every request to `/api/operations` with one of these four.
An answer takes as long as its operation: a start waits until the environment accepts connections.

### The live stream

A client opens the stream with `GET /api/stream`, which upgrades to a WebSocket.
Every frame is a text frame.

| Direction | Each frame is |
|---|---|
| Server to client | One `StreamMessage`. |
| Client to server | One `Subscription`. |

- **The presence comes first, and the snapshot next.**
  The first message is a `present`, with the ID of the [presence](#presence) of the client.
  It is the presence that the query of the stream names, when the server still holds that one, and a new one otherwise.
  A query that names no presence, or what is no ID of one, belongs to a client that is new.
  The second message is a `snapshot`, and every message after it is a change, a call or the answer to a subscription.
- **A message is a state, not a difference.**
  A change says what a rule, a definition or an environment is now.
  A change can repeat what the snapshot holds already, and applying it again changes nothing.
  A call, what happens to a session and a `journal-entry` are no states: each says what happened, once.
- **The later revision is the newer state.**
  A client that already holds a later revision of a thing, from the answer to its own change, drops a message that brings an earlier one.
- **A snapshot that names another run is another process.**
  The client drops what it held, its [undo history](../domains/control-surfaces.md#the-history-of-a-tab) included.
- **A client that falls behind gets a new snapshot.**
  The server keeps a backlog of changes for every client, as large as its configuration says.
  A client that falls further behind would miss changes, so the server sends it a new `snapshot` and goes on from there.
  Calls do not count: a client that falls behind the calls of its environment misses the oldest of them.
- **A rule of the workspace follows its definition.**
  A `definition-changed` of a rule gives the rule that definition in every environment that runs, with the state it has there.
  Its revision in an environment is the later of the two: the one of the message, and the one that the rule had there.
- **Every subscription gets an answer.**
  A subscription that the server follows gets a `following` with the subscription,
  and the client gets every call it names from that message on, and none before it.
  A subscription to nothing gets one too: the client follows no calls from there.
- **A subscription that cannot be followed is refused.**
  A frame that is no subscription, an environment that does not run and a selector that the workspace does not have
  each get a `subscription-refused` that says what was wrong.
  The client then follows no calls, as after a subscription to nothing.
- **A subscription ends with its environment.**
  When the environment stops, the client follows no calls, and the `environment-stopped` says so.
- **The server ends the stream with a close frame.**
  It closes with `1001 Going Away` when it stops,
  and with `1011 Internal Error` when the workspace cannot be read for a snapshot, with what the store said as the reason.
  It closes with `1011` too when the system gives no randomness for the ID of a presence.
- **The server pings the client, and the client answers.**
  A ping and its answer are the ping and the pong of the WebSocket, and no message of the stream.
  The server ends the stream of a client that [went silent](#presence), without a close frame.
  A client that stops reading its stream answers no ping, so the server takes it for gone.
- **A client can end the stream with a close frame.**
  The server notes that the client left, and only then lets go of the connection.
  A client that waits for the connection to close therefore knows that the grace period of its presence has begun.
  A connection that breaks without a close frame ends the stream the same way.

### Where the changes come from

The server follows the changes of the host, whoever makes them: an operation of the control plane, a pad,
a rule that a firing spent or whose lifetime ended, a client that connects or leaves, or `gmq` itself.
Each change names what changed, and the server sends the state that thing has when it sends the message.
A change whose subject is gone again by then sends nothing, because a later message says that it went.

| The host tells | The server sends |
|---|---|
| An environment started or stopped. | `environment-started` with what runs in it, or `environment-stopped` once its sessions closed. |
| A definition changed through the host, or went. | `definition-changed` with the definition, or `definition-deleted`. |
| A reload changed definitions. | `definition-changed` or `definition-deleted` for each of them, and `rule-changed` for every armed rule that follows its definition. |
| A rule armed or disarmed in an environment, or a live rule was made or changed. | `rule-changed` with the rule and its state. |
| The scenario of an environment was activated or deactivated, or advanced a step. | `scenario-changed` with where the scenario stands, and its revision. Every rule that the change armed or disarmed is a `rule-changed` too. |
| A live rule left its environment. | `rule-removed`. Keeping a live rule sends `rule-removed`, `definition-changed` and `rule-changed`, in that order. |
| A session opened, was identified, named its software, or closed. | The message of the session. |
| The journal of an environment got an entry. | `journal-entry` with the entry, as the journal holds it. It comes beside the messages of the change that it records, before or after them. |
| The cluster behind an environment changed, or its clock. | `world-changed` with the environment. Several changes in a row can come as one message. |
| A recording of an environment started, or ended. | `recording-started` with the ID of the recording, or `recording-stopped` with its ID and, when it stopped by itself, `why`. The end of a recording that the stop of its environment ends comes before `environment-stopped`. |

A rule of the workspace that someone creates sends `definition-changed` alone: every environment holds it, disarmed.
`stats` comes for every environment that runs, at the interval of the server's configuration.
Its `sessions` count the calls of each open session by the number of its connection, under the same `missed-events` as every other number: a session enters them when it opens, and leaves them when it closes.
A server that falls behind the changes of the host sends every client a new `snapshot`.

### What the server does not send yet

Every operation of `control_api` is served, so no request gets a `501` today.
`RequestError::NotServed` stays for a process that knows fewer operations than its client:
an older process, or one built without a part.

A recording starts, stops, is listed, opens and is queried: `start-recording` and `stop-recording` name an
environment, and `start-recording` may name the `mode` of the one recording that it starts, `full` or `metadata-only`,
in place of the [mode of the environment](storage.md#privacy) for that recording alone; `list-recordings` lists every recording of the process, `open-recording` names one by its ID and
answers with what it is, how many entries it holds and how it ended, and `query-recording` and
`get-recording-index` [read it](#querying-a-recording).
*Test against the current recording*, of the `selectors` row, is `query-recording`: a saved selector by its name,
or an edit of it as the `draft`, which answers with the calls that the edit matches before anyone saves it.

The scenarios are served: `list-scenarios`, `get-scenario`, `create-scenario`, `update-scenario` and
`delete-scenario`, as for every kind, and `activate-scenario`, `deactivate-scenario` and `step-scenario`.
A capture starts, stops and is saved as a scenario: `start-capture`, `stop-capture` and `save-capture` name an
environment. See [capture](#capture).

Of a recording, the journal records the stop that nobody asked for, and neither a start nor a stop by request:
what was recorded has happened, and the live stream tells both.
A broker applies the incident of a rule, fired on a call or by hand, and an [incident by hand](#an-incident-by-hand), and the journal of its environment has the entry.
In front of a real cluster, a scenario whose rules fire an incident does not activate, such a rule does not arm,
and no update and no reload turns a rule that is armed there into one.

The UI sends no `expects` yet.
It keeps the run and every revision that the stream tells, and sends them with its changes once it keeps an undo history.

The server serves [the World](#the-world) of an environment with a broker: `get-world`, `set-clock`, `preview-records`, `list-worlds` and [`apply-incident`](#an-incident-by-hand), with `world-changed` on the stream.
It serves [`save-world` and `seed-world`](#saving-and-seeding-a-world) too: the host makes the world definition, from the World of an environment or from a recording of the process.
A saved world holds no record that a client produced, and a seeded one names its recording: both wait for [a home that CI reaches](../open-questions.md#storage).
`get-backend` answers with the kind of the backend, and with the brokers of an environment with a broker: the nodes of its World.
It lists no broker in front of a real cluster, whose brokers the host does not tell with their addresses yet.
[`list-clients`](#clients) is served for every environment.
The ACLs of a World are not served yet: the `authorizer`, the `principals` and the `acls` of `get-world`, [`get-access` and `explain-access`](#access) and the three incidents of a set of bindings arrive with the authorizer of the broker, in [step 7](crates.md#build-order).

A native client encrypts an `https` address itself, as [the address of a control plane](#the-address-of-a-control-plane) says, with [the crypto provider of its build](crates.md#the-crypto-provider-of-a-build).
The server encrypts nothing itself: a [reverse proxy](#behind-a-reverse-proxy) in front of it does.

No request needs a token yet, and the server allows no request from a page of another origin.
The `token` of the [process configuration](storage.md#process-configuration) arrives with the binary.

## Secrets

The control plane never returns a secret.
An environment shows its [secret references](storage.md#secrets), not the values behind them.
The engine blanks credentials in every call it streams.
See [credentials on the wire](storage.md#credentials-on-the-wire).

## Commands from surfaces

Surfaces send intent, not state.
A pad press sends *arm the rule at row 1, column 4 on layer order-ingest*,
and the engine creates a live rule if the pad has none yet.
A press in latch sends *arm* or *disarm*, and never *toggle*, so two surfaces pressing the same pad do not undo each other.
A press in hold sends *hold*, and its release sends *release*: the engine [counts the holds](../domains/control-surfaces.md#modes-of-play) of a rule, and disarms it when the last one goes.
A hold belongs to the [presence](#presence) that its request names, and ends with it, so a surface that goes away without a release leaves no rule armed.
An encoder turn sends *change probability by +3*, not *set probability to 43*,
so two surfaces turning the same encoder do not fight.
The answer to an intent says [what it did](#revisions), so the surface knows without working it out.
A turn changes a live rule, and never a rule of the workspace, which changes in the workspace.
A pad whose rule someone kept therefore takes presses, and refuses turns.

## Tests

Test libraries drive the same API:

1. Start an engine with a backend and a workspace.
2. Activate a scenario.
3. Run the client under test.
4. Query the recording with selectors,
   and assert on verdicts and explanations.

Explanations make assertions precise:
a test can check that `refuse-with-not-leader` applied three times,
not merely that the client saw some errors.
[Budgets](../domains/rules.md#lifetime) make that count exact.

The test owns the verdict on the client.
A scenario has no expectations of its own yet.
