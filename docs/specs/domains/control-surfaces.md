# Control surfaces

Control surfaces give people fast ways to change rules and scenarios.
They hold no domain state of their own.
Every surface sends commands to Scenarios or Injection,
and shows what those districts publish.

## Views

| View | Purpose |
|---|---|
| **Record** | Live traffic per session, with the index alongside. Click to filter, save as selector, or inject. |
| **Selector from call** | Tick the fields of one recorded call to build a selector, and see what it matches. |
| **Rules** | Every rule grouped by scope, with an inspector for selector, action, trigger and lifetime. |
| **Clients** | One column per scope. Drag a rule to another column to change its scope. A last column holds the [brokers](#brokers) of the environment. |
| **Pads** | A grid for playing rules live, by mouse or keyboard. |
| **Scenarios** | The scenarios in the workspace, their mode and steps, and the active one. |
| **World** | Only for an environment with a broker: topics, partitions, groups, broker nodes, [ACL bindings](#acls) and where each topic's records come from, with the [clock](#world) of the broker. |
| **Quick inject (⌘K)** | Type a sentence such as `delay produce orders.* 750ms 40% order-ingest` and get a live rule. |

The environment switcher lists the [environments](../architecture/storage.md#environments) that run in the process:
a proxy in front of a real cluster, or a proxy in front of a broker.
Switching only changes which environment the UI shows.
Nothing restarts, and no client loses its connection.
The views stay the same.
Views that a backend cannot support are hidden.
Incidents are offered only for an environment with a broker.

Names are unique per kind, so a selector and a rule can share a name.
Wherever the UI lists several kinds together, such as in ⌘K,
it shows the kind next to the name.

A surface shows the [title](rules.md#titles) of a definition where it has one, and its name where it has none.
A command always carries the name.

The [mockups](../../../mockups/proxy-ui-v2.html) show most of these views.

A definition in a file can hold comments that someone wrote by hand.
Before the UI saves an edit that loses such a comment, it says so and asks.
See [writing back](../architecture/storage.md#writing-back).

## Clients

The Clients view is a board.
It answers [*who does this apply to?*](targeting.md#scope) for every rule of the environment shown.

- **A column is a scope.**
  The first column is *All clients*, and every client that the environment has seen has a column of its own, under its `client.id`.
  A rule whose scope is one of those stands in that column, as a card.
  A rule with any other scope, such as one connection or one host, is not on the board: the Rules view has it.
- **The head of a column says who the client is.**
  It shows the client software, the connections of the client with the broker that each goes to, the APIs that it called, most called first, and the topics that it named.
  The control plane [lists the clients](../architecture/control-plane.md#clients), and the view asks again when a session comes or goes.
- **Dragging a card changes the scope of its rule.**
  A drop on another column updates the rule: its `scope` becomes the client of that column, or nothing for *All clients*.
  It is an update like any other, of the definition of a rule of the workspace or of a live rule, so it has a revision, the journal records it, and ⌘Z takes it back.
  An armed rule stays armed, and applies to the other clients from the next call on.
  A scope gives no [priority](scenarios.md#modes), and the board says so.
- **A card arms and disarms its rule**, and a click opens the rule in the Rules view.
- **A client that left keeps its column while a rule has its scope.**
  The column then shows no connection.
- **The head of a column says who the cluster takes the client for, and what it denies it.**
  In front of a broker with an [authorizer](acls.md), the board asks [what the authorizer lets each client do](../architecture/control-plane.md#access), by its `client.id` and its host.
  The head shows the principal of the answer: the one that [the World gives the `client.id`](acls.md#the-principals-of-a-world), or `User:ANONYMOUS`.
  For the topics and the groups that the client named, the head lists the operations that it may not do, such as `orders.eu`: no `WRITE`.
  A click leads to the [bindings](#acls) of that topic or group in the World view, and a click on the principal to the bindings that name it.
  The board asks again whenever the control plane says that the World changed.
  In front of a real cluster, and in front of a broker without an authorizer, the head says nothing about permissions.
- **A permission belongs to a principal and a host, and a column to a `client.id`.**
  Columns whose clients are one principal on one host are denied the same, and they say that they share it.
  In a World without principals, those are all the clients of one host.
  The board adds no binding: a card is a rule, and a binding is none.
  Whoever wants one client refused alone gives it a principal of its own in the world definition, or arms a refusal with the scope of its column, which is a lie.

### Brokers

The last column of the board holds the brokers of the environment: the nodes of its World, or the brokers of the real cluster.
The World view shows the same brokers.

- **A broker shows its ID, the address of its listener, and its state**: live, unresponsive or down.
  In front of a real cluster it also shows the address of the real broker.
  It shows how many client connections go to it.
  A broker that is down has no listener, and says so.
- **The brokers are those of the [backend](../architecture/control-plane.md#the-state-of-a-world) of the environment.**
  The snapshot brings them, and no message of the stream carries the state of a broker.
  The UI asks for the backend again whenever the control plane says that the World changed.
- **In front of a broker, the state is a switch, and a switch is an incident.**
  *Down* applies "broker goes down", *Unresponsive* "broker goes unresponsive", and *Live* "broker comes back",
  each [by hand](../architecture/control-plane.md#an-incident-by-hand).
  A checkbox next to the brokers says whether going down moves leaders and coordinators: the `failover` of the incident.
  It is off until someone ticks it, and the board and the World view share it.
  The broker decides whether a switch can happen: one that it rejects, such as *Unresponsive* for a broker that is down, changes nothing, and the UI says why.
- **In front of a real cluster, there is no switch.**
  Incidents need a broker, so the column shows the brokers of the real cluster as they are, and offers nothing that would change them.
- **The column says whether the cluster checks permissions.**
  In front of a broker, it says that the cluster has no authorizer, or how many [bindings](#acls) its authorizer decides from, and leads to them in the World view.
  A binding belongs to the cluster and to no broker, so no broker shows one.
- **The rules that fire an incident stand in this column**, because an incident is about the cluster and about no client.
  A rule fires an incident when its action is one, or names a preset that is one.
  Such a rule stands here whatever its scope, so nobody drags its card, and no column of a scope has it.
  The column has none in front of a real cluster: the board says how many there are, and the Rules view has them.
- **Nothing undoes a switch.**
  What an incident did has happened, and the opposite switch is the way back.

## World

The World view shows the truth of a fake cluster, and it is there only for an environment with a broker.
It reads the [state of the World](../architecture/control-plane.md#the-world), and asks again whenever the control plane says that the World changed, and with every `stats` for the offsets.

- **The header holds the clock.**
  It shows the time of the clock, and a control for its speed: pause, real time, ten times and sixty times.
  A button steps the clock by thirty seconds.
  The speeds and the step are properties of the UI's configuration.
  The time is the one that the control plane answered last, so it moves with every `stats`.
  A clock that does not run at real time says so in every view, next to the name of the environment,
  because the clients of the environment still [live in real time](../architecture/backends.md#simulated).
- **The middle lists the topics with their partitions.**
  A partition shows its leader, its leader epoch, its in-sync replicas, its log start and its end.
  A partition without a leader shows that in the colour of a failure.
  A topic says where its records come from, and a topic with arriving records shows its rate.
- **A partition and a topic each have a menu of incidents.**
  A partition offers "leader moves", "records expired" and "log truncated", and a topic offers "partition added" and "topic deleted".
  An incident that needs an offset or a count asks for it before it applies.
  A leader that moves goes to the broker that the World picks.
  A menu holds only the incidents that the backend of the environment applies.
- **A click on a partition previews its records.**
  The view asks the control plane for [the records at an offset](../architecture/control-plane.md#drafts), and shows them decoded.
  The preview opens at the newest records of the partition, and shows a page of them: as many as the UI's configuration says.
  Someone can jump to any offset between the log start and the end.
- **The left lists the brokers**, as the [Clients view](#brokers) does, each with the number of partitions that it leads.
  A group whose coordinator is on a broker that is down shows that it has none, in the colour of a failure.
- **The right lists the consumer groups.**
  A group shows its protocol, its generation or its group epoch, its members and its coordinator, and offers "rebalance", "coordinator moves" and "committed offset reset".
  A coordinator that moves goes to the broker that the World picks, and a committed offset reset asks for the partition and the offset.
  Below them, the incidents of the environment stand newest first: the entries of the [journal](observation.md#journal) that record one.
- **Two buttons write a world definition.**
  *Save world* asks for a name and saves the World as it is structured now.
  *Seed from recording* asks for a recording, a name and whether to take the records.
  Both say what they [do not keep](world.md#seeding).
  A seed takes no records until someone asks for them.
  A workspace that is read-only shows neither.
- **Nothing here is undone with ⌘Z.**
  Incidents and the clock are what happened.

### ACLs

The World view shows the [authorizer](acls.md) of the cluster and the bindings that it decides from.
It reads them with the [state of the World](../architecture/control-plane.md#the-state-of-a-world).

- **The header says whether the cluster has an authorizer.**
  Without one, it says that every client may do everything, and that a world gets its authorizer from its [definition](world.md#the-keys-of-a-world-definition): nothing in the UI turns one on.
  With one, it says whether `allow.everyone.if.no.acl.found` is on.
- **Below the topics, one list holds every binding of the World.**
  A binding shows its resource and how its pattern covers it, its principal, its host, its operation and its permission.
  A `DENY` stands in the colour of a failure.
  A binding whose resource the World does not have says that it waits for it.
  A binding for a principal that the World gives to no client says so: its principal is neither `User:*` nor `User:ANONYMOUS`, and no entry of the [principals](acls.md#the-principals-of-a-world) names it.
- **Beside the bindings, the view says who is who.**
  It lists the principals of the World in the order of its definition, each with the `client.id` that makes a client it, and with the clients of the environment that are it now.
  The clients that no entry holds stand under `User:ANONYMOUS`.
  The view asks the control plane [who each client is](../architecture/control-plane.md#access), and holds no `client.id` against a pattern itself.
  A World without principals says that every client is `User:ANONYMOUS`, and that a world gets its principals from its [definition](world.md#the-keys-of-a-world-definition): nothing in the UI adds one.
  The list says that a `client.id` proves nothing, and that no cluster of Kafka has such a list.
- **A topic and a group each show how many bindings cover them.**
  A click narrows the list to those, and each says whether it covers by the name, by a prefix or as `*`.
  The control plane names the bindings of each topic and group, so the view matches no pattern itself.
- **Adding and removing bindings are incidents by hand, and each is one incident.**
  A form takes entries, each with the permission, the operations, the resource, the pattern type, the principal and the host, with the defaults of a [written binding](acls.md#writing-a-binding).
  It applies one "ACLs added" with the set of all its entries, whatever the number of its operations.
  The menu of a topic and of a group opens the form with its resource filled in, and the menu of a principal with its principal.
  Every binding of the list has a button that applies "ACLs removed", and a selection of several bindings applies one for all of them.
  The broker decides whether either can happen, and the UI says why one could not.
  A cluster without an authorizer offers neither.
- **Replacing the bindings of a principal or of a resource is one incident too.**
  The menu of a principal, of a topic and of a group opens the bindings of that [scope](acls.md#the-scope-of-a-replacement) as one list that someone edits.
  The view applies one "ACLs replaced" with the list as it then stands, and an empty list takes every binding of the scope away.
  The answer says which bindings went and which came, and the view shows both.
  The form says what its scope does not hold: the bindings for `User:*` under a principal, and the patterns that cover a topic without being its own.
- **The view shows the cluster as one client sees it.**
  A control picks a client of the environment, or a principal of the World with a host that someone types.
  Every topic and every group then shows the operations that this client may not do, and the header shows those on the cluster:
  they are [the authorized operations](../architecture/control-plane.md#access) that the broker would tell that client.
  A click on a denied operation asks the control plane why, and shows the binding that decided,
  or says that bindings cover the resource and none allows this client.
- **A preset that adds, removes or replaces bindings plays like every incident.**
  It is a column of a [pad layout](#pad-layout) and a word of ⌘K, and the rule that fires it stands in the [Brokers](#brokers) column.
  Disarming that rule leaves the bindings where they are: the opposite incident takes them away, or another replacement.
  The editor of a preset and of a rule takes the set as a list of entries, and the scope of a replacement beside it.
- **A saved world keeps the bindings and the principals.**
  [*Save world*](world.md#saving-a-world) writes the bindings that are there and the principals of the definition, and a seed from a recording writes neither.

## Quick inject

⌘K, or Ctrl-K, opens a palette over every view.
The control plane reads the sentence while someone types,
once they paused for the interval of the UI's configuration, and only its answer to the latest sentence counts.
The palette shows the rule the sentence gives, part by part, and the words it could not read with the reason.

A sentence knows the names of the environment shown: the presets and the selectors of the workspace,
and the topics, consumer groups and client IDs that its traffic has seen.
It says those without the word for their kind, and completes them: `order-ingest` reads as a client once
`order-ingest` has called through the environment. Any other name follows the word for its kind: `client billing`.

| Key | Does |
|---|---|
| Up, down | Move through the rule, the completions of the word at the end, and the views. |
| Tab | Put the highlighted completion, or the first one, in place of the word at the end. |
| Enter | On the rule: create it as a live rule of the environment shown, armed, in one operation. On a completion or a view: take it. |
| Esc | Close the palette. |

A sentence with a word that the control plane could not read creates nothing, so a typo never becomes a rule that does less than it says.

## Pad layout

A pad layout maps a grid to names.

| Axis | Maps to |
|---|---|
| **Rows** | Selectors, by name. |
| **Columns** | Presets, by name. |
| **Layers** | Scopes. The bottom row of the grid switches layers. |

A layer is a page of the grid, not a priority.
A rule on a client layer does not win over a rule on the all-clients layer.
See [modes](scenarios.md#modes).

```yaml
name: order-desk
title: Order desk
rows: [order-producers, fetch, metadata, find-coordinator, join-and-sync, heartbeat, offset-commit, transactions]
columns: [error-retriable, error-fatal, delay-100ms, delay-1s, delay-10s, blackhole, disconnect, throttle]
layers: [All clients, order-ingest, payments-svc, analytics-etl, kafka-ui]
```

A layer is a scope and no definition, so `order-ingest` is the `client.id` of a client, and not a name.

### A pad is a position, not a rule

A pad is the intersection of a row, a column and a layer.
It points at zero or one rule.

- Pressing an empty pad creates a live rule from the row's selector, the column's preset and the layer's scope, and arms it.
- Pressing a pad with an armed rule disarms the rule.
- Pressing a pad with a disarmed rule arms it again.

A press tells the engine the state it wants, *arm* or *disarm*, and never *the other state*.
The surface reads that from what the pad shows when someone presses it.
See [modes of play](#modes-of-play).

The rule gets a generated name, such as `delay-1s-on-order-producers-for-order-ingest`,
and a generated title, such as *Delay 1 s on Order producers for order-ingest*.
The name follows the [rule for names](rules.md#names): what a name cannot hold is left out, and a name that is too long is cut.
Someone can change the title, and the name stays.
Moving a pad never changes what a rule does.

A rule that a pad creates is a [live rule](rules.md#where-rules-live).
It stays in the engine's memory and never touches the workspace files,
until someone keeps it or saves the live set as a scenario.

### Encoders

Eight encoders tune the rule behind the focused pad.
Each encoder maps to one parameter of the rule's action, trigger or lifetime.

| Encoder | Parameter |
|---|---|
| Probability | The trigger's `chance`. |
| Delay | The delay of a timing lie. |
| Jitter | The jitter of a timing lie. |
| Error code | The error of a refusal. |
| Throttle | The `throttle_time_ms` of a timing lie. |
| Every | The trigger's `every` count. |
| Duration | A duration [lifetime](rules.md#lifetime). |
| Firings | A firings lifetime. |

Encoders that do not apply to the focused preset are disabled.
An empty pad has no rule to tune, and a pad whose rule someone kept refuses turns,
so the encoders of both are disabled too.
Turning an encoder on an armed rule does not reset the rule's counters.

### Keys

The grid plays by keyboard as well as by mouse.

| Key | Does |
|---|---|
| Arrows | Move the focus one pad. The focus stays at the edge of the grid. |
| Space | Press and release the focused pad. |
| 1 to 9 | Show that layer of the layout. |
| ⌘Z, ⇧⌘Z | [Undo and redo](#undo-and-redo), except while a pad is held. |

### Modes of play

- **Latch**: a press arms a pad that shows no armed rule, and disarms one that shows an armed rule.
- **Hold**: the pad is armed while pressed, and disarms on release.

Pad presses act on the [live set](scenarios.md#the-live-set).

Several people can play one environment, each at a surface of their own.

- **Two presses in latch that want the same state do not cancel each other.**
  Both people saw a pad that was not armed, and both pressed to arm it.
  The first press arms the rule, and the second one finds it armed and changes nothing.
  A press that changes nothing leaves no step to [undo](#undo-and-redo).
- **The engine counts the holds of a rule.**
  A press in hold adds a hold and arms the rule, and its release takes one hold away.
  The rule disarms when its last hold goes, so it stays armed while anyone still holds its pad.
- **A release never disarms a rule that holds did not arm.**
  Only a rule that a press in hold armed disarms when its last hold goes.
  A rule that a press in latch, a command, a scenario step or a create armed stays armed when its holds go.
  A press in hold on such a rule still answers with a hold, so the surface plays as it always does, and the release changes nothing.
- **A release ends the hold of its own press.**
  The engine numbers every hold and answers the press with it, and the release names it.
  When someone lets go before the answer comes, the surface sends the release as soon as it does.
- **A disarm ends every hold.**
  When someone disarms a held rule, by a press in latch, by a command, by a lifetime or by deleting it, the rule has no holds left.
  A release that comes after it changes nothing, also when someone held the rule again since.
  Ana holds a pad, Ben disarms its rule in latch, and Cleo holds the pad again, which arms the rule anew.
  When Ana lets go, her hold ended with Ben's disarm, so the rule stays armed for Cleo.
  A count of holds alone would take Ana's release for Cleo's hold, and disarm a rule that Cleo still holds.
  So a hold belongs to the arming of its rule, and its release names it.

A release can fail to come.
Someone closes the tab with a pad down, the browser crashes, or the network drops.
The fault would then stay armed against real clients until someone notices.

- **A hold belongs to the presence of its press.**
  A surface that someone plays is a [presence](../architecture/control-plane.md#presence) of the control plane: one client that is there.
  A tab of the UI is one, and every request of the tab says so.
- **A presence that ends takes its holds with it.**
  The engine ends every hold of a presence that ended, in every environment.
  A rule disarms when that was its last hold, and it stays armed while another presence still holds its pad.
  A hold that ends this way is a hold that goes: it never disarms a rule that holds did not arm.
- **A presence outlives a connection that drops.**
  The control plane keeps a presence whose connection is gone for a grace period: 10 seconds, until its configuration says otherwise.
  A tab that comes back within it is the presence it was, and the pads that someone holds stay held.
  A tab that stays away is gone, and its holds end.
  A connection that goes silent without closing counts as one that is gone: the control plane pings every tab, and a tab that answers no ping has dropped.
- **A reload is a new presence.**
  A page that loads again no longer knows which pads it held, and it keeps its presence nowhere but in its memory.
  The page before it is a tab that stays away, so its holds end with the grace period.
- **A release that does not arrive goes out again.**
  Someone can let go of a pad while the connection is down.
  The UI sends the release again until the control plane answers it,
  or until the UI is another presence, because the one that held the pad has ended, and the hold with it.
- **A press that gets no answer may have added a hold.**
  The UI cannot name that hold, so it cannot release it.
  It lets go of its presence instead, and opens its stream again as a new one.
  The control plane ends the presence that nobody comes back as, with every hold of it.
- **A hold of no presence ends by its release or by a disarm.**
  `gmq`, a test or another program that names no presence is not there to go away.

## Undo and redo

⌘Z takes back the last change that someone made in this tab, and ⇧⌘Z makes it again.
On other systems the keys are Ctrl-Z and Ctrl-Shift-Z.

Undo reverses what someone set, and never what happened.

| Undo takes back | Undo does not take back |
|---|---|
| Creating, changing or deleting a definition. | A lie or an incident that fired, by a trigger or by hand. |
| Making, changing or deleting a live rule. | A step that advanced. |
| Arming and disarming a rule. | What the traffic counted and spent: counters and budgets. |
| A pad press and an encoder turn. | Keeping a live rule, and reloading or saving the workspace. |
| Activating and deactivating a scenario. | Starting or stopping an environment, a recording or a capture, and closing a session. |
| | An incident by hand, a change of the clock of a broker, and a world that someone saved or seeded. |

A client that got an error, or that waited, has already reacted.
Undoing an arm disarms the rule, and takes back nothing that the rule did.

### The history of a tab

The undo history belongs to the UI, and the engine keeps none.

- **Each tab has a history of its own, in memory.**
  It holds the changes that this tab made.
  It never holds a change of another tab, of `gmq`, of a scenario or of a reload.
- **It holds as many steps as `undo_depth` says.**
  That is a property of the UI's configuration, and 100 unless someone sets it.
  The oldest step goes when a new one would be one too many.
- **It lives as long as the tab.**
  A live stream that drops and opens again keeps it, whether the tab comes back as the [presence](../architecture/control-plane.md#presence) it was or as a new one.
  Closing or reloading the tab ends it.
- **It ends with the run of the process.**
  When the stream opens again and its snapshot names another [run](../architecture/identity.md#run), the tab drops every step.
  The process started again, nothing is armed, and no step of the history fits it.
- **A new change ends what could be redone.**
  A keep ends it too, though it leaves no step of its own.
- **A step goes with its environment.**
  When an environment stops, the tab drops the steps that changed it.
  A step that changed a rule of the workspace stays: the workspace does not stop with an environment.
- **One undo or redo goes out at a time.**
  While one waits for its answer, ⌘Z and ⇧⌘Z do nothing.

### One gesture is one step

One gesture sends one operation, and one operation is one step.

| Gesture | One step |
|---|---|
| Enter in ⌘K | The live rule that the sentence made, armed. Undo deletes it. |
| A press in latch | The press. Undo disarms the rule, or deletes it when the press made it. |
| A press and its release in hold | Both together. They leave a step only when the press made the rule and the release disarmed it, and undo then deletes it. |
| Turns of one encoder on one rule, one after another | All of them. Undo sets the rule back to what it was before the first. |

A press in latch that changed nothing leaves no step, and neither does a turn that stood at its bound.
A release that disarmed nothing leaves no step either: someone else disarmed the rule since, or still holds its pad,
and deleting the rule would take it from them.
A turn of another encoder, or of another rule, starts a step of its own, and so does a turn after anything else that the tab did.

⌘Z does nothing while a pad is held.
While a text field has the focus, and in the ⌘K palette, ⌘Z and ⇧⌘Z belong to the text.

### When the state has moved on

An undo is an ordinary operation of the [control plane](../architecture/control-plane.md#undo).
The UI works out the inverse of each change from what the control plane answered to it, and never from what it expects a press or a turn to do.
An update expects the revision of the rule that the tab showed, so its success says that the rule before is the one the tab held.
A turn expects nothing, but its answer says the revision that it found the rule at.
The tab keeps the rule that it showed as the rule before the turn, when the turn found it at the revision that the tab showed.
A turn that found another revision leaves no step: someone else changed the rule just before, and setting it back would take their change too.
A turn joins the turns before it when it found the rule as the last of them left it.

Every undo and every redo is a request of the surface `ui`, with its cause, whichever surface made the change:
⌘Z is a key of the UI, and neither a press at the pads nor a ⌘K sentence.
A redo of a press or a turn is no intent either: it arms, disarms, makes or updates the rule as the press or the turn left it.

Someone else can change the same rule in between: another tab, `gmq`, a step, a lifetime or a reload.
Each undo therefore names the [revision](../architecture/control-plane.md#revisions) that the tab left on the rule last, and the run that gave it:
the revision that its change left, or the one that the undo or the redo of a later step of the same rule left.
Two steps of the tab on one rule, such as an arm and a change of its chance, so undo one after the other.
A change of a rule of the workspace is a change of that rule in every environment, so an undo of its arm expects what the change left.
No revision comes back within a run, so a rule that someone deleted and made again under its name never fits an old step.

- **When the revision still holds, the undo applies.**
  The UI says what it did, by name: *Armed slow-order-producers again*.
  An undo can arm a fault, so it never happens without a word.
- **When the revision has moved on, the undo changes nothing.**
  The UI drops the step, and says that the rule changed since.
  It never forces an undo over a change that the tab did not make.
  The steps before it stay, and the next ⌘Z takes the next one.
- **When the control plane refuses for another reason, the undo changes nothing either.**
  The environment stopped, the rule is gone, its name is taken, or it no longer fits the workspace.
  The UI drops the step, and says why.
- **When no answer comes, the step stays.**
  The undo may have applied or not, so the next ⌘Z sends it again.
  When the first one had applied, the second finds the revision moved on, and changes nothing.
