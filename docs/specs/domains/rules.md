# Rules and triggers

A rule decides what happens to a call or to the world.
Rules are the unit that fires, that shows up in explanations and that has a history.

## Rule

A rule has:

| Part | Meaning |
|---|---|
| **Name** | The identity of the rule: a slug, unique among rules. Every reference to the rule uses it. |
| **Title** | What the rule is for, in the words of whoever wrote it. Free text, and optional. |
| **Selector** | Which calls the rule considers. A selector name, or inline conditions. |
| **Action** | What happens when the rule fires: a lie or an incident. A preset name, or inline. |
| **Trigger** | When the rule fires among the calls its selector matches. |
| **Lifetime** | How long the rule stays armed. |

```yaml
name: slow-order-producers
title: Slow down order producers
selector: order-producers
scope:
  client.id: order-ingest
action: delay-1s
trigger:
  chance: 40%
lifetime: until disarmed
```

`scope` is shorthand for extra conditions over connection fields.
The rule's effective selector is the selector **and** the scope.

A rule needs a selector and an action.
`selector: {}` has no conditions, so it matches every call.
`name`, `title`, `scope`, `trigger`, `lifetime` and `dice` are optional.
A rule without a `name` has the [name of what it says](#the-name-of-what-a-rule-says).

A rule holds [what a person writes](../architecture/identity.md#what-a-definition-holds), and nothing that GaslightMQ keeps.
Its [revision](../architecture/identity.md#revision) and its armed state are live state, beside the rule,
so the file of a rule that someone wrote by hand and of one that the UI saved look the same.

### Names

A name is the identity of a rule, and nothing else.
It is a slug, like the name of a resource in Kubernetes.
It holds lowercase letters from `a` to `z`, digits and `-`.
It starts and ends with a letter or a digit, and it has at most 63 characters.

Every reference to a rule uses its name:
a file, a command, an explanation, the statistics and a pad.
Nothing references a rule by anything else.
A rule that had its name earlier in the same run is [another rule](../architecture/identity.md#two-definitions-of-one-name): the journal records that it was deleted, and the new one has a higher revision.

A rule keeps its name for as long as it exists.
Nothing renames a rule.
Whoever wants another name makes a new rule under that name, and deletes the old one.
The new rule is another rule: its statistics start at zero, and whatever named the old rule does not name the new one.

### The name of what a rule says

A rule that someone writes without a name gets one from what it says, as ⌘K [names the rule of a sentence](control-surfaces.md#quick-inject):
what happens, on which calls, for which clients and at which broker, in the characters a name holds.

```yaml
selector: { api: Produce, topic: orders }
action: { lie: refusal, error: NOT_LEADER_OR_FOLLOWER }
trigger: { first: 1 }
```

This rule is `refuse-with-not-leader-or-follower-on-produce-orders`.

| Part | Says | Example |
|---|---|---|
| The action | A preset by its name. A refusal with its error code, a delay or a throttle with its time span, a blackhole, a disconnect, an incident by its kind. A lie at another stage than the default of its kind says it. | `Refuse with NOT_LEADER_OR_FOLLOWER after the response` |
| The calls | A selector by its name, or the APIs, the topics, the groups and every other condition of the inline selector, in that order. Several values of one field are any of them. | `on Produce + Fetch orders.*` |
| The scope | The clients after `for`, the brokers after `at`, and every other condition of the scope. | `for order-ingest at b2` |

- **The name is what the rule says, and it is its identity.**
  A rule that says something else has another name, and it is [another rule](#names): its statistics start at zero.
  Whoever refers to a rule by its name, from a step that ends on its firings or from a pad, names the rule.
- **The trigger, the lifetime and the dice key are no part of the name.**
  Two rules that differ in those alone say the same, and need a name of their own each.
- **A name is cut at 63 characters**, and the letters are in lower case. Whatever stands between letters and digits is one hyphen.
- **GaslightMQ writes the name it gave.** A rule that GaslightMQ writes back to a file holds its name from then on,
  so it keeps its identity when someone changes what it says.
- **A name that is taken is an error**, as for a rule that someone named: two rules of a file or of a scenario that say the same thing need a name each.
  Whoever creates a live rule without a name, as a test does, adds `-2`, `-3` and so on until the name is free.
  A scenario that holds one rule twice, the same in both places, holds one rule.

The naming is fixed, as the [derivation of the dice](#derivation) is: a change to it renames every rule that nobody named.

### Titles

A title says what a rule is for, such as *Slow down order producers*.
It is part of the rule, and never part of its name.
Nothing references a title, so someone can change it at any time, and two rules can have the same one.

A title has at least one character and at most 2000.
It does not start or end with white space, and it holds no control character such as a line break.
It holds no format character either, such as a zero-width space or a mark that turns the text direction.

A rule without a title shows its name wherever a surface would show the title.

### Every definition has a name and a title

Selectors, presets, scenarios, pad layouts, environments and world definitions follow the same two rules.
Each has a name, which is a slug and its identity, and each can have a title.
A process keeps a revision beside each while it holds it, and no file holds one.

### Where rules live

- A **workspace rule** is a definition in the [workspace](../architecture/storage.md#workspace).
  Scenarios reference it by name.
- A **live rule** exists only in the engine's memory.
  Pad presses and ⌘K create live rules in the [live set](scenarios.md#the-live-set).
  Keeping a live rule saves it as a workspace rule.
  A [scratch file](../architecture/storage.md#scratch) keeps live rules across a crash.
  They come back disarmed.

## Action

An action is either a lie or an incident.
See [lies and incidents](lies-and-incidents.md).

- A **lie** applies to its [target](lies-and-incidents.md#target) on the call that fired the rule.
- An **incident** changes the world.
  The call that fired the rule passes through unchanged,
  unless another rule lies about it.

A rule whose selector tests a [response field](targeting.md#response-fields) waits for the truth.
Its lie must act after the response, and a rule with a lie before forwarding is an error.
An incident has no stage, so such a rule can fire one.

### The subject of an incident

An incident changes a subject: a partition, a topic, a broker, a group, a transactional producer or the resource of an ACL binding.
An action names the subject, or leaves it to the call that fires the rule.

```yaml
action: { incident: leader-moves, partition: orders.eu/3 }
```

```yaml
action: { incident: leader-moves }
```

A subject that the action leaves out comes from the call:

| Subject | Comes from |
|---|---|
| Partitions and topics | The rule's [target](lies-and-incidents.md#target) on this call. |
| Broker | The broker endpoint the call arrived on. |
| Groups | The `group` field. |
| Transactional IDs | The `transactional.id` field. |
| The resource of an [ACL binding](acls.md#names-from-the-call) | Its kind says which: `resource: topic` takes the topics of the rule's target, `resource: group` the `group` field, and `resource: transactional.id` the `transactional.id` field. |

Every subject the call offers gives one incident.
A rule that targets three partitions of a Produce moves three leaders.
An ACL incident is the exception: it holds a set of bindings, every name that the call offers goes into that set, and the firing is one incident.

A call can offer no subject at all: a `Heartbeat` names no partition.
The rule's trigger still agrees, but the rule does not fire, and no incident happens.
The call counts as a match, the firing goes back to the [budget](#budgets),
and the explanation names the missing subject.
It does not say that the rule fired.
An ACL incident does not fire either when one entry of its set finds no name on the call: its set is applied whole.

## Trigger

A trigger decides whether a matching call fires the rule.

| Trigger | Fires | Example |
|---|---|---|
| **Chance** | When the rule's die rolls under the probability. | `chance: 40%` |
| **Count** | On specific matching calls. | `nth: 3`, `every: 10`, `first: 5`, `skip: 100` |
| **Time** | Inside a time window, measured from the moment the rule was armed. | `after: 10s`, `between: [10s, 40s]` |
| **Manual** | When someone fires it. | A pad press, a keyboard shortcut, an API call. |

A rule without a trigger fires on every matching call.

Triggers combine.
`nth: 3` with `chance: 50%` fires on the 3rd matching call, half of the time.
All parts of a combined trigger must agree.

```yaml
trigger: { chance: 50%, nth: 3 }
```

A manual trigger does not combine: `trigger: manual` has no other parts.
Such a rule never fires by itself.

A rule with `trigger: manual` and an incident names the [subject](#the-subject-of-an-incident) in its action.
A hand firing has no call to take the subject from, so a rule that leaves it out could never fire.
That rule is an error.

### Count

| Part | Fires |
|---|---|
| `nth: 3` | On the 3rd match. |
| `every: 10` | On every 10th match. |
| `first: 5` | On the first 5 matches. |
| `skip: 100` | On none of the first 100 matches. |

`skip` passes over the first matches,
and `nth`, `every` and `first` count from the match after them.
`skip: 100` with `first: 5` fires on the matches 101 to 105.

A count trigger counts matching calls, whatever happens to them afterwards.
When a rule fires on its 3rd match and another rule [shadows](lies-and-incidents.md#how-lies-combine) it,
`nth: 3` has had its match, and the rule does not fire on the 4th instead.
The explanation shows it.

### Time

Time triggers use the [engine's clock](../architecture/README.md#clock).
A trigger has one window: `after` or `between`, not both.
`between: [10s, 40s]` opens 10 s after arming, and it is closed again from 40 s on.

A time trigger only opens a window.
The [lifetime](#lifetime) decides when a rule stops.

### Manual firing

Firing a rule by hand skips its trigger once.
Any armed rule can fire by hand, whatever its trigger.

- A rule with an **incident** fires the incident immediately.
  An incident that takes its [subject](#the-subject-of-an-incident) from the call cannot fire by hand,
  because there is no call.
  The hand firing is an error, and it takes nothing from the rule's budget.
- A rule with a **lie** has no call to lie about yet.
  It lies on the next call its selector matches, once.
  That call can come from any session, and it gets a match number like every other match.

Every hand firing is one firing.
Two pad presses lie on the next two matching calls.
A hand firing counts for a [lifetime](#lifetime) of firings like any other firing.

A hand firing is only used up when its lie applied.
The matching call that takes it can lose it again:
another rule shadows or pre-empts the lie on every target, or the call ends before it settles.
The hand firing then waits for the next matching call, so every pad press lies on a call.
A [count trigger](#count) differs: `nth: 3` has had its match, whatever happened to the call.

A hand firing that still waits for a call when the rule disarms is dropped.
A rule whose lifetime has ended does not fire by hand, whatever its action.

### Reacting to other things

A rule cannot trigger on another rule or on an incident.
A [Sequence](scenarios.md#sequence) step expresses "when this happened, arm that":
the step ends on a number of calls or firings, and the next step arms the reaction.

## Counters

Every armed rule counts the calls its selector matches.
Count triggers and dice use that **match number**.

| Counter | Kept in | "The 3rd Produce" means |
|---|---|---|
| Per rule (default) | The engine, shared by all sessions | The 3rd Produce this rule matched, from anyone its selector allows. |
| Per session, with `per: session` | Each [session](session.md) | The 3rd Produce this rule matched on this connection. |

```yaml
trigger: { first: 2, per: session }
```

With the default counter, `nth: 3` fires once per arming.
The rule's selector and scope already decide whose calls count.

Sessions increment the shared counter atomically.
When several connections match the same rule at once,
their arrival order decides which call gets which match number.

## Dice

A chance trigger rolls a die.
The roll derives from four values:

```
scenario seed
└─ dice key (the rule's name, unless the rule sets `dice`)
   └─ counter key (none, or the session key with `per: session`)
      └─ match number
```

- The same seed makes the same match numbers fire, in every run.
- Each rule rolls its own die.
  Adding or removing a rule does not shift the rolls of the other rules.
- The roll does not depend on the order in which connections open.
- A rule that sets `dice` rolls the die of that key, whatever its name is.
  A new rule that takes the place of another sets `dice` to the name of the other,
  so it hits the same calls.

Without an active scenario, the workspace's default seed takes the scenario seed's place.

The counter key of a session is the text of its [session key](session.md#state).

### Chance and roll

A chance is a percentage with at most four decimals, such as `40%` or `0.5%`.
A bare number such as `40` or `0.4` is an error, because it does not say which of the two it means.

The engine holds a chance as a whole number of parts per million: `40%` is 400 000.
A roll is a whole number from 0 up to, and not including, one million.
The rule fires when the roll is under the chance,
so `100%` fires on every match and `0%` on none.
No floating point takes part.

### Derivation

The derivation is fixed.
A seed gives the same rolls in every run, on every platform and with every version of Rust.
It uses 64-bit unsigned arithmetic that wraps, and no hasher of the standard library.

| Step | Value |
|---|---|
| The die of a rule | `mix(seed ^ fnv1a(dice key))` |
| The die of a rule on one session, with `per: session` | `mix(die ^ fnv1a(counter key))` |
| The bits for one match | `mix(die + match number × 0x9e3779b97f4a7c15)` |
| The roll | `(bits × 1 000 000) >> 64` |
| The die of the jitter of a rule's delay | `mix(die ^ fnv1a("jitter"))` |
| The wait of a delay, for one match | `delay − jitter + (2 × jitter × roll) / 1 000 000`, in whole milliseconds |

- `fnv1a` is 64-bit FNV-1a over the UTF-8 bytes of the key.
- `mix` is the finalizer of SplitMix64.
- The bits for match *n* are output number *n* of the SplitMix64 generator that starts at the die.
  A die keeps no state, so the order in which calls arrive does not change a roll.
- The jitter of a delay rolls a die of its own, below the die of its rule.
  With `per: session`, that is the die of the rule on the session.
  It rolls for the match that fired the rule, so the same seed gives the same waits.
  The wait does not follow the roll of the rule's chance trigger.

A change to this derivation changes which calls every existing scenario hits.
The `trigger` crate pins it in its tests, with fixed rolls for fixed seeds.

## Lifetime

A lifetime decides when an armed rule disarms itself.

| Lifetime | Disarms | Example |
|---|---|---|
| Until disarmed | Never by itself. | `lifetime: until disarmed` |
| Duration | After a period, measured from the moment the rule was armed. | `lifetime: 30s` |
| Matches | After a number of matching calls. | `lifetime: 100 matches` |
| Firings | After the rule's action applied a number of times. | `lifetime: 3 firings` |

A rule without a lifetime stays armed until disarmed.

"Next 100 calls" is ambiguous.
The lifetime names whether it counts matches or firings.
Shadowed and pre-empted firings do not count as firings.

A call can arrive after the lifetime ended and before the engine disarmed the rule.
That call does not count as a match, and the rule neither rolls nor fires for it.
The rule does not wait for the truth of that call either,
so the explanation does not list it as [pre-empted](observation.md#explanation) when a lie ends the call.

### Budgets

Matches and firings are **budgets**.
The engine keeps one budget per armed rule, shared by all sessions.

A match counts the moment it happens.
A call takes its match from a budget of matches at once.

A firing only counts when the rule's action applied.
A call learns that later, when its lies [resolve](#evaluating-one-call).
A budget of firings therefore works in two steps:

1. A rule that fires **sets one firing aside** in its budget.
   A rule that finds no firing free does not fire.
2. The call **settles** the firing when it knows what happened.
   A firing whose action applied is spent for good.
   A firing that was shadowed or pre-empted on every target goes back to the budget.
   So does the firing of a call that ended before it could settle.
   A [hand firing](#manual-firing) that goes back also waits for the next matching call.

The firings that are spent and the firings that are set aside never add up to more than the budget.
A budget of three firings never yields a fourth,
however many connections match at the same time.

While a firing is set aside, another call can find the budget empty.
That call does not fire, even when the firing goes back to the budget afterwards.
The rule stays armed, and a later match takes the firing.
The lifetime ends when the action applied for the last time.

## State

A rule's state is live state.
It is not part of the definition, and files do not store it.

```mermaid
stateDiagram-v2
  [*] --> Draft
  Draft --> Armed: arm
  Armed --> Disarmed: disarm, or lifetime ends
  Disarmed --> Armed: arm
  Draft --> Disarmed: save
```

- **Draft**: being written. Never evaluated.
- **Armed**: evaluated for every matching call.
- **Disarmed**: kept, but not evaluated.

Workspace rules load disarmed.
A scenario, a step or a person arms them.

The diagram shows every change there is.
Arming an armed rule is not one of them: disarm the rule first to reset it.

Arming a rule resets its counters, its budget and its time window.
Changing a parameter of an armed rule resets nothing.
A budget keeps what calls spent, and takes the new number.

## Evaluating one call

For each call, the session:

1. Collects every armed rule whose effective selector matches the call,
   and works out each rule's [target](lies-and-incidents.md#target).
2. Evaluates each rule's trigger with the rule's counter and die,
   and sets a firing aside in the rule's [budget](#budgets) when it fires.
3. Fires the incidents of the rules that fired.
4. Lets the lies that do not conflict apply,
   and resolves conflicts by priority:
   the [live set](scenarios.md#the-live-set) first, then the active scenario's [mode](scenarios.md#modes).
5. Settles every firing: spent when its action applied, and back to the budget when it did not.
6. Records an [explanation](observation.md#explanation) of every step.

Rules never see each other directly.
Only priority decides between them.

The session evaluates against a snapshot of the armed rules.
The snapshot holds each rule with its selector and its preset resolved, in priority order,
so a call looks up no name.
