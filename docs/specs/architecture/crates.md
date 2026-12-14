# Crate layout

The workspace splits GaslightMQ into many small crates.
Each crate holds one district of the [town plan](../townplan/README.md),
or one component of the [engine](README.md#components).
This document describes the target layout.
Moving the current crates to it is a separate plan.

Every crate name starts with `gaslightmq_` and uses underscores, never hyphens.
The name in `Cargo.toml`, the directory and the path in code are then one string,
so one search finds all three.
A family of crates shares a directory, and the path below `crates/` spells the name:
`crates/gaslightmq_definition/api` holds `gaslightmq_definition_api`.
A crate's directory may hold its conformance crate, and no other crate:
`crates/gaslightmq_selector/conformance` holds `gaslightmq_selector_conformance`.
The tables leave the prefix out: `selector` is the crate `gaslightmq_selector`.
Two crates stand apart: the facade is plain `gaslightmq`, and the binary is `gmq`.
The workspace's own checks are tooling, and not product code: they live in `xtask/`, outside these tables.

## Principles

- **Logic is sans-IO.**
  A sans-IO crate has no async code, no sockets, no file access, no system clock and no global randomness.
  It takes inputs and the current time as arguments, and returns what should happen.
  Tests drive it with plain function calls.
- **IO lives at the edge.**
  Only a few crates touch the network, the file system or a runtime.
  They are async and thin, and they call the sans-IO crates.
  No crate comes in a blocking and an async variant.
  See [the IO edge is async](#the-io-edge-is-async).
- **A crate boundary needs a reason.**
  A crate exists because something else reuses it,
  because it keeps a heavy dependency away from the rest,
  or because its types travel to the UI, so it must compile to WebAssembly without the Kafka codec.
  Code that always changes together stays in one crate.
- **An internal crate stays inside the crates that use it.**
  Some crates only hold what other crates share, such as the one rule that every name follows.
  Such a crate is internal, and its types are a detail of the crates that use it.
  A crate that uses one offers types of its own: a selector has a `SelectorName` with a `SelectorNameError`.
  Nothing it offers and nothing it documents names the internal crate or one of its types.
  See [internal crates](#internal-crates).
- **Dependencies follow the town plan.**
  Vocabulary crates depend only on other vocabulary crates.
  Logic crates depend on vocabulary.
  The engine depends on logic.
  Nothing depends on the engine except the binaries and the test library.
- **Definitions live with their domain.**
  The crate that owns a concept owns its definition type and its `serde` mapping.
  The `workspace` crate only assembles and cross-checks them.
- **The UI shares types, not logic.**
  The UI reaches the engine only through the control plane.
  It shares the engine's definition types.
  It runs none of the engine's behaviour and none of the Kafka codec.
  See [what compiles to WebAssembly](#what-compiles-to-webassembly).
- **A name says what a thing means.**
  A type, a variant, a method or a module carries a word of the [glossary](../domains/README.md#glossary),
  or it says what it holds or what went wrong.
  It never says which crate, module or type a thing came from, and it never says how the thing is built.
  A partition number that is not a number is an `InvalidPartition`, and not a `Kernel` error.
- **A value object owns its error.**
  A type that checks its value has an error type of its own, named after it:
  `TopicName` has `TopicNameError`, and `Offset` has `OffsetError`.
  Its constructor, its `TryFrom`, its `FromStr` and its `serde` form all return that type.
  The error holds only what can go wrong with that value, and each variant says what is wrong:
  a topic name is `Empty` or `TooLong`, and an offset is `Negative`.
  A type made of parts says which part failed, and it keeps the error of that part:
  `TopicPartitionError::InvalidPartition` holds a `PartitionNumberError`.
  A whole that checks its members does the same: `SelectorSet` has `SelectorSetError`.
  A type that checks nothing has no error type.
  Types may share their checks as private helpers.
- **A variant is something its caller decides on.**
  What a crate does can fail too: it decodes a frame, tells a lie or opens a listener.
  The crate has error types of its own for that.
  A variant is a case for which the caller does something else: it tries again, it closes a connection, it ends a session.
  The rest of what went wrong is text in the message.
  Operations that fail in different ways have an error each:
  a transport that receives and sends has a `ReceiveError` and a `SendError`.
  Operations that fail in the same ways share one: every call of a client returns a `ClientError`.
  No caller writes an arm for a variant that cannot come from what it called.
  An error that asks for such an arm is two errors.
  A crate that only holds value objects has no error of this kind.
- **A contract holds its errors.**
  A crate that holds a contract holds the errors of that contract, one for each thing the caller asks.
  `backend` is the model.
  A call that gets no answer ends with a `BackendFailure`.
  A listener that clients cannot be sent to gets a `ListenerRejection`.
  An incident that cannot happen gets an `IncidentRejection`.
  The engine does something else with each one, and it never handles two of them in one place.
  An implementation returns only the errors of its contract.
  Those errors hold no error of what an implementation uses:
  a lie returns a `LieError`, whatever it reads or writes to tell its lie.
- **A crate turns the errors it meets into its own.**
  A crate handles an error where it calls what failed: another crate, a library or the system.
  It returns a variant of its own error, in the words of its own subject.
  No variant, field or type names the tool, the library or the mechanism behind a failure:
  a connection is `ConnectionLost`, and the error is no `IoError`.
  What a library or the system said is text.
  The variant keeps it in a field, named `reason`.
  Every field of an error has a name: a variant is `ConnectionLost { reason }`, and not `ConnectionLost(reason)`.
  A variant keeps the error of a crate of the workspace, in a field named `error`, in two cases.
  The error is the error of a part: a `TopicPartitionError` keeps the `PartitionNumberError` of its partition.
  Or the caller reads it: `Refused { error: ResponseError }` of `test_kafka` keeps the error that the broker answered,
  and a test reads from it that its topic exists already.
  In every other case, what the other crate said is text in a `reason`.
  No variant copies the variant below it.
  A crate says what the failure below it means for its own caller, and no more:
  a refusal that cannot rewrite a call is `CallNotRewritten`, whichever of the failures of the surgery stood in the way,
  and what the surgery said is the reason.
  No error is made up to fill a field:
  a backend that finds an answer out of step has no error of the codec to show, so it does not build one.
  Nothing names `dyn Error`: no signature, no field, no doc example and no test.
  A doc example returns one error type, by its name.
- **No error type is `#[non_exhaustive]`.**
  A new variant is a new decision for every caller.
  With the attribute, every `match` outside the crate ends in an arm for whatever comes,
  and that arm takes the new variant without anyone deciding.
  Without it, a new variant breaks every `match` that decides on the error, and someone decides.
- **An error says everything in one message.**
  A file reader, the control plane and the UI show one line, and not a chain of causes.
  A variant that holds another error names its own value first, and then writes that error, once.
  It names the text it read too, when the other error read only a part of it:
  ``lifetime `0 firings`: a count is at least one``.
  A variant that holds a `reason` writes it the same way, once.
  The variant keeps the other error in a field, named `error`, for code that wants to look at it.
  No error type writes `source()`, because a reporter that walks the chain would print the cause twice.
  The path of a value in a file comes from the [reader](storage.md#reading), and not from the error of the value:
  `trigger.every: a count is at least one`.
- **Nothing tunable is hardcoded.**
  A timeout, a wait, a size, a count or an interval that someone may want to change is a property of a configuration.
  The property has a name and a default, and the code that waits or counts reads the property.
  A client waits for a response for its `request_timeout`, which is 30 seconds until someone sets it,
  and not for a `Duration::from_secs(30)` in the code that sends the request.
  A value with rules is a value object: a number of attempts that is at least one is not a plain `u32`.
  A number that the Kafka protocol fixes is not tunable, and stays a constant.
- **A Kafka client has Kafka's own properties.**
  A property that Kafka's own clients have keeps its name, its meaning, its unit and its default in our client.
  The configuration of the Java client is the reference.
  The doc comment of the field names the property, so someone who knows Kafka finds it at once:
  `request_timeout` is `request.timeout.ms`.
  A property that Kafka does not have is added only when the client needs it, and its doc comment says that it is ours.
  No property exists for behaviour that the client does not have.
  The broker follows the same rule with the properties of a broker of Kafka:
  see [the configuration of a simulated cluster](backends.md#the-configuration-of-a-simulated-cluster).

The workspace rules apply to every crate:
Rust edition 2024, native async traits and workspace dependency versions.

## Checks

`cargo xtask` checks the rules of this document that a machine can decide and the compiler cannot see.
`cargo xtask sans-io` runs one check alone.
`just checks` runs them all.
CI builds the checks once, reads their list from `cargo xtask --list`, and runs each check as a job of its own, so a pull request names the check that failed.

| Check | Fails when |
|---|---|
| `dependencies` | A crate depends on a workspace crate that its row does not list, or its row lists one that it does not depend on. A listed crate that does not exist yet is a plan, and passes. |
| `crate-names` | A crate name does not start with `gaslightmq_` or holds a hyphen, or the crate's directory does not carry the name, or a crate's directory holds a crate other than its conformance crate. |
| `wasm-boundary` | A crate that [compiles to WebAssembly](#what-compiles-to-webassembly) reaches `kafka-protocol`. |
| `workspace-rules` | A crate builds with another edition than 2024, depends on `async-trait`, or names a dependency without `workspace = true`. |
| `sans-io` | [Sans-IO code](#sans-io-code) is async, or it names a runtime, a socket, the file system, the system clock, the process or global randomness. |
| `wrapped-errors` | An error type holds another error in a field that is not named `error`, its `source()` returns something other than `None`, or it makes another error its source. |
| `internal-crates` | A crate names an [internal crate](#internal-crates) it depends on, or one of its types, in something that other crates see or in a doc comment. |
| `dyn-errors` | Code, a test, a benchmark, an example or an example in a doc comment names `dyn Error`. |
| `exhaustive-errors` | An error type, or a variant of one, is `#[non_exhaustive]`. |
| `error-fields` | An error type has a field without a name, or its field `error` holds something else than an error of a crate of the workspace: an error of a library or of the system, or text. |
| `error-messages` | The message that an error type derives leaves out its `error` or its `reason`, or writes it more than once. |
| `error-conversions` | A `From` makes an error type from an error of a library or of the system. |
| `test-support` | A crate that is no [test support](#test-support-crates) builds with a test-support crate, through a dependency or a build dependency of its own or of a crate it builds with. Or a crate with the name of test support does not declare itself. |
| `ci-parity` | The CI workflow leaves a check without a job, because no matrix takes its entries from `cargo xtask --list`, or it has no job that runs a recipe of `just ci`, or the job `ci-success` does not need one of the other jobs, so a failure of that job does not block a merge. |
| `no-c` | A build of what ships compiles or links C, or needs a tool beside a C compiler, that the [lists of accepted C](#c-code) do not name for that build and target. It reads the graphs that the root `Cargo.lock` pins, and cargo fetches the sources of a package that the machine does not hold. |
| `crypto-provider` | A crate other than `tls` names a crypto provider in its code or in its manifest, also through a feature of a library that turns one on under another name or a library whose defaults turn one on, as the check lists them with their reasons. `tls` turns one on in a dependency rather than in its features, or a feature of its turns on a provider that is not its own. A crate pins a provider: it turns on the feature of a provider of a crate of the workspace for every build, in a dependency or in a feature that is no feature of a provider, its own or one below; only `default` turns on its own `rustls-aws-lc-rs`. A dev-dependency may pin one, and so may `ui` in its table for the targets that are not `wasm32`, where only its tests build. A crate with the provider features lacks one of them, lacks `rustls-aws-lc-rs` among its default features, or passes one to no crate below. Or a crate depends on a crate with those features and leaves its default features on. |
| `ui-tokens` | A Rust file of `ui` holds a string that styles without the tokens of its theme: a raw colour such as `#5e6ad2` or `rgb(`, a Tailwind arbitrary value such as `w-[216px]`, a class that names a colour of Tailwind's palette such as `bg-zinc-900` or `text-white`, or a `dark:` variant. |
| `ui-theme` | The theme of `ui`, `tailwind.css`, holds a colour that is no OKLCH, or a colour token that the dark theme of `@theme` or the light theme of `[data-theme="light"]` lacks. |
| `kafka-parity` | The codec or the broker does not follow [Kafka's own definitions of its protocol](#the-definitions-of-kafka): the broker advertises other versions of an API than a broker of that Kafka, the codec does not read and write back a message of a spoken API as its definition describes it, at a version that Kafka advertises, or it does not know an error code. Or the definitions are of another version of Kafka than the one the tests run, or a file of them is not the one that Kafka published. |

A check reads the names in the code, and not what the code does.
The documentation of each check, in `xtask/src/`, says what it does not catch.
The other principles need a reviewer.

### Sans-IO code

A crate whose row does not say "This crate does IO" is sans-IO as a whole.
The `sans-io` check reads its dependencies and every file of its source.

A crate that does IO declares the modules it keeps sans-IO in its `Cargo.toml`:

```toml
[package.metadata.gaslightmq]
sans_io_modules = ["logic"]
```

The check then reads `src/logic.rs`, or `src/logic/mod.rs` and every file below `src/logic/`, as it reads a sans-IO crate.
A sans-IO module names nothing of its own crate outside the sans-IO modules.
A module that holds the types it works on, such as a configuration or an error, is therefore declared too.

A trait of a sans-IO crate may declare an async method, because a declaration runs nothing.
[`backend`](#the-backend-seam) declares its contract that way, and so do the crates that hold [a store trait](#the-store-seam).
The return type of such a method may name the future it returns, where the trait declares the method and where a type implements it.
Nothing else in sans-IO code names a future, and no sans-IO code has an async block.

Some sans-IO code awaits a store: the crates `definition_memory` and `workspace`, the conformance crates, and one module of the crate of a definition.
That module, `store`, holds its store trait, whose methods with a body read what the store lists.
The module `store` of `definition_api` is such code too: the contract answers there for a store that nobody else changes,
in the methods with a body that such a store keeps as they are.
The check lets this code have async functions with a body and await, and no other async code.
A method of a trait whose whole body is one async block counts as such a function: it is written out so that its signature can say that its future is `Send`.
This code makes no other future, and it names no task and no runtime, so it starts nothing, waits for no timer and never blocks.
Everything else in the crate of a definition is held to the rule of every sans-IO crate.

`recording_segments` awaits in the same way: the [backing](#the-recording-seam) it is handed, and nothing else.
It awaits in two modules: `storage`, which keeps the storage contract over a backing, and `memory`, the backing in memory.
Its framing, its order of writing, its recovery and its budgets are plain functions over bytes, and the check holds them to the rule of every sans-IO crate.

`world_seed` awaits in the same way: the [reader](#the-recording-seam) of a recording that it is handed, and nothing else.
It awaits in one module, `read`, which goes through the entries that the reader hands out.
What it makes of a call is plain functions over frames, and the check holds them to the rule of every sans-IO crate.

### Internal crates

A crate declares itself internal in its `Cargo.toml`:

```toml
[package.metadata.gaslightmq]
internal = true
```

Its row says "This crate is internal".
The `internal-crates` check reads the name of the crate and of every type it exports,
and then every crate that depends on it.
In such a crate, only private code names them: a private `use`, a private field and the body of a function.
A public function, field, type alias or trait does not name them,
and neither does an implementation of a trait or a re-export.
No doc comment names them either, and no example in one.

### The crypto provider of a build

Encryption needs a library of cryptography, and a build picks one of two with a feature.
The features carry the names of the libraries, because the library is all that they mean: someone who builds GaslightMQ picks one by its name.
They are in the `Cargo.toml` files, in the recipes and in this section, and nowhere else: no type, no variant, no field, no error and no message names a provider.

| Feature | The build encrypts with | It compiles |
|---|---|---|
| `rustls-aws-lc-rs`, the default | `aws-lc-rs`. It offers the post-quantum key exchange `X25519MLKEM768` first. | The C of `aws-lc`, with a C compiler alone on the targets of the image. |
| `ring` | `ring`. It offers no post-quantum key exchange. | The C and the assembly of `ring`, with a C compiler alone. |

- **`tls` holds them, and the others pass them on.**
  `control_client` has both and hands them to `tls`, and `test`, `testcontainers`, `gaslightmq` and `gmq` have both and hand them to the crates below them.
  Each of these crates has `rustls-aws-lc-rs` among its default features.
  `control_server` encrypts nothing yet, so it has no such feature, and only its test behind a proxy takes `tls`, as a dev-dependency.
- **`tls` is a crate of native targets.**
  `control_client` depends on it on every target but `wasm32`, behind its feature `native`.
  A build of `control_client` for the browser, with every feature, therefore builds no `tls` and no provider, and needs none: the browser encrypts.
  `ui` names `wasm` of `control_client` for `wasm32`, and `native` with the default provider for every other target, where only its tests build.
- **A build names its provider once.**
  Every dependency of the workspace on one of these crates turns its default features off, and names the features it wants.
  A crate deep in the graph therefore never turns the default provider on behind a build that asked for the other one.
- **One function picks the provider.**
  It is `crypto_provider()` of `tls`, and every configuration of encryption is built with what it returns.
  A provider that the program installed for its whole process wins, so a program that uses the facade or a test library decides for itself.
  Otherwise `aws-lc-rs` wins when its feature is on, and `ring` when it is on alone.
- **Both features on is a valid build.**
  Features add up, and `--all-features` turns both on: the build then encrypts with `aws-lc-rs`.
  Nothing relies on the library of TLS to pick a provider from its own features, which fails with both on.
- **No feature on does not build.**
  A build of `tls` without a provider stops with one message: it names the two features and says how to turn one on.
- **The released binary and the image have the default.**
  `gmq` of a release and of the image encrypts with `aws-lc-rs`.
  The builder of the image needs nothing new for it: a C compiler and the headers of its C library, which it has. It needs no CMake, no assembler of its own and no generator of bindings.
- **Windows is no target.**
  Nothing builds or checks GaslightMQ for Windows. `aws-lc-rs` needs more tools there, and `ring` is the provider that someone who tries would take.

What `tls` offers, to `control_client` alone. It is internal, so nothing that `control_client` offers names it.

| Item | Is |
|---|---|
| `crypto_provider()` | The provider of the build, or the one that the process installed. It returns the provider as the library of TLS has it, and never fails. |
| `Authorities` | The certificates of authorities that a client trusts in place of those of its machine. `Authorities::from_pem(text)` reads them and returns an `AuthoritiesError`: `Empty` when the text holds no certificate, and `Malformed { reason }` when one does not read. It keeps the text, and `as_pem()` hands it out. It reads no file. |
| `ClientEncryption` | What a native client encrypts its connections with: TLS 1.2 and 1.3, the provider of `crypto_provider()`, and the checks of a certificate. `ClientEncryption::trusting(&authorities)` trusts those authorities alone and never fails. `ClientEncryption::trusting_the_machine()` reads the authorities of the machine, and returns a `ClientEncryptionError::MachineAuthoritiesUnread { reason }` when the machine does not hand them out. `ClientEncryption::trusting_nobody()` trusts no authority and never fails: the HTTP client of `control_client` needs an encryption for an `http` address too, which reads no authorities, and a client whose machine did not hand its authorities out trusts nobody. `configuration()` hands out the configuration as the library of TLS has it, which the HTTP client and the WebSocket of `control_client` both take, so both trust the same. |
| `certificate_refusal(&failure)` | Reads the failure of a connection, with every cause it holds, and returns what was wrong with the certificate as text, or nothing when the connection failed for another reason. |

The module of `Authorities` and of the two errors is sans-IO, and `tls` declares it so.
`control_client` has `CertificateAuthorities` and `CertificateAuthoritiesError` in a module `authorities` of its own, which it declares sans-IO beside `configuration` and `error`: a `CertificateAuthorities` holds an `Authorities` in a private field, and its error has the two variants of `AuthoritiesError`, each made where `from_pem` is called.
The module, the property `authorities` and the variant `NotTrusted` exist on native targets alone.

The recipes of `just`. Each is a dependency of `just ci`, has a job of its name in CI that runs it, and is in the `needs` of the job `ci-success`, as the `ci-parity` check asks.

| Recipe and job | Runs | Proves |
|---|---|---|
| `test` | Every test of the workspace, with every feature, so with both providers on. | Everything works with `aws-lc-rs`, and with both features on. |
| `test-ring` | `cargo test` of `tls`, of `control_client`, and of the test `control_over_https` of `gmq`, each with `ring` in place of the default provider and its other default features as they are. | Everything that encrypts works with `ring` alone. |
| `provider-features` | `cargo check` of each crate that has the features, three times: with `ring` in place of the default provider, with the default features, and with every feature. | Every crate passes the features on, and each combination builds. |
| `test-image` | As before: it builds the image and runs the tests against it. | The default provider builds for the target of the image, as a static binary. |

Every test that encrypts lives in `tls`, in `control_client` or in `control_over_https` of `gmq`, so `test-ring` runs all of them.
[The tests of the address of a control plane](control-plane.md#the-address-of-a-control-plane) say what each of them does.

- **A test names no provider.**
  A test that needs a server that encrypts, for the client under test, builds it with `crypto_provider()` of `tls`, which its crate takes as a dev-dependency, with the library of TLS and a maker of certificates.
  The tests of `tls` itself are the exception: they say which provider a build has.
- **The provider is the one of the features**, a test of `tls`.
  With `rustls-aws-lc-rs` on, the first key exchange that `crypto_provider()` offers is `X25519MLKEM768`, and a connection to a server that offers only that one agrees on it.
  With `ring` alone, the provider offers no such key exchange, so the build has no server that offers it alone, and no connection agrees on it: a `ring` build holds no implementation of the exchange to build that server with.
  The recipe that runs the test names the provider that it expects, `aws-lc-rs` in `test` and `ring` in `test-ring`, and a test of `control_client` and one of `gmq` check it too, so a `ring` build that a default feature leaked into fails.
- **No provider of the process is needed**, a test binary of `tls` of its own.
  It installs no provider, and builds a `ClientEncryption`.
  It fails when something asks the library of TLS for a provider of its own choosing.
- **A provider of the process wins**, a second test binary of `tls` of its own.
  It installs the provider of the build with the key exchange `X25519` alone, and a connection to a server that offers `X25519` and `X25519MLKEM768` agrees on `X25519`.

The `crypto-provider` check reads every Rust file of the workspace, tests, examples and benchmarks among them, and every `Cargo.toml` of the workspace, with what each inherits from the root manifest.
The projects in `examples/` are workspaces of their own and stand for the project of a user, who takes the default features: the check reads none of them.
Outside `tls`, no file names a module or a feature of a provider.
The `no-c` check says the same for the graph, without a build: the default build holds the C of `aws-lc` and not that of `ring`, and the `ring` build the other way round.

### C code

What ships compiles as little C as it can, and every piece of it is on a list with its reason.
The `no-c` check reads the dependency graph that the root `Cargo.lock` pins, as `cargo tree` gives it for each crate that ships, each build and each target, without a build, and the `links` of each package, as `cargo metadata` gives it.
Cargo fetches the sources of a package that the machine does not hold yet, because the graph of a build needs the manifest of every package in it: the job of the check in CI keeps them in its cache, and fetches on a run that misses it.
The check reads the two lists below from this document, so they are the only lists.
A violation names the target, the build, the crate that ships, the crate that breaks the rule, the path of dependencies from the one to the other, and what to do: put the crate on a list with its reason, or remove the dependency.

A crate compiles C when a C compiler driver, `cc`, or CMake, `cmake`, is anywhere below its build dependencies: also through a helper of a build, such as `cxx-build`, or a crate of sources that builds a library.
A crate links a library when its name ends in `-sys` or its manifest names a library in `links`, which also says that it links one built before.
Both are read from the graph, and neither from a name alone: a crate that links or declares and compiles nothing is on the second list below.

| What ships | The check reads it for | In these builds |
|---|---|---|
| `gmq`, `gaslightmq`, `test` and `testcontainers`, with everything they build with and everything their build scripts build with. | `x86_64-unknown-linux-musl` and `aarch64-unknown-linux-musl`, the targets of the image, `x86_64-unknown-linux-gnu` and `aarch64-apple-darwin`. | The default features, and `ring` in place of the default provider with the other default features as they are. |
| `ui`, the same way. | `wasm32-unknown-unknown` alone: its build for another target is for its tests, and does not ship. | The default features. |

A dev-dependency does not ship, and neither does a test-support crate or the tooling in `xtask`.

It fails, with the crate and the path of dependencies that leads to it, when a build of a target holds:

- a crate that compiles C and is not on the first list for that build;
- a crate that links a library and is on neither list for that build and target;
- a generator of bindings, or the bindings of OpenSSL, anywhere;
- CMake or a probe for a library of the system, as a build dependency of a crate that the first list does not allow it for;
- the C of a provider that the build did not ask for: `ring` in the default build, or `aws-lc-sys` and `aws-lc-rs` in the `ring` build;
- for `wasm32`, a crate of the target that compiles C at all.

A crate that only the machine that builds runs, a build dependency or a procedural macro and everything below them, is built for that machine and not for the target, and which such crates a build brings depends on the system of the machine.
The check judges such a crate by the rows for the native targets of the system of the machine that it runs on, Linux or macOS, in every build, the browser's among them: the first list for that build, or the second list for one of those targets.
It runs on no other system.

The first list: the crates that compile C, on the four native targets. A build is `default` or `ring`, and the tools are the build dependencies beside the compiler that the crate may have.

| Crate | Builds | Tools | Reason |
|---|---|---|---|
| `aws-lc-sys` | `default` | `cmake`, `pkg-config` | The crypto provider of the default build. It has CMake and a probe for libraries among its build dependencies, and runs neither on these targets. |
| `ring` | `ring` | — | The crypto provider of that build. |
| `zstd-sys` | `default`, `ring` | `pkg-config` | Zstandard: the codec of a [recording](recording-storage.md), which `recording_compression` picked, and one of the codecs of Kafka's records, through the Kafka codec. Its build script has a probe for the library of the system, and uses it only when someone tells it to. |
| `lz4-sys` | `default`, `ring` | — | LZ4: one of the codecs of Kafka's records, through the Kafka codec. A proxy and a broker read whatever a client sends. |

The second list: the crates that link or declare a library and compile nothing of their own.

| Crate | Targets | Reason |
|---|---|---|
| `linux-raw-sys` | `x86_64-unknown-linux-musl`, `aarch64-unknown-linux-musl`, `x86_64-unknown-linux-gnu` | The system calls of Linux, declared in Rust. |
| `core-foundation-sys` | `aarch64-apple-darwin` | Declarations of a framework that every macOS has. It comes with reading the authorities of the machine. |
| `security-framework-sys` | `aarch64-apple-darwin` | The same, for the framework that holds the authorities of the machine. |
| `aws-lc-rs` | `x86_64-unknown-linux-musl`, `aarch64-unknown-linux-musl`, `x86_64-unknown-linux-gnu`, `aarch64-apple-darwin` | The crypto provider of the default build, over the library that `aws-lc-sys` compiles. Its `links` passes that library on, and it compiles nothing. |
| `prettyplease` | `x86_64-unknown-linux-musl`, `aarch64-unknown-linux-musl`, `x86_64-unknown-linux-gnu`, `aarch64-apple-darwin` | Writes Rust for a procedural macro of the Avro library, while the build compiles, and does not ship in the binary. Its `links` only keeps one version of it in a build, and it links nothing. |
| `wasm-bindgen-shared` | `x86_64-unknown-linux-musl`, `aarch64-unknown-linux-musl`, `x86_64-unknown-linux-gnu`, `aarch64-apple-darwin`, `wasm32-unknown-unknown` | What the bindings of the browser share, in the browser and in their procedural macro, which the machine that builds runs. Its `links` only keeps one version of it in a build, and it links nothing. |
| `js-sys` | `wasm32-unknown-unknown` | Declarations of what a browser has. |
| `web-sys` | `wasm32-unknown-unknown` | The same. |

Today the default graph of what ships holds `aws-lc-sys`, `zstd-sys` and `lz4-sys` and no other C, and the `ring` graph holds `ring`, `zstd-sys` and `lz4-sys`.
`testcontainers` holds a library of TLS without a provider, through the client of the container runtime that it uses: it compiles no C, and it encrypts nothing, because the crate reaches the runtime on its socket.
Once `testcontainers` passes a provider on, that library gets the provider of the build, and no second one: a provider that a dependency turned on by itself is C that the build did not ask for, and fails the check.

The check runs once more against a graph with a planted violation of each kind, and fails unless it finds every one.

### The definitions of Kafka

Kafka defines every message of its protocol in a JSON file, and generates its own code from those files.
`xtask/kafka/` holds a copy of them, of the version of Kafka that the [real cluster of the tests](#a-real-cluster-in-a-test) runs, beside the two Java files that say what the JSON does not: the error codes, and the lowest version of Produce that a broker advertises.
It holds the request and the response of every API that a broker answers, and leaves out what no check reads: the messages that only controllers answer, the headers, and the records of Kafka's own logs.
The copy is in the repository, so the check needs no network, and a pull request that moves to another Kafka shows the change of the protocol as a diff.
`just protocol-refresh` with a version fetches the files of that tag of Kafka, and writes the SHA-256 of each beside them.
The check fails for a file that is not the one that Kafka published.

The tests that send the same requests to a broker and to a real cluster share the codec on both sides, so a fault of the codec hides from them.
`kafka-parity` is the check for that fault, and it runs without Docker:

- **It asks the broker.**
  It starts a broker in its own process, sends it `ApiVersions`, and holds the answer against the versions of the definitions: those of the request, without a latest version that is not stable yet, and for Produce from the lower version that the Java code names.
- **It has the codec read a sample of every message.**
  For each API that the broker speaks, and each version that Kafka advertises, it writes a request and a response from the definition, with every field and every tagged field of that version set to a value that is not its default.
  The codec reads the sample and writes it back, and the bytes are the same.
  A codec that lacks a field, a tagged field or the whole version fails there.
- **What is behind stands in a list, with what it is.**
  The codec is generated from the definitions of the same Kafka, so it lacks nothing today.
  When the tests move to a newer Kafka before the codec does, the versions and the error codes that it lacks stand in the check, each with what it brought.
  Every API of a broker of Kafka that the broker [does not speak](backends.md#what-the-broker-speaks) stands there too, with its reason.
  An entry that is no longer needed fails the check, so the lists only shrink.

### Test-support crates

A test-support crate is for the tests of other crates.
It holds what several of them test with: the check of a contract, or a cluster of real brokers.
It never ships, so only a dev-dependency names it.

A crate declares itself test support in its `Cargo.toml`:

```toml
[package.metadata.gaslightmq]
test_support = true
```

Its row says "This crate is test support".
The `test-support` check reads the dependencies and the build dependencies of every crate that does not declare itself,
and follows them through the workspace.
None of them leads to a test-support crate.
A test-support crate may build with another one: the check of a store of selectors builds on the check of every store.

A crate whose name ends in `_conformance` is test support, and so are `test_kafka` and `test_clients`.
The check fails when such a crate does not declare itself, because it would then pass as a crate that ships.

| Test support | For the tests of |
|---|---|
| `definition_conformance` | Any store of definitions. |
| `selector_conformance`, `rule_conformance`, `scenario_conformance`, `surface_conformance`, `environment_conformance`, `world_conformance` | A store of the kinds that the crate before the `_conformance` defines. |
| `recording_conformance` | Any storage of recordings. |
| `recording_segments_conformance` | Any backing of the segment layout. |
| `test_kafka` | The crates that speak to a real Kafka cluster. |
| `test_clients` | The broker and the proxy, held to clients that share no code with them, and the examples as their READMEs run them. |

## Layers

```mermaid
flowchart BT
  V["Vocabulary<br/>kernel · resource · field · clock · wire · lie · incident · call · definition_*"]
  T["Targeting and injection<br/>selector · selector_conformance · trigger · rule · rule_conformance · combine · wire_edit · lie_*"]
  P["Session and pipeline<br/>session · pipeline"]
  S["Scenarios<br/>scenario · scenario_conformance"]
  O["Observation<br/>journal · traffic · index · recording · recording_compression · recording_segments"]
  W["World and backends<br/>backend · schema · virtual_log · world · world_seed · sim_* · broker · overlay"]
  F["Workspace<br/>environment · environment_conformance · workspace"]
  C["Control<br/>surface · surface_conformance · quick_inject · control_api"]
  IO["IO edge<br/>clock_waitable · listener · engine · host · backend_upstream · schema_registry<br/>workspace_fs · recording_segments_fs · control_server · control_client · tls"]
  A["Applications<br/>gmq · gaslightmq · ui · test · testcontainers · kafka_client_* · test_kafka · test_clients"]

  T --> V
  P --> T
  S --> T
  S --> O
  O --> V
  O --> T
  W --> V
  W --> T
  W --> O
  F --> T
  F --> S
  F --> W
  F --> C
  C --> T
  C --> S
  IO --> P
  IO --> S
  IO --> O
  IO --> W
  IO --> F
  IO --> C
  A --> IO
  A --> C
```

An arrow means "depends on".
Every crate outside the IO edge is sans-IO.
The tables list each IO crate next to the domain it serves, and mark it with "This crate does IO".

## Crates

### Vocabulary

Vocabulary crates hold types and almost no behaviour.
Every other crate speaks in them.

| Crate | Holds | Depends on |
|---|---|---|
| `kernel` | The value objects of Kafka: topic names and IDs, partition numbers, offsets, positions such as `orders.eu/3`, broker IDs, epochs, the IDs of clients, groups and producers, and API keys and error codes with the names Kafka gives them. Also the parts of an [ACL binding](../domains/acls.md#bindings), with the names Kafka gives them: the resource that an operation is done on, which is a kind and a name, the pattern type with which a binding covers resources, the principal, the host, which is every host, one address or a range of addresses, the operation and the permission, the binding that they make, and the filter that matches bindings. Each part that checks its value owns its error: an `AclResource` has its `AclResourceError`, for a kind that Kafka does not have, an empty name and a cluster of another name than `kafka-cluster`; a `Principal` its `PrincipalError`; an `AclHost` its `AclHostError`, for an empty host and for a range that is none; and an `AclOperation`, an `AclPermission` and a `PatternType`, which are read from text, an `AclOperationError`, an `AclPermissionError` and a `PatternTypeError`. An `AclBinding` has its `AclBindingError`, which says the part that failed and keeps the error of that part. A binding holds none of the values that only a filter has, such as any operation, so it has no error for them. Also the principal that a client can be, a `UserPrincipal` with its `UserPrincipalError`: `User:` and a name, and never `User:*`. An entry of the [principals](../domains/acls.md#the-principals-of-a-world) of a World names one, the authorizer answers a client as one, and it turns into the `Principal` that a binding names, which takes every kind and `User:*`. Also `Glob`, the [glob](../domains/targeting.md#patterns) that a text is held against, with its `GlobError`: a selector tests a field with it, and a World knows a `client.id` by it, so `world` needs no crate of targeting. Each type only holds valid values. | — |
| `resource` | The [resource](control-plane.md#resources) vocabulary: the name and the title of a resource, with the one rule that each of them follows. They are the rules of the [name](../domains/rules.md#names) and the [title](../domains/rules.md#titles) of a rule. Each kind of resource has a name and a title of its own that wrap them, so the name of a selector never stands where the name of a rule belongs. Also what a process keeps beside a resource: the [revision](identity.md#revision), with the counter that gives it, and the IDs that nobody counts, each made from the 128 random bits that its caller hands in: the [ID of a run](identity.md#run), and the ID of a [presence](control-plane.md#presence). It writes each of them into the crate that gives, holds or carries it, as it writes the names and the titles, so that crate offers them as its own. This crate is [internal](#internal-crates). | — |
| `field` | The [field vocabulary](../domains/targeting.md#fields): field names, their typed values, and the `FieldSource` trait that a live call and a recorded call both implement. Also the parts of a call, and the [target](../domains/lies-and-incidents.md#target) that a match yields. Every district of the town plan [shares this vocabulary](../townplan/README.md#targeting-is-a-shared-kernel). | `kernel`, `clock` |
| `clock` | The [clock](README.md#clock): a `Clock` trait, the virtual clock, and instants that do not come from the system. Also the instant in UTC to the millisecond, which names when a recording started, and the `UtcClock` trait that hands out the current one: an instant is such a clock that stands still, and the wall clock of `clock_waitable` is another. | — |
| `clock_waitable` | The clocks that a task waits on: a `WaitableClock` trait, which says when a clock reaches an instant, the wall clock, which also tells the instant in UTC that names a recording, and a clock that moves when its owner moves it, which is the virtual clock behind a handle. An engine waits on the clock that whoever starts it hands over. This crate does IO. | `clock` |
| `wire` | The Kafka codec: frames, headers, lazily decoded bodies and record batches. | — |
| `lie` | The [lie](../domains/lies-and-incidents.md#lies) vocabulary: kind, stage, combination class, aspect and priority, the definition of every lie kind as data, and a lie with the [target](../domains/lies-and-incidents.md#target) it applies to. It holds no behaviour. See [lies as crates](#lies-as-crates). | `field`, `kernel`, `clock` |
| `incident` | The [incident](../domains/lies-and-incidents.md#incidents) vocabulary, the expansion into consequences, and the support a backend declares for each kind of incident. "ACLs added", "ACLs removed" and "ACLs replaced" each hold a [set of bindings](../domains/acls.md#the-set-of-an-incident) of `kernel`, and the last one the [scope](../domains/acls.md#the-scope-of-a-replacement) that it replaces: a principal, a resource pattern or both. Their definition writes the set [as every binding is written](../domains/acls.md#writing-a-binding), with resources whose names the call may give, and every name that a call offers goes into the one set of one incident. A replacement expands into what it removes and what it adds, from the bindings of its scope that the World answers, and the set of the other two narrows to the bindings that change, from the ones of it that the World says it has. Both happen when the broker applies the incident, and never before. A scope and a set check nothing beyond their parts, so neither has an error of its own. | `kernel` |
| `call` | The [call](../domains/observation.md#call) record: identity, request summary, truth, delivered response, verdict, explanation and timing. | `field`, `lie`, `incident`, `kernel`, `resource`, `clock` |
| `definition_api` | The [store contract](#the-store-seam): the one async trait through which the definitions of one kind are listed, read, created, updated and deleted, and the errors of each. Through it, a store also says what a write would lose, and what changed behind it. A definition is whatever someone defined under a name, and the crate knows no kind of definition. It holds no logic and needs no runtime. | — |
| `definition_memory` | The store that keeps the definitions of one kind in memory, for any kind: for tests, and for an engine that runs [without a workspace](storage.md#without-a-workspace). It knows no kind of definition. | `definition_api` |
| `definition_text` | The text of one definition, as a file of a [workspace](storage.md#workspace) holds it: read with the path of the key that failed, and written from a definition. Also the macro that writes that text inside Rust code, as the entries of a map whose values are words of the YAML or Rust expressions in parentheses, so a test writes a rule as its file does. It knows no kind of definition, does no IO, and compiles to WebAssembly. | — |
| `definition_conformance` | What every store does, as one check that the tests of any store run. Whoever runs it hands in the definitions that it stores, so it knows no kind of definition. This crate is [test support](#test-support-crates). | `definition_api` |

### Targeting and injection

| Crate | Holds | Depends on |
|---|---|---|
| `selector` | Conditions, selectors, includes and scope. A `matches` condition holds the `Glob` of `kernel`, and the crate re-exports `Glob` and `GlobError` as before: whoever builds a condition names them here, so `index`, `quick_inject`, `control_api` and the UI change nothing, and `index` still needs no `kernel`. The set of selectors, which resolves includes into effective selectors. Matching against a `FieldSource`, with the [target](../domains/lies-and-incidents.md#target) a match yields and the evaluation pass that decides it, and whether a selector can match a stretch of calls from the values that its [summary](recording-storage.md#summary) lists. An index of selectors by API. Also the [store trait](#the-store-seam) of the selectors, with the store in memory behind a feature. | `field`, `kernel`, `resource`, `definition_api`, `definition_memory` |
| `selector_conformance` | What a store of selectors does, as a check that the tests of any store of selectors run: the store contract with selectors, and who includes a selector. This crate is [test support](#test-support-crates). | `selector`, `definition_conformance`, `kernel` |
| `trigger` | [Triggers](../domains/rules.md#trigger), counters, dice, budgets and lifetimes. | `clock` |
| `rule` | The rule definition, the [preset](../domains/lies-and-incidents.md#presets), the rule's state, and the immutable snapshot of armed rules in priority order. The snapshot [evaluates a call](../domains/rules.md#evaluating-one-call): for each pass and each matching rule, the target, what the trigger rolled, and the lie or the incidents it fired. Also the [store traits](#the-store-seam) of the rules and of the presets, with the stores in memory behind a feature. | `selector`, `lie`, `incident`, `trigger`, `field`, `kernel`, `resource`, `clock`, `definition_api`, `definition_memory` |
| `rule_conformance` | What a store of rules and a store of presets do, as checks that the tests of any such store run: the store contract with rules and with presets, and which rules use a selector or a preset. This crate is [test support](#test-support-crates). | `rule`, `definition_conformance`, `selector`, `lie`, `kernel` |
| `combine` | [How lies combine](../domains/lies-and-incidents.md#how-lies-combine): which lies conflict, which win by priority, which are shadowed or pre-empted, across [both evaluation passes](request-pipeline.md#two-evaluation-passes). Also what the lies that apply do to the call at each stage: the refusals and rewrites per target, the summed delay and the maximum throttle. | `lie`, `field`, `clock` |
| `wire_edit` | Surgery on requests and responses: remove partitions, merge responses, synthesize an error response for any API, map topic IDs to names. It also reads what a response says about each [part](../domains/lies-and-incidents.md#target) of its request, and the error code of the response itself. | `wire`, `field`, `kernel` |
| `lie_api` | The contract between the pipeline and a lie kind: the `Lie` trait, and the effect that one lie asks the pipeline for. A lie gets the request decoded, with its parts named. Also the behaviour of timing, silence and hang-up. See [lies as crates](#lies-as-crates). | `lie`, `wire`, `wire_edit`, `field` |
| `lie_refusal` | Refusals for every API, before forwarding and after the response. | `lie`, `lie_api`, `wire_edit`, `wire`, `field`, `kernel` |
| `lie_topology` | Rewrites of Metadata, `FindCoordinator` and `DescribeCluster`. | `lie`, `lie_api`, `wire_edit` |
| `lie_data` | Altered, dropped, duplicated, reordered and corrupted records. | `lie`, `lie_api`, `wire_edit`, `schema` |
| `lie_progress` | Rewrites of watermarks, log start offsets and committed offsets. | `lie`, `lie_api`, `wire_edit` |
| `lie_config` | Rewrites of `DescribeConfigs` responses. | `lie`, `lie_api`, `wire_edit` |

### Session and pipeline

| Crate | Holds | Depends on |
|---|---|---|
| `session` | The state of one [session](../domains/session.md), which its pipeline owns: lifecycle, identity, session key, per-session counters, in-flight calls, response ordering and the stalled state. Also the client context that sessions share, which lists the clients that have one, and the count that gives every call of an environment its [call ID](identity.md#call-id). | `field`, `kernel`, `call`, `wire`, `trigger`, `clock` |
| `pipeline` | The [request pipeline](request-pipeline.md) as a state machine: all stages, both evaluation passes and partial refusals. Also the topics that a proxy knows by ID, which its sessions share. While a recording runs, a call that arrives hands the [frames it holds](recording-storage.md#handing-frames-to-the-recorder) out with its record: the request, the answer of the real cluster when the overlay changed it, the truth and the response that the client received. | `wire`, `wire_edit`, `selector`, `rule`, `trigger`, `lie`, `lie_api`, `combine`, `session`, `call`, `incident`, `field`, `kernel`, `clock` |

### Scenarios

| Crate | Holds | Depends on |
|---|---|---|
| `scenario` | The [scenario](../domains/scenarios.md) definition: its [mode](../domains/scenarios.md#modes), the rules it owns or names, and the [steps](../domains/scenarios.md#sequence) of a Sequence with the condition that ends each one. It checks what one scenario holds, and leaves what it names to the workspace. Also the [store trait](#the-store-seam) of the scenarios, with the store in memory behind a feature. Also the scenario resolved against the rules, the selectors and the presets of a workspace, which says the incidents that the backend of an environment must support, and the run: the step machine of a Sequence, which counts the calls of a step by their IDs and their fields, hands out the budget of a step that ends on firings, says when a step that ends after a time ends, and gives the rules that the scenario keeps armed in the order of its mode. It takes calls and time, and says what to arm and disarm. Also [capture](../domains/scenarios.md#capture): it reads the entries of a journal, marks every arm and disarm of the live set with its time, keeps a live rule as it was armed, and gives a step for every change when it stops, with the live rules that the steps arm. It takes journal entries, and the definition of a live rule as it arms. | `rule`, `selector`, `trigger`, `call`, `field`, `incident`, `journal`, `resource`, `clock`, `definition_api`, `definition_memory` |
| `scenario_conformance` | What a store of scenarios does, as a check that the tests of any store of scenarios run: the store contract with scenarios, and which scenarios name a rule, a selector or a preset. This crate is [test support](#test-support-crates). | `scenario`, `definition_conformance`, `rule`, `selector`, `trigger` |

### Observation

| Crate | Holds | Depends on |
|---|---|---|
| `traffic` | The live window of recent calls, subscriptions by selector, statistics per rule and per API, the topics, groups and clients that the calls named, and what each client did: its calls of each API, the software it named, and the topics its calls named, as many as its configuration keeps. It takes the record of each call and says which subscriptions it goes to, forgets a client when whoever feeds it says that the client left, and it sends nothing itself. | `call`, `selector`, `rule`, `field`, `kernel` |
| `index` | The [index](../domains/observation.md#index): facets, counts under the active filters, suggested patterns. It takes a call record, or the fields of a call that a reader of a recording built, and reads no recording itself. | `call`, `selector`, `field` |
| `journal` | The [journal](../domains/observation.md#journal): its entries, each with its [number](identity.md#journal-entry-id), its time, its [surface](../domains/observation.md#surfaces), its cause and the revision that its change left, and what changed. Also the name by which an entry names a rule or a definition, the parameter of a rule that an entry names, and the recent journal: it numbers the entries of one environment and keeps the latest in memory, as many as its size says. The start and the stop of a capture are entries too. Also the [ID of a recording](identity.md#recording-id), which the control plane and the UI name a recording by: it lives with the words of the journal, which compile to WebAssembly, next to the name of an environment and the instant of `clock` that it is made of, and `recording` names it as its own. | `incident`, `resource`, `clock` |
| `recording` | The [storage contract](recording-storage.md#the-storage-contract) of recordings: the traits through which a recording is started, appended to, committed, ended, listed, opened and read, and the errors of each. What a recording holds: its [ID](identity.md#recording-id) and the instant it started, which `journal` and `clock` hold and this crate names as its own, its description, its entries, which are session events, calls with their raw frames and journal entries, the position of an entry, the summary of a stretch, and how a recording ended. It owns the [encoding](recording-storage.md#a-message) of every message of a recording, which is an entry, a description, a summary or an end: a message is the archive of a stored type, and the crate holds the stored types of every [version](recording-storage.md#versions) of the encoding, one module for each, with the conversion from each version to the next, the samples of each version and their bytes. It writes entries in the current version. It checks the buffer of a batch once, and then reads it through views of a call, its fields, its explanation, a journal entry and a session event, which copy nothing and allocate nothing. It converts a batch of an older version to the current one first. A view builds the type of `call` or `journal` through its checks when a reader asks for it. It applies the recording mode and blanks credentials where an entry is made, so no storage sees what a recording must not keep. It builds the types of a call and of a journal entry through their checks, so it names the vocabulary that they hold: the value objects of Kafka, the lies and the incidents. It knows no layout, and it needs no runtime. | `call`, `journal`, `wire`, `field`, `kernel`, `lie`, `incident`, `clock`, `environment` |
| `recording_conformance` | What every storage of recordings does, as a check that the tests of any storage run. It writes a small recording of its own for that, in the vocabulary of a call and of a journal. Also a storage in memory, which is the smallest storage that keeps the contract: the check is held to it, and the tests of a recorder or of a reader use it where they need no layout. It hands every entry of a recording back as its type, for a test to compare. This crate is [test support](#test-support-crates). | `recording`, `call`, `journal`, `wire`, `field`, `kernel`, `lie`, `clock`, `environment` |
| `recording_segments` | The [segment layout](recording-storage.md#the-segment-layout), as a storage of recordings over any backing: data segments of compressed blocks, index chunks that describe the segments, and a manifest that lists the index chunks. It keeps the entries that `recording` wrote and the version of the encoding that they have, and never looks into one. It holds the framing of its objects, which is fixed binary: headers, and records that carry the summaries of a span of blocks, of a segment and of an index chunk. It has no message and no stored type of its own. It holds the order of writing, and the recovery of a recording that was cut short, each as plain functions over bytes, and the [memory budgets](recording-storage.md#memory) of one reader and of all readers of a process, which refuse a stream and make none wait. It compresses a block with the codec that a new recording is set to, and unpacks one with the codec that the header of the block names, through [`recording_compression`](recording-storage.md#the-codec), into one buffer that starts at a multiple of 16. Also the [backing contract](recording-storage.md#the-segment-backing): the one async trait through which the layout keeps its three kinds of object and reads them as streams, and its errors. Behind the feature `memory`, the backing in memory. It awaits the backing it is handed, in the module that keeps the storage contract and in the backing in memory, and does nothing else that is async. | `recording`, `recording_compression` |
| `recording_compression` | The [codecs](recording-storage.md#the-codec) of a recording: a compressor and a decompressor over a closed set of codecs, which is none and Zstandard with its level. A reader takes the codec at run time, from the number that a header names it by. Each block is a codec frame of its own, so a reader starts at any block and a torn tail loses the open block alone. It unpacks a block into the buffer of its batch, which starts at a multiple of 16, and it knows no entry and no segment. It is not async and starts no thread: it works on the thread that calls it. It is a crate of its own because it brings the library that compresses. | `recording` |
| `recording_segments_conformance` | What every backing of the segment layout does, as a check that the tests of any backing run. This crate is [test support](#test-support-crates). | `recording_segments`, `recording` |
| `recording_segments_fs` | The backing on files: one directory for each recording, with its segments, its index chunks and its manifest as files. An append is on the disk when it returns, a seal and a replacement happen in one step, and a sealed segment is mapped into memory, so its bytes go into the codec as ranges of the map, and the system is told which ranges come next. A file that grows is read into buffers. Every touch of a file runs on the blocking pool of the runtime. It returns the errors of the backing contract, and has none of its own. This crate does IO. | `recording_segments`, `recording` |

### World and backends

| Crate | Holds | Depends on |
|---|---|---|
| `backend` | The [backend contract](backends.md#contract): the request and answer messages, and the one async trait through which the engine reaches a backend. It holds no logic and needs no runtime. See [the backend seam](#the-backend-seam). | `wire`, `incident`, `call`, `field` |
| `schema` | Record [formats and schemas](../domains/world.md#schemas): a schema of JSON Schema, Avro or Protobuf, read from its text, one feature per format, and the value of a record as one tree that every format shares. It encodes a value with a schema, decodes bytes back into a value, and says where a value does not fit its schema, or where a type that a template gives a value does not, without making the value. Also the framing that the clients of a schema registry expect around a record, and the subjects of a World, each with its schema and the ID of that schema. It [makes up](../domains/world.md#made-up-from-a-schema) a value from the types of a schema, with the draws of the record that it is handed, so the deriving function stays with `virtual_log`. It reads no file and asks no registry. | — |
| `virtual_log` | [Virtual records](../domains/world.md#virtual-records): where the records of a topic come from, as a world definition writes it, with its `serde` mapping; the [template](../domains/world.md#templates), read from its text; the record at a partition and offset as a pure function of the definition; the batch that an offset lies in; and the mapping between offsets and time. It builds the record batches that a Fetch answers with. It holds no state: every answer follows from the definition, the partition, the offset and the instant that it is asked at. A topic whose records come from a recording names it by the ID that `journal` gives a recording. | `wire`, `clock`, `schema`, `kernel`, `journal` |
| `schema_registry` | The [built-in schema registry](backends.md#the-built-in-registry): the HTTP server that answers from the subjects it is handed, on the address it is handed. What it answers to a request is sans-IO code, and the server around it does the IO. This crate does IO. | `schema`, `clock` |
| `world` | The [World](../domains/world.md): the state of a simulated cluster, the start of that state as a world definition gives it, how each incident changes it, and where each topic's records come from. It answers the [topology](../domains/lies-and-incidents.md#consequences) that an incident expands with. Also the world definition, with its name, its title and its `serde` mapping, and the [store trait](#the-store-seam) of the worlds, with the store in memory behind a feature. A world definition names files, and a store hands them out: `world` reads a definition with the texts of its files into the start of a World, its virtual topics and its subjects, and says everything that does not fit, each with the path of its key. It checks a template against its schema from the types of the template, and stores the records of a data file. It holds the [ACL bindings](../domains/acls.md#bindings) of the cluster and whether the cluster has an authorizer, and reads them from the `acls` and the `configs` of a world definition. It has one way to change its bindings, which takes the bindings that go and the bindings that come, changes both in one step and says what it changed: the three incidents go through it, and so do `CreateAcls` and `DeleteAcls` of `sim_acl`, so every change of a binding is checked and held in one place. It answers the bindings of a scope, which a replacement expands with, and which bindings of a set it has. It reads an entry of `principals` into a `UserPrincipal` and the `ClientId`s or the `Glob` of `kernel`, and says which value an entry above it already holds, with the path of its key. It holds the [principals](../domains/acls.md#the-principals-of-a-world) of the cluster, which it reads from the `principals` of a world definition and never changes, and says which principal they give a `client.id`. It decides nothing from the bindings: `sim_acl` does. | `incident`, `clock`, `kernel`, `virtual_log`, `schema`, `wire`, `resource`, `definition_api`, `definition_memory` |
| `world_conformance` | What a store of worlds does, as a check that the tests of any store of worlds run: the store contract with worlds, and the bytes of the files that a world names. This crate is [test support](#test-support-crates). | `world`, `definition_conformance`, `virtual_log`, `kernel` |
| `world_seed` | [Seeding](../domains/world.md#seeding) a world definition from a recording: the brokers, the topics, the partitions, the replication and the groups that its calls show. It takes what someone asks of a seed: the name and the title of the new world, and whether its topics take the records. Also the records of a recording as the source of a topic: it reads the frames of the Produce and Fetch calls, and gives the batches of a partition at their offsets, as the logs that the topics of a World start with, each batch as a copy of its own. It reads a recording through its [reader](#the-recording-seam), once and with its frames: the truth of every Metadata, Produce and Fetch, and no stretch whose summary holds none of them. The facets of the index of the recording tell it which topics and which groups the calls named. It awaits the reader that it is handed, in one module, and nothing else. | `world`, `index`, `recording`, `wire`, `kernel`, `field`, `virtual_log`, `incident` |
| `sim_acl` | The [authorizer](../domains/acls.md) of a simulated cluster, against the World. Who a client is: its principal, which the World gives the `client.id` of its connection and which is `User:ANONYMOUS` where the World gives none, and its host. [The decision](../domains/acls.md#the-decision) on one operation on one resource, as Kafka's standard authorizer takes it, with what decided it: a binding, the lack of a binding that covers the resource, or the lack of one that matches the client. Whether a client may do an operation on any resource of a kind. The [authorized operations](../domains/acls.md#authorized-operations) of a resource, as the field of bits that Kafka writes. Also `DescribeAcls`, `CreateAcls` and `DeleteAcls`, with the filters of Kafka, and their answer of a cluster without an authorizer. The two that change bindings change them through the World, and say whether anything changed, so the broker tells `WorldChanged` for a call as it does for an incident. A World without an authorizer allows everything. Every other part of the broker asks this crate, and it asks none of them. The decision cannot fail, so the crate has no error of its own: what a client did wrong is an error code in an answer. | `world`, `wire`, `field`, `kernel` |
| `sim_log` | The log of a simulated cluster, against the World: Produce, Fetch, `ListOffsets`, `OffsetForLeaderEpoch`, `DeleteRecords` and `InitProducerId`, with the sequence numbers of idempotent producers. A Fetch that has to wait says what it waits for and until when, and the broker asks again then. It holds the virtual topics of its World, and reads their records where the World places them. It also hands out the batch at an offset of a partition to whoever reads a log without being a client. Each call comes with who its client is, and the crate asks the authorizer [what the call needs](../domains/acls.md#the-log) before it looks at a topic. | `world`, `sim_acl`, `virtual_log`, `wire`, `clock`, `kernel` |
| `sim_group` | Group coordination against the World, for the classic and the consumer protocol: members, generations and epochs, assignments, the target assignments of the `uniform` and `range` assignors, the migration of a group between the protocols, committed offsets, the deletion of a group, and the timeouts of a session and of a rebalance. A call that has to wait says what it waits for and until when. Each call comes with who its client is, and the crate asks the authorizer [what the call needs](../domains/acls.md#groups) before it looks at a group: the group, the topics of a subscription and of an assignment, and the authorized operations of a group that it describes. | `world`, `sim_acl`, `wire`, `field`, `clock`, `kernel` |
| `overlay` | The Upstream [overlay](backends.md#overlay): address translation and sessionless Fetch. It rewrites requests and responses, and it opens no connection. | `backend`, `wire`, `wire_edit`, `incident`, `field`, `kernel` |
| `broker` | The broker as a [state machine](#the-broker-is-a-state-machine-too): it answers what a client asks about the cluster and its topics itself, routes every other request to a `sim_*` crate, keeps the calls that wait, applies incidents with their consequences to the World, tells the endpoints of its nodes, and owns the virtual clock. It reads its World for whoever shows it: the state at the instant of the clock, and the records of a partition from an offset on. It speaks the messages of the backend contract, so a proxy reaches it without a socket. It knows who the client of each connection is, from the host that it heard when the connection opened and from the `client.id` of the first request that it took of it, hands that over with every request that it routes, asks the authorizer of `sim_acl` for the calls that it answers itself, takes the authorized operations of a topic and of the cluster from it, and routes the ACL APIs to it. It reads whom the World takes a `client.id` for, and what the authorizer answers a principal on a host, for whoever shows the World. See [what the broker speaks](backends.md#what-the-broker-speaks). | `backend`, `world`, `sim_acl`, `sim_log`, `sim_group`, `virtual_log`, `incident`, `call`, `wire`, `field`, `kernel`, `clock` |
| `backend_upstream` | The Upstream backend: the discovery of the brokers, and one connection to the real cluster for each connection of a client, with the overlay around them. This crate does IO. | `backend`, `overlay`, `environment`, `wire`, `field`, `kernel`, `incident`, `clock` |

Transactions arrive later as `sim_txn`, next to `sim_log`, `sim_group` and `sim_acl`.
They ask the authorizer about transactional IDs, whose bindings the World keeps from the start.

### Workspace

| Crate | Holds | Depends on |
|---|---|---|
| `environment` | [Environments](storage.md#environments), each a proxy in front of a real cluster or in front of a broker, with where their [brokers](storage.md#brokers) listen: a range of ports, a free port for each broker, or pins. Also the name of the world that the broker of an environment answers from, when it names one, which is a name of its own here, and how much that broker stores. Also [secret references](storage.md#secrets), and the order in which flags, variables and files set a value. It never reads a secret. Also the settings of a workspace, as `gaslight.yaml` holds them, with a size in bytes and the codec of a recording. Also the [store trait](#the-store-seam) of the environments, with the store in memory behind a feature. | `kernel`, `clock`, `resource`, `definition_api`, `definition_memory` |
| `environment_conformance` | What a store of environments does, as a check that the tests of any store of environments run: the store contract with environments. This crate is [test support](#test-support-crates). | `environment`, `definition_conformance` |
| `workspace` | The whole set of definitions as one model, over a store for each kind: cross-reference validation, and the [revision](identity.md#revision) of every definition it holds. It keeps the revision in memory, beside the definition: no definition holds one, and no store does. It holds the counter of the process, which gives the revision of every change. It loads the definitions of its stores once, and takes in what changed there on a [reload](storage.md#reloading). It names the stores of every kind as one context, and it knows no files. It checks that the world of every broker is there, and reads a world with its files into the start of a World before it takes the world in. Behind a feature, it has the stores of a workspace in memory and the context over them. See [the store seam](#the-store-seam). | `definition_api`, `definition_memory`, `resource`, `selector`, `rule`, `scenario`, `surface`, `environment`, `world` |
| `workspace_fs` | The stores that keep definitions in the files of a [workspace](storage.md#workspace): the YAML layout, loading, reading again for a reload and [writing back](storage.md#writing-back). A [reading error](storage.md#reading) names the file and the path of the key that failed. A write changes the one definition that changed, in its one written form, and the store says which definitions hold a comment that a write would lose. Before a write, the store [checks](storage.md#the-check-before-a-write) that nobody changed the file since it read it, and it replaces the file in one step. A workspace that [writes on save](storage.md#saving) holds every edit in memory, and a save checks every file it would write before it writes one. A [read-only workspace](storage.md#read-only-workspaces) is read, read again, and never written. It keeps the selectors, the presets, the rules, the scenarios, the pad layouts, the environments and the worlds, and hands out the templates, the schemas and the data files that a world names, below the directory of the workspace, without writing one: a path or a symbolic link that leads out of the workspace names no file. A template that a world holds itself keeps the text of its numbers when it reads and when it writes. It reads `gaslight.yaml` into the settings of the workspace, with the path of the key that failed, and a workspace without the file has every default; no store holds the settings. It reads and writes the [scratch file](storage.md#scratch) of each environment, a list of rules in their one written form that no store reads, and it creates the [layout](storage.md#workspace) of a new workspace with its `.gitignore`. Reading the files that secret references name comes next. This crate does IO. | `definition_api`, `workspace`, `selector`, `rule`, `scenario`, `surface`, `environment`, `world`, `virtual_log`, `schema`, `definition_text` |

### Control

| Crate | Holds | Depends on |
|---|---|---|
| `surface` | [Pad layouts](../domains/control-surfaces.md#pad-layout), layers, pads as positions, the encoder mapping, and the intents a surface sends. Also the ID of a [presence](control-plane.md#presence), which a hold belongs to, and the state of one surface: the layer it shows, its mode of play, its focus and the pads that someone holds, and the [store trait](#the-store-seam) of the pad layouts, with the store in memory behind a feature. | `rule`, `selector`, `trigger`, `lie`, `field`, `kernel`, `resource`, `clock`, `definition_api`, `definition_memory` |
| `surface_conformance` | What a store of pad layouts does, as a check that the tests of any store of layouts run: the store contract with layouts, and which layouts have a row for a selector or a column for a preset. This crate is [test support](#test-support-crates). | `surface`, `definition_conformance`, `selector`, `rule` |
| `quick_inject` | The ⌘K sentence parser: text to a rule definition, with completions for the word that is being typed, and the words it could not read. Whoever reads a sentence hands over the names the system knows. The host runs it behind the [control plane](control-plane.md#drafts). | `selector`, `lie`, `rule`, `trigger`, `field`, `kernel`, `clock` |
| `control_api` | The [control plane](control-plane.md) as types: every operation with its answer and its error, [where a request comes from](control-plane.md#where-a-request-comes-from), with the [presence](control-plane.md#presence) of its sender, the run and the [revision](control-plane.md#revisions) that a change expects and the revision it leaves, and the messages of the live stream, the first of which names the presence of its client. It carries the entries of the [journal](control-plane.md#the-journal) as their crate has them, with the query that reads them, and its revision is the one that an entry holds. It carries the ID of a recording as `journal` has it, and its own view of what a recording is, how far it goes and how it ended, and of the [index](control-plane.md#querying-a-recording) of a recording, so `index` is no crate of the UI. A query of a recording names its selector as a rule does, with a draft beside it. A capture that stops answers with its steps and its live rules, as the definitions of `scenario` and `rule` write them. It re-exports the crates of the definition types its messages carry, one module per domain, so the UI names them through it. It holds its own view of the World's state, with whether its cluster has an authorizer and with its principals and its ACL bindings in their written form, and of [what the authorizer answers a client](control-plane.md#access), whom a request names by a `client.id` or by a principal. | `call`, `journal`, `rule`, `scenario`, `selector`, `surface`, `incident`, `environment`, `lie`, `trigger`, `field`, `kernel`, `clock`, `resource` |
| `tls` | The encryption of a connection of the control plane, on native targets: what a client encrypts with, from the authorities of the machine or from the certificate authorities it is handed, with the checks of a certificate that the client makes, and what was wrong with a certificate that it refused, as text. It is the one place that names a [crypto provider](#the-crypto-provider-of-a-build): it has one feature for each, a build has at least one of them, and no other crate names a provider. This crate is [internal](#internal-crates). This crate does IO. | — |
| `control_client` | A client for the control plane, for native targets and for WebAssembly. It sends an operation and returns what the control plane answered: the answer or the error of that operation, each typed by it. Every request says [where it comes from](control-plane.md#where-a-request-comes-from): the surface that the client is, which its configuration names, or the source that one request names itself. An operation without an answer of its own is a `SendError`, so a caller never takes it for a refusal of the operation. It opens and follows the live stream, which ends with a `StreamError`. A stream names the [presence](control-plane.md#presence) of its client. A stream does not reconnect: the caller opens a new one, as a new presence or as the one it was, and it starts with a fresh snapshot. A stream answers the pings of the control plane while its caller waits for its next message. A caller can close a stream with a word, and the call returns once the control plane let go of it. It also holds the words of [a test](#what-a-test-says), which the test libraries hand their tests: one environment that runs, with its rules, its scenario, its recordings, the calls it follows and its journal, and with the clock and the World of an environment with a broker, each call with an error of its own, the macros `rule!`, `scenario!`, `selector!`, `incident!` and `world!`, and what an instance starts with: what it does through the control plane once it runs, and the world of its broker, as its text or its name, which the client reads no more than it knows a World. The [address of a control plane](control-plane.md#the-address-of-a-control-plane) is an `http` or an `https` URL, and the stream of an `https` address is encrypted too. In the browser, the browser encrypts and decides whom it trusts. On a native target the client encrypts itself, with the [crypto provider](#the-crypto-provider-of-a-build) of its build: it trusts the authorities of its machine, or the certificate authorities that its configuration holds in their place, checks that the certificate names the host of the address, and ends a call with `NotTrusted` when it does not take the certificate. It carries no authorities, and it reads no file: whoever configures it hands over the text of the certificates. Over HTTP and a WebSocket, plain or encrypted: on Tokio, or through the browser's own fetch and WebSocket, one feature each. This crate does IO. | `control_api`, `definition_text`, `tls` |
| `control_server` | The HTTP and WebSocket server in front of the host: it answers every [operation](control-plane.md#operations) with the host, reads [where each request comes from](control-plane.md#where-a-request-comes-from), refuses one that does not say so, and hands the surface and the cause to the host with every change, hands the run and every [revision](control-plane.md#revisions) of the host out as the control plane writes them, starts an environment of the workspace by its name, and sends the live stream: every change of the host, every entry of a [journal](control-plane.md#the-journal), the calls that a client follows, and the statistics at an interval. It holds the [presences](control-plane.md#presence) of the clients of the live stream: it makes the ID of each from the randomness of the system, opens it in the host, keeps it for a grace period once its last stream ended, and ends it in the host when its client stayed away or the server stops. It pings every client of the stream at an interval, and ends the stream of one that went silent. What it decides about a presence is sans-IO code, and the grace period and the pings run on the clock that the server is handed: the wall clock, or one that a test steps. It serves [the World](control-plane.md#the-world) of an environment with a broker: it makes the control plane's view of the state of a World, of the brokers of its backend and of the records of a preview from what the host hands out, which is sans-IO code, hands a change of the clock and an incident by hand to the host, lists the worlds of the workspace by their names, and has the host save the World of an environment as a world, and seed one from a recording, each answered with the name, the title and the revision of the new world. It answers a probe of the [health](control-plane.md#health) of the process on `GET /health`. It serves the files of the UI on every other path, and a release build holds them. It answers [what the authorizer of a World lets a client do, and why](control-plane.md#access), from what the host hands out. See [over the network](control-plane.md#over-the-network). This crate does IO. | `host`, `control_api`, `engine`, `backend`, `world`, `sim_acl`, `world_seed`, `virtual_log`, `schema`, `session`, `recording`, `workspace`, `definition_api`, `quick_inject`, `clock_waitable` |

### Runtime and applications

| Crate | Holds | Depends on |
|---|---|---|
| `engine` | The runtime of one proxy: one task per session that owns the transport and drives the pipeline, a listener for every endpoint of the backend, the armed rules, the sessions that are open, the scenario runner, the event bus, the journal, the recorder and the indexer. It hands over that it let go of the context of a client with its events, so whoever keeps something of the client lets go of it too. It keeps the recent [journal](../domains/observation.md#the-journal-only-grows) of its environment: it numbers the entries that whoever changes the environment records, tells their time on its clock, and hands each one over with its events. It holds a [storage of recordings](#the-recording-seam) and names no layout, and its recorder writes the recording that runs on a thread of its own, behind a queue with bounds: the sessions hand it the calls with [their frames](recording-storage.md#handing-frames-to-the-recorder), the events of the sessions and the entries of the journal, and never wait for it. It lists and opens the recordings of its storage, and commits a recording that runs before someone reads it. It hands a recording out as a reader of the storage contract, whichever layout keeps it, to whoever reads it whole, as a seed of a world does. It [queries](control-plane.md#querying-a-recording) a recording with a selector: it streams the stretches whose summaries the check of `selector` leaves, reads no frame, decides every call with the selector, and copies out the calls of one page as their type. Its indexer builds the index of a recording when someone first asks for it, and reads on from there with every ask. It keeps the recordings that someone read last open, as many as `recordings.open_recordings` says, each with its reader and its index, so the description of a storage, such as the manifest of the segment layout, stays in memory while they are open. A reading that finds no room in the budget of the readers is refused, and waits for nothing. Its armed rules are the live set above the scenario that is active, and it drives the run of that scenario: a session hands every call that it records to the armed rules before it takes its next frame, so a step ends on the call that ends it, a step that ends after firings hands its rule a budget of them, and a step that ends after a time ends on the clock of the engine. A step that ends by itself waits in the armed rules until whoever counts the changes of the environment takes it. Its journal runs the [capture](../domains/scenarios.md#capture) of the environment under the lock of its entries, so every entry reaches the capture in the order of the IDs, whoever records it; whoever arms a live rule by hand records the arming with the definition it arms with. This crate does IO. | `pipeline`, `session`, `rule`, `scenario`, `trigger`, `lie_api`, `call`, `incident`, `field`, `wire`, `journal`, `recording`, `index`, `selector`, `backend`, `listener`, `environment`, `kernel`, `clock`, `clock_waitable` |
| `ui` | The web UI, a Dioxus application compiled to WebAssembly. It reaches the engine only through the control plane: it applies every message of the live stream to the snapshot, follows the calls of the environment it shows with its filter as the selector, and sends operations and the intents of pads, each as a request of the surface that sends it: a view, the pads or ⌘K. It is one [presence](control-plane.md#presence) of the control plane: every request names it, a stream that opens again comes back as it, and a release that did not arrive goes out again until it does. It keeps the [undo history](../domains/control-surfaces.md#undo-and-redo) of its tab, and reads the inverse of every change from what the control plane answered. It shows the [World](../domains/control-surfaces.md#world) of an environment with a broker, and its clock in every view: it reads the World again when the stream says that it changed, and with every statistics while a view shows its offsets, sets and steps its clock, previews the records of a partition a page at a time, and applies an incident by hand where the backend of the environment applies it. It shows the [brokers](../domains/control-surfaces.md#brokers) of the environment on the Clients board and in the World view, with the rules that fire an incident: it asks for the backend again when the stream says that the World changed, and in front of a broker a switch of the state of a broker is an incident by hand. None of these is a change that the tab takes back, so none leaves a step in the history. What it knows and decides is sans-IO code that the tests drive without a browser, and the components and the connection around it run in the browser. The control server serves its files, and the UI takes the control plane from the origin of its page, `http` or `https`, so it works [behind a reverse proxy](control-plane.md#behind-a-reverse-proxy) that encrypts. It shows the [ACL bindings](../domains/control-surfaces.md#acls) of a World with an authorizer in the World view, adds, removes and replaces a set of them as one incident by hand, shows whom the World takes each client for, and shows on the Clients board what the cluster denies each client. It styles with Tailwind and the tokens of its theme, each named by its role, in OKLCH, with a dark and a light value. Its build for the browser has no crypto provider, and its tests on a native target build the client with the default one. This crate does IO. | `control_api`, `control_client`, `surface` |
| `listener` | Kafka on a socket: accept connections, frame bytes, and run whatever [handles a connection](#the-connection-handler). The session of a proxy sits behind it, whatever the proxy stands in front of. A listener on `0.0.0.0` accepts over IPv4 and over IPv6, as the listener of a Kafka broker that names no host does. This crate does IO. | `wire`, `field`, `clock` |
| `host` | One process with several [environments](storage.md#several-environments-in-one-process): it starts and stops the proxy of each, and the broker behind it when the environment has one, runs the task that drives each broker and moves its clock, and shares the workspace and the control plane between them. It holds the workspace over the context it is handed, whichever stores that names, resolves the rules it arms against that workspace, and reads ⌘K sentences with its names. It holds the live rules of every environment and keeps every rule name unique, among the rules of the workspace, the live rules and the rules that scenarios own, acts on what someone does at a pad, counts the traffic of every environment and hands its calls to whoever follows them, lists the [clients](control-plane.md#clients) of an environment with their connections, what their sessions learned and what they called, and has the traffic forget a client when the engine lets go of its context, holds the [ID of its run](identity.md#run), keeps the environments that the process started with, for its [health](control-plane.md#health), activates, deactivates and steps the scenario of an environment, after its backend said that it supports the incidents of the scenario, gives every rule of an environment and the scenario of every environment its [revision](identity.md#revision), refuses a change that expects another revision or another run, counts the holds of a rule, ends the holds of a [presence](control-plane.md#presence) that whoever lets clients connect ended, takes [where every change comes from](control-plane.md#where-a-request-comes-from) and records the change in the [journal](../domains/observation.md#journal) of its environment, a change of a definition in the journal of every environment that runs, and tells every change of the process to whoever follows it. It starts and stops the recording of an environment, names it by the instant of the clock in UTC that it is handed, the wall clock unless a test hands another, keeps every recording of the process in the one storage that it is handed, and the segment layout in memory when it is handed none. It queries a recording with a selector of the workspace, inline conditions or a draft that stands in for the selector of its name, and gives its index under a filter, each resolved against the selectors of the workspace. It starts and stops the [capture](../domains/scenarios.md#capture) of an environment with the live set as it stands, keeps what the last capture captured, and saves it as a scenario with the seed of the proxy, keeping the live rules that the scenario uses under one hold of the workspace. It hands the live rules of an environment to the [scratch](storage.md#scratch) that it is handed whenever one changes, on a task of its own so that no change waits for it, makes those of the scratch live rules again, disarmed, when the environment starts, and keeps them in memory alone when it is handed none. See [the host](#the-host). It runs the [Simulated backend](#the-backend-seam): the task that drives the broker of an environment, which starts from the world that the workspace hands out with its files, or from the empty World, and the clock of that environment, which runs against real time, and which the task sets and steps. It serves the clock and an incident by hand of an environment with a broker, records each in its journal, applies an incident that a rule of the proxy fires on a call and records it with the surface `step`, tells whoever follows the host when a World changed, and starts the built-in schema registry of an environment with the subjects of its World. It hands out the state of a World with the definition that it started from, and the records of a partition as a consumer reads them, each with its value decoded where its topic has a format, as many as its configuration says at most. It arms a rule that fires an incident only where the backend of the environment applies that incident, and refuses an update and a reload that would turn a rule that is armed elsewhere into one. It [saves the World](control-plane.md#saving-and-seeding-a-world) of an environment as a world of the workspace: the definition that the World is a starting state of, made from its state and the definition that it started from. It seeds a world from a recording of its storage, with the reader that the engine hands out and the facets of the index of that recording, and creates either as it creates every definition, unless the workspace is read-only. A broker whose world names a recording as the source of a topic starts with the logs that the recording holds, and an environment whose recording is not there, or holds no records, does not start. One feature per backend, `upstream` and `simulated`. It hands out what the authorizer of the broker of an environment answers a client, whom the request names by a `client.id` or by a principal, with its host: the principal that it answered for, the authorized operations of its resources, and the decision on one question. This crate does IO. | `engine`, `backend`, `backend_upstream`, `broker`, `world`, `sim_acl`, `world_seed`, `virtual_log`, `schema`, `schema_registry`, `wire`, `call`, `journal`, `recording`, `recording_segments`, `workspace`, `scenario`, `environment`, `quick_inject`, `surface`, `traffic`, `session`, `clock`, `clock_waitable`, `lie`, `lie_api`, `rule`, `trigger`, `selector`, `field`, `kernel`, `incident`, `definition_api`, `resource` |
| `test` | The test library: it starts a proxy in front of a real cluster, or a proxy in front of a broker, inside the test's own process, on free ports, with a control plane on a free port of its own, and hands the test the addresses its clients connect to. A proxy gives a free port to each broker that it finds in the cluster, so a test names no broker. It holds the workspace over the context it is handed, as the host does, and over stores in memory when the test hands none. A test that names the files of a workspace gets their definitions in that workspace, its worlds among them, and the store of its worlds hands out the files that those worlds name: the crate reads the files once, and never writes them. A broker starts from the empty World, or from the world that the test declares before the start: a world that the test wrote, which the crate reads as the file of a world is read and creates in its workspace, under the name `world` when it has none, or a world of the workspace by its name. The proxy tells every lie that GaslightMQ has: the lies of every build, and the refusal, so a test arms whatever lie it needs without naming the lies of its build. The test reaches the instance through the control plane, and speaks its words, so the crate takes the vocabulary it names, such as an environment and a broker ID, through the re-exports of `control_api` and depends on no crate of it alone. The test arms rules there, creates and activates scenarios, and starts, stops, opens and queries recordings, which its host keeps in the segment layout in memory, and asserts on the verdicts and the explanations of the calls that a query answers with. In front of a broker, the test pauses and steps the clock, applies an incident by hand and reads the World, with the words of `control_client`. It has the two features of the [crypto provider](#the-crypto-provider-of-a-build), and passes them on. This crate does IO. See [instances in a test](#instances-in-a-test). | `control_api`, `control_client`, `control_server`, `host`, `lie_api`, `lie_refusal`, `workspace`, `workspace_fs`, `definition_api`, `world`, `virtual_log` |
| `testcontainers` | A container module: it starts the GaslightMQ image next to a test, as a proxy in front of a real cluster or as a proxy in front of a broker, with the workspace the test hands over, waits until the instance is ready, and hands the test the addresses its clients connect to. The container joins the network of containers that the test names, and publishes every listener on a free port; the proxy advertises its brokers under the published ports, which the crate hands it once the container runs. A broker starts from the empty World, or from the world that the test declares before the start: a world of the handed-over workspace by its name, or a world that the test wrote, which the crate writes into the copy of the workspace as the file of its name, `world` when it has none, so the process reads it as it reads every file of its workspace. The crate reads the name of that world and nothing else of it, and refuses a workspace that holds the file already. A broker has the built-in schema registry when the test asks for one, published as every listener is, and the crate hands the test its address. The instance is ready once it printed `ready`, and its control plane says that its environment runs. The test reaches the instance through the control plane, and speaks its words, so the crate takes the vocabulary it names, such as an environment and a server address, through the re-exports of `control_api`. In front of a broker, the test pauses and steps the clock, applies an incident by hand and reads the World, with the words of `control_client`. It has the two features of the [crypto provider](#the-crypto-provider-of-a-build), and passes them on. This crate does IO. See [instances in a test](#instances-in-a-test). | `control_client`, `control_api` |
| `kafka_client_api` | What a Kafka client offers to a test, whichever client it is: the producer, consumer and admin traits, one trait per protocol API, and a raw client that sends one request at a fixed version. Every call of a client returns one error, `ClientError`. A broker that refuses a call is the variant that holds the broker's error code, and a failure of the client holds no error code, so a test never takes one for the other. This crate does IO. | `wire`, `kernel` |
| `kafka_client_native` | Our own Kafka client behind those traits, as three types: a producer, a consumer and an admin. Every instance has its own connections, its own view of the cluster, its own configuration and its own `client.id`, so a fault or a lie reaches one role alone. The consumer is one member of each group it joins, and everything it says about a group travels on connections of its own, so a Fetch that waits never delays a Heartbeat. Each role follows partition leaders, negotiates API versions on every connection, and reports every failure as the `ClientError` of `kafka_client_api`. What a role decides is sans-IO code inside the crate, and the async part only owns sockets and timers. This crate does IO. | `kafka_client_api`, `wire`, `kernel`, `clock` |
| `test_kafka` | A real Kafka cluster for the tests of this workspace: brokers of the version the workspace tests against, each with an address for the clients of a test, and with a listener of its own for the containers of a network that the test names. Its own handles create topics, write records, read them back, open transactions, and create, list and delete ACL bindings, with one request at a fixed version each. A test that holds a broker against the cluster sends both the same request at the version that it names, to one broker each, and learns whether that broker answered or closed the connection. A cluster has an authorizer when its configuration asks for one. They share the codec with the client a test is about, and no decision of a client. It starts no GaslightMQ. This crate is [test support](#test-support-crates). This crate does IO. See [a real cluster in a test](#a-real-cluster-in-a-test). | `wire`, `kernel`, `clock` |
| `test_clients` | Real third-party clients for the tests of this workspace, each in a container: kcat, which is librdkafka, and Kafka's verifiable consumer and producer, which are the Java clients of the version that the workspace tests against. A tool prints what it did as events, and the crate reads them: an assignment, the records that were read, the commits, the acknowledged records. It also runs an example of the repository as its reader does: the lines of its README as they are written, `gmq` from the image of GaslightMQ and its clients next to it, on a machine of the reader's own. A line that the README does not hold is an error, and so is a line of the README that the test did not run. It runs a step of the CI file of an example as the file writes it, and removes the container that the step started. The image of every program is pinned to its content. It starts its containers with the library that `testcontainers` starts the image with, and nothing of that library is in its API. It shares no code with what it tests: neither the codec nor the control plane. This crate is [test support](#test-support-crates). This crate does IO. See [third-party clients in a test](#third-party-clients-in-a-test). | `clock` |
| `gaslightmq` | The facade crate, for a program that runs GaslightMQ as a part of itself: `Proxy`, a proxy in front of a real cluster, `Broker`, a proxy in front of a broker that starts from a world or empty, the world being a name of the workspace, the text of `world!` or a definition, and `Host`, which starts and stops the environments that its workspace names. Each is a start with named properties and their defaults, those of the flags of `gmq`, and each hands out the host of `host`, through which it does everything. It puts the process together as `gmq` does: it writes the one context of the workspace, files or memory behind the store contract, so the host is one type whichever the program picked, reads `gaslight.yaml` of a workspace once, when the program names the workspace, so what the program sets afterwards wins, picks the storage of the recordings and the scratch of the live rules, makes the [ID of the run](identity.md#run), names the lies of its build, and starts the control server in front of the host when the program asks for one, with a client of it. Each start has its error. It re-exports every crate that its user names, as a module, so a user depends on no other crate of the workspace. One feature per backend, `upstream` and `simulated`, each of which turns the feature of that name of `host` on, and one per crate of a lie kind, `refusal`, and the two of the [crypto provider](#the-crypto-provider-of-a-build), `rustls-aws-lc-rs`, on by default, and `ring`, which it passes on. This crate does IO. See [the facade](#the-facade). | `host`, `engine`, `backend`, `backend_upstream`, `broker`, `world`, `virtual_log`, `schema`, `schema_registry`, `wire`, `control_api`, `control_client`, `control_server`, `workspace`, `workspace_fs`, `definition_api`, `recording`, `recording_compression`, `recording_segments`, `recording_segments_fs`, `session`, `traffic`, `quick_inject`, `lie_api`, `lie_refusal` |
| `gmq` | The binary: `gmq start`, `gmq run`, `gmq init`, `gmq health` and `gmq reload`. It reads the flags, the variables and the files once, `gaslight.yaml` among them, in the [order](storage.md#process-configuration) in which they set a value, and hands the host and the control server their configuration. It writes the context of the workspace, and picks its stores there: files, or memory when there are none. It picks the storage of the recordings the same way: the segment layout on files under `recordings.directory` of the workspace, or the host's in memory without one. It makes the [ID of the run](identity.md#run) from the randomness of the system, and hands it to the host. It names the lies of its build, one feature for each crate of a lie kind. It starts the environments of its start with the host, which keeps them for the [health](control-plane.md#health) of the process. It hands the host the scratch files of a workspace that it may write, and none without a workspace or with a read-only one. It describes the environment of a start that names none from its flags: a proxy in front of a real cluster with `--upstream`, or in front of a broker with `--simulated`, which starts from the world of `--world` or from the empty World, with the built-in schema registry where `--schema-registry-listen` says, and it sets the speed of the clock of a broker from `--clock`. `gmq health` and `gmq reload` take the address of a control plane, `http` or `https`, and read the file of certificate authorities that `--control-ca` names for their client. It has the two features of the [crypto provider](#the-crypto-provider-of-a-build), and passes them on. `gmq start` of saved environments, of `--upstream` and of `--simulated`, `gmq run`, `gmq init`, `gmq reload` and `gmq health` are there, with the [flags](storage.md#the-flags-of-gmq) that they take, and so is reading `gaslight.yaml`; `--storage` comes with the storage of a broker. This crate does IO. | `host`, `engine`, `control_server`, `control_client`, `control_api`, `workspace_fs`, `workspace`, `definition_api`, `environment`, `rule`, `recording_compression`, `recording_segments`, `recording_segments_fs`, `lie_api`, `lie_refusal` |

## The pipeline is sans-IO

`pipeline` is a state machine for one connection.
The engine feeds it what happened and performs what it returns.
The pipeline never reads a socket, never sleeps and never looks at a clock.

```rust
/// What happened. The engine reports it.
pub enum Input<'a> {
    ClientBytes(&'a [u8]),
    BackendAnswered { call: CallId, response: Response },
    BackendAnswerUnreadable { call: CallId, error: String },
    BackendFailed { call: CallId, failure: String },
    BackendClosed { reason: String },
    TimerFired(TimerId),
    SnapshotPublished(Arc<Snapshot>),
    ClientClosed,
}

/// What should happen. The engine performs it.
pub enum Output {
    Forward { call: CallId, request: Request },
    Send(Bytes),
    SetTimer { id: TimerId, at: Instant },
    Close,
    Emit(Box<Call>),
    Fire(Incident),
}

impl Pipeline {
    pub fn open(connection: Connection, ordinal: ConnectionOrdinal, shared: SharedBySessions, snapshot: Arc<Snapshot>, now: Instant) -> Pipeline;
    pub fn handle(&mut self, input: Input<'_>, now: Instant) -> Outputs;
}
```

- A delay is a `SetTimer`, and the delayed request or response leaves on `TimerFired`.
  A `TimerId` names the call that waits and the stage it waits at.
- A silence returns no `Send` and marks the session stalled.
- A hang-up returns a `Close`, and the record of every call that was in flight.
- `BackendFailed` and `BackendClosed` return the same, and every record says why the backend ended the session.
  The reason is text, because the pipeline knows no backend.
- `BackendAnswerUnreadable` leaves its call without an answer, and returns a `Close` once that answer would be the next to leave.
- A partial refusal returns a `Forward` with fewer partitions,
  and merges the refusals when `BackendAnswered` arrives.
- A [call ID](identity.md#call-id) is one number, and it names one call of the environment.
  The sessions of an engine count their calls together, so a higher ID is a later call, on whichever connection it came.
  The ID does not say the connection: the call record keeps the connection number next to it.
- An input that names a call or a timer the pipeline does not wait for changes nothing.
  The engine cannot avoid every race, such as an answer for a call whose session just closed.
  Only `BackendFailed` ends the session whichever call it names.
  The engine reports what a backend says about a call to the pipeline that forwarded the request, and to no other.
- Shared counters and budgets are handles to atomics.
  They travel inside the armed rules of the snapshot.
  The pipeline increments them, and it still does no IO.
- The engine passes in the other handles that the sessions of a proxy share, as `SharedBySessions`:
  - The [client contexts](../domains/session.md#client-context).
    At the Identify stage, the pipeline takes the context of its `client.id` and `host` from that handle.
    It reads learned fields from the context, and writes what it learns.
    The engine expires the contexts that no session has shared for a while.
  - The call IDs of the environment: one count of its calls, behind a handle to an atomic.
    Every request that arrives takes the next ID from it, so the pipeline keeps no count of its own.
  - The topics that the cluster named with their ID.
    A topic ID is a fact of the cluster, so the names belong to the proxy, and not to one client.
    Every pipeline learns them from the truth of Metadata, `CreateTopics` and `DescribeTopicPartitions` calls,
    and decodes its requests with what all of them learned.
  - The lies of the build, one behaviour per kind.

The same interface serves three drivers:

| Driver | Feeds the pipeline from |
|---|---|
| `engine` | Real sockets, real backends and the engine's clock. |
| Unit and property tests | Hand-written inputs and a virtual clock. |
| Replay | A recording: the recorded requests and truths go in, and the verdicts that come out are compared with the recorded ones. |

Replay makes every recording a regression test for the pipeline.

The other sans-IO crates follow the same pattern.
`scenario` consumes call records and time, and returns arm and disarm commands.
`overlay` and the `sim_*` crates consume a request and return a response.
`session` consumes headers and returns identity changes.

## A session is a transport and a pipeline

The engine runs every [session](../domains/session.md) as one task.
The task owns the session's two parts.

| Part | Comes from | Does |
|---|---|---|
| **Transport** | `listener`, part of the IO edge | Reads the client's bytes, and writes the bytes the client receives. |
| **Pipeline** | `pipeline`, sans-IO | Holds the session's state from the `session` crate, and decides what happens to each call. |

The task waits for the next thing to happen,
reports it to the pipeline as an `Input`,
and performs every `Output` the pipeline returns.

| What happens | Input | Comes from |
|---|---|---|
| The client sends bytes. | `ClientBytes` | The transport |
| The backend answers a call. | `BackendAnswered` | The [backend](#the-backend-seam) |
| The backend answers a call with something that is no response. | `BackendAnswerUnreadable` | The backend |
| The backend has no answer for a call. | `BackendFailed` | The backend |
| The endpoint of the session closes. | `BackendClosed` | The backend |
| A timer runs out. | `TimerFired` | The engine's clock |
| A rule changes. | `SnapshotPublished` | The armed rules |
| The client closes the connection. | `ClientClosed` | The transport |

The pipeline keeps the snapshot it received last.
A call that is in flight finishes on the snapshot it started with,
and the next call uses the new one.

The session ends when its transport closes, whoever closed it.
The task ends, and the pipeline and its state go with it.
A client that reconnects gets a new task, a new transport and a new pipeline.
See [disconnects](../domains/session.md#disconnects).

## The broker is a state machine too

`broker` is a state machine for one simulated cluster.
It has the shape of the pipeline: what happened goes in, and what should happen comes out.
The [task that drives it](#the-backend-seam) reports the one and performs the other.

```rust
/// What happened. The task that drives the broker reports it.
pub enum Input {
    ConnectionOpened { connection: ConnectionNumber, host: ClientHost },
    Request(BackendRequest),
    CallDropped { call: CallId },
    ConnectionClosed { connection: ConnectionNumber },
}

/// What should happen. The task performs it.
pub enum Output {
    Answer { call: CallId, answer: BackendAnswer },
    EndpointsChanged(Endpoints),
    WorldChanged,
}

impl Broker {
    pub fn start(world: World, configuration: BrokerConfiguration) -> Broker;
    pub fn handle(&mut self, input: Input) -> Outputs;
    pub fn listens(&mut self, endpoint: Endpoint, address: BrokerAddress) -> Result<(), ListenerRejection>;
    pub fn apply(&mut self, incident: Incident) -> Result<(ExpandedIncident, Outputs), IncidentRejection>;
    pub fn advance_to(&mut self, at: Instant) -> Outputs;
    pub fn waits_until(&self) -> Option<Instant>;
    pub fn clock(&self) -> &VirtualClock;
    pub fn set_speed(&mut self, speed: Speed);
    pub fn world(&self) -> &World;
    pub fn world_now(&mut self) -> &World;
    pub fn records(&mut self, partition: &TopicPartition, offset: Offset, count: usize) -> Option<Vec<LogRecord>>;
    pub fn principal(&self, client_id: Option<&ClientId>) -> UserPrincipal;
    pub fn access(&self, principal: &Principal, host: Option<ClientHost>) -> Access;
    pub fn decision(&self, principal: &Principal, host: Option<ClientHost>, operation: AclOperation, resource: &AclResource) -> Decision;
}
```

- **A broker cannot always answer at once.**
  A Fetch waits for records until its maximum wait ends,
  and a `JoinGroup` waits for the other members of the group.
  The broker therefore answers each request under its call ID,
  in the same step or in a later one.
  A request to a node that is unresponsive gets no `Answer` at all.
- **Time passes when the broker is told.**
  The broker owns the virtual clock, so no call takes an instant: it reads its clock.
  `advance_to` is the only way that time passes.
  It ends every wait that is over by then, in the order of their instants, and returns the answers.
  `waits_until` says the next instant at which a wait ends, so whoever drives the broker knows how long to sleep.
- **An incident happens as a whole.**
  `apply` expands the incident with the topology of the World, and applies it and its consequences in one step.
  An ["ACLs replaced"](../domains/acls.md#the-scope-of-a-replacement) expands there too, with the bindings that the World holds at that instant, so no request of a client comes between what it read and what it changed.
  It returns the incident with its consequences, and what follows from it:
  the endpoint of a node that went down closes, and a call that waited on what changed gets its answer.
  A rejected incident changed nothing.
- **A dropped call owes no answer.**
  `CallDropped` says that the engine [no longer waits](backends.md#answers) for a call, and the broker forgets what that call waited for.
  `ConnectionClosed` ends the calls of a connection the same way.
  It ends no membership of a group: a member leaves when it says so or when its session times out, as in Kafka.
- **A connection says where its client is.**
  `ConnectionOpened` gives the host of the client of a connection, which a group tells of each of its members,
  and which the [authorizer](../domains/acls.md#who-a-client-is) holds against the host of a binding.
  A request of a connection that the broker did not hear open names no host, and only a binding for every host matches it.
- **The first request of a connection says who its client is.**
  The broker reads the `client.id` in the header of the first request that it takes of a connection, asks its World [which principal that is](../domains/acls.md#the-principals-of-a-world), and keeps the answer for as long as the connection is open.
  No input says it: every request carries its `client.id`, and a client sends the same one on every request of a connection.
  A later request with another `client.id` changes nothing, as it changes nothing for the [session](../domains/session.md#lifecycle).
  A connection whose first request carries none is `User:ANONYMOUS` for as long as it is open.
- **A node is named at the listener of its endpoint.**
  `listens` takes the address under which clients reach an endpoint, and the answers of the broker name the node there from then on.
  The task hands over the address as clients see it: the host of the environment, or the advertised listener of the port.
  That address is a host and a port, and a type of `broker`: the crate knows no environment.
- **The outputs say what others must hear.**
  `EndpointsChanged` holds the endpoints after a node went down or came back.
  `WorldChanged` says that something changed that a client did not merely read or append:
  a topic, the partitions of a topic, a leader, the state of a node, the members of a group, or an ACL binding.
  Offsets move with every Produce, and no output says so.
- **Whoever shows the World reads it between the calls.**
  `world` is the World as the last call left it, and `world_now` brings the virtual records that arrived by the instant of the clock into its logs first, as the next call would.
  `records` reads the records of a partition from an offset on, as a consumer would, and says of each whether the broker made it up.
  Neither is a call: no node is asked, so a partition without a leader reads too, nothing waits, and no output follows.
- **Whoever shows the World asks what a client may do, and is no client.**
  `principal` is whom the World takes a client with a `client.id` for, and `User:ANONYMOUS` for a client that sends none.
  `access` is what the authorizer lets a principal on a host do: the authorized operations of every topic, of every group and of the cluster, as an answer to that client would name them.
  `decision` is the answer to one question, with what decided it.
  A reader may name any principal, also one that the World gives to no client.
  A host that nobody names is a client whose host the broker never heard.
  `Access` and `Decision` are types of `sim_acl`, and a `UserPrincipal`, a `Principal` and an `AclResource` are those of `kernel`.
  None of them is a call. The authorizer answers for the client that the reader names, and the reader itself is not checked.
- **The same inputs at the same instants give the same outputs**, byte for byte.
  The broker reads no randomness of the system: whatever a broker of Kafka would make up,
  such as the ID of a member or of a producer, follows from the seed of the World and from what came before.
  Tests drive it with plain function calls, as they drive the pipeline.

A proxy in front of a broker needs no socket between the two.
The engine takes the pipeline's `Forward` and hands the request to the broker in memory.
The broker's answer returns to the pipeline as `BackendAnswered`.
Both state machines run on one virtual clock, so the same calls at the same instants give the same run.

## The IO edge is async

The crates that do IO are async.
On a native target they run on Tokio.

| Crate | The IO it does |
|---|---|
| `clock_waitable` | The time of the system, and timers. |
| `listener` | Client sockets. |
| `backend_upstream` | Sockets to the real cluster. |
| `schema_registry` | The HTTP interface of the built-in registry, and requests to a real one. |
| `workspace_fs` | Files. It keeps the [store contract](#the-store-seam). |
| `recording_segments_fs` | Files. It keeps the [backing contract](#the-recording-seam) of the segment layout. |
| `control_server` | HTTP and WebSocket. |
| `control_client` | HTTP and WebSocket, plain or encrypted, from a native target or from the browser. |
| `tls` | The authorities that the machine trusts, read when a native client of an `https` address is made that names no authorities of its own. |
| `engine` | Tasks, timers and channels, and the thread of its recorder. It opens no socket and no file itself. |
| `host` | One task per instance, and one that watches each environment. |

- **The edge waits, and a sans-IO crate decides.**
  A task in the edge waits for a socket, a timer or a channel.
  Then it calls a state machine with what happened.
  That call never waits, so it runs inside the task.
- **Time comes from the clock.**
  The engine turns a `SetTimer` into a wait on its [clock](README.md#clock).
  With a virtual clock, the wait ends when the clock reaches the instant,
  however fast the clock runs.
- **The edge exists once.**
  A sans-IO crate has no blocking or async side, so it needs no second variant.
  The edge has no blocking variant either.
  A caller that is not async, such as a blocking test, runs the edge on a runtime of its own.

### The connection handler

The listener hands every connection it accepts to a connection handler, as a transport.
The handler runs in a task of that connection alone, and the connection lives as long as the handler runs.
The listener knows nothing about what a handler does with the client's bytes.

Every listener of GaslightMQ stands in front of an `engine`:
the handler is the task of a session, which owns the transport and drives the pipeline.
A broker has no listener and no handler.
Its requests come from the engine of its proxy, [in memory](#the-backend-seam).

- **A transport carries what a session opens with.**
  It knows the connection number, the address of the client and the endpoint.
  The listeners of one proxy number their connections together,
  so a number names one connection of the proxy, whichever endpoint the client connected to.
- **Frames come in, and bytes go out.**
  The transport hands out whole frames, however the bytes of the client arrive.
  A client that announces a frame over the listener's limit sends no frame, and the handler closes the connection.
  The transport writes bytes as they are, so whoever builds a response puts its length in front.
- **Every side can end a connection.**
  The transport tells the handler when the client closed the connection, and whether it did so inside a frame.
  A handler that closes its transport lets the client read everything that was sent:
  the transport waits until the client has closed its side, for a time that the listener's configuration limits.
  A handler that only lets go of its transport ends the connection at once,
  and the client may lose bytes that were on their way.
- **Closing a listener ends its endpoint.**
  The address refuses new connections, and every open transport tells its handler that the listener closed.
  A handler that waits for a frame hears it at once, and so does a handler that waits for a client to take bytes.
  The handler ends its session and closes the connection.
  Whoever closes the listener can wait until every handler has done so.
  A client that stopped reading cannot hold that wait up, and a handler that never returns can.
  A new listener then opens on the same address, as when a [broker is back](backends.md#endpoints).
- **A handler that panics ends its own connection.**
  The listener and the other connections go on, in every build.
- **A failed accept does not stop a listener.**
  A connection that failed on its way in costs nothing, and the listener accepts the next one at once.
  A process that has run out of sockets or of memory waits for a time that the configuration sets, and accepts again.
- **A listener takes any free port.**
  It says which address it got, so several instances run side by side in one process and in one test.

### The backend seam

The engine reaches its backend through one async trait in the `backend` crate.
The engine hands over a request under a call ID, with the number of the connection it arrived on,
and the answer arrives later under the same ID.
The backend names the [endpoints](backends.md#endpoints), and the engine opens a listener for each.
A listener says which address it got, and the engine passes that address on to the backend,
so the backend knows where to send clients.

The trait is a signature without logic.
`backend` needs no runtime, so it stays outside the IO edge.
Outside the IO edge, only a contract has an async signature: this one, the traits of [the store seam](#the-store-seam), and the two of [the recording seam](#the-recording-seam).

| Backend | Behind the trait |
|---|---|
| Upstream | `backend_upstream`: connections to the real cluster, with the sans-IO `overlay` around them. |
| Simulated | A task in `host` that owns the `broker` state machine. The task feeds the broker the requests of every session, moves its clock, and hands each answer to the call that waits for it. |

The Simulated backend is a handle to that task, and it keeps the contract as every backend does.

- **A call is a message to the task.**
  `call` hands its request over when the engine polls it for the first time, and ends when the broker answers under its call ID.
  A call that the engine drops tells the task, so the broker forgets what that call waited for.
  `endpoints`, `listens` and `apply` ask the task the same way, and `incident_support` never changes.
- **One task owns the broker.**
  Every request, every incident and every move of the clock reaches the broker one after the other, in the order in which the task takes them.
  No lock guards the World, and no session waits for another one's Fetch.
- **The task moves the clock of the environment.**
  The clock runs at its speed against real time, and the task is its owner: it sets the speed and steps the clock.
  The engine reads that clock and waits on it, so a call is timed as it happens and a delay of a lie ends when the clock reaches it, without the task.
  The broker reads no clock: before the task hands it anything, it moves the broker to where the clock stands,
  and between two messages it sleeps until the next instant that the broker waits for, for as long in real time as the speed of the clock says.
  A step moves the clock and the broker through every instant up to its end that the broker waits for, in order, and every wait of the proxy ends as the clock passes it:
  see [the clock of a broker](backends.md#the-clock-of-a-broker).
- **A connection says where its client is.**
  The task follows the events of the engine, and tells the broker of every session that opens, with the host of its client, before the first request of that session.
- **A failure of the task is a failure of the backend.**
  A broker that panics ends its task.
  Every call then ends as one that the backend has [no answer](backends.md#answers) for, and the sessions close.

### The store seam

The workspace is not tied to files.
Each kind of definition has a store, and every store keeps one contract.
Every crate of the seam knows only what it needs.

| Crate | Holds | Knows |
|---|---|---|
| `definition_api` | The contract of every store, as one async trait, and its errors. | No kind of definition. A definition is whatever has a name. |
| `definition_memory` | The store in memory, which keeps the contract for any kind. | No kind of definition. |
| `definition_conformance` | The check of the contract, for any kind. Whoever runs it hands in the definitions that it stores. | No kind of definition. |
| `selector`, `rule`, `scenario`, `surface`, `environment`, `world` | The store of each kind they define: selectors, rules, presets, scenarios, pad layouts, environments and worlds. The store trait is the contract for that kind, with what only a store of that kind is asked. Behind a feature, the store in memory is a store of that kind. | Their own kinds. |
| `selector_conformance`, `rule_conformance`, `scenario_conformance`, `surface_conformance`, `environment_conformance`, `world_conformance` | The check of the store trait of each kind, with the definitions that the check stores. The check of the worlds hands its store the files that its worlds name. | The kinds of the crate they check. |
| `workspace` | The stores of every kind as one trait, and the context of a workspace: its stores. The revision of every definition, in memory. Behind a feature, the stores and the context of a workspace in memory. | Every kind. |

The crate of a definition depends on the contract and on the store in memory, and never the other way round.
Its conformance crate sits in its directory, and depends on it and on the check of the contract.

| A store | Keeps to |
|---|---|
| Lists and gets | Every name is there once within its kind. A list comes in the order of the names. |
| Creates | It refuses a name that is taken. |
| Updates and deletes | They need a name that exists. An update never creates a definition. |
| Fails | A change that fails changed nothing. What the store, a file or the system said is text in the error. |
| Writes | It takes a definition as its type holds it. A definition holds [what a person writes](identity.md#what-a-definition-holds) and no revision, so no store keeps one. |
| Says what a write loses | Whether the text it holds for a definition has a comment that a write would lose. A store in memory holds no text, and loses nothing. |
| Refuses a write over a change it has not read | A store whose definitions someone else can change, as a file that someone edits, changes nothing when they changed since it read them, and says so. A store in memory never does. |
| Reads again | A store whose definitions someone else can change reads them again when the workspace asks, and holds what it read only once the workspace takes it. It tells nobody of a change on its own. A store in memory has nothing to read again. |

Nothing overwrites another definition.
An error of a store names no definition and no kind, because whoever asked knows both.

The store trait of a kind also asks what only a store of that kind is asked.

| The store of the | Also says |
|---|---|
| Selectors | Which selectors include a selector. |
| Rules | Which rules use a selector, and which rules use a preset. |
| Pad layouts | Which layouts have a row for a selector, and which have a column for a preset. |
| Scenarios | Which scenarios name a rule, a selector or a preset. |
| Worlds | The bytes of a file that a world names: a template, a schema or a data file. |
| Presets, environments | Nothing more. |

The workspace asks these before it deletes a selector, a preset or a rule.
The store trait answers each of them for every store, over the definitions that the store lists.
A store that knows a shorter way, such as an index, answers it itself.
A store trait gets such a question when the workspace needs the answer, and not before.

A store knows one kind, so it checks nothing between definitions.
The `workspace` crate does that before it asks a store for a change:
every reference names a definition that exists,
and a selector, a preset or a rule that another definition uses is not deleted.

A world is a definition like the others, and it [names files](../domains/world.md#seeding): templates, schemas and data files.

- **The store of the worlds keeps those files next to the definitions.**
  It hands out the bytes of one by the path that a world names it with.
  A store of files reads it below the directory of the workspace, and a store in memory holds the files that it was handed.
  A world that holds its templates and its schemas inline names no file, so a test writes a whole world in one place.
- **A store checks nothing in a file.**
  `world` reads a definition with its files into the start of a World, and that reading is the validation of a world:
  a template that does not read, a schema that a template does not fit, and a data file whose record does not fit its schema each fail it,
  with the file and the place in it.
  The workspace runs it when it loads, when it reloads, and before it creates or updates that world, and at no other change.
- **A store never writes a file that a world names.**
  People write templates, schemas and data files, and nothing of GaslightMQ changes them.
- **An environment names its world, and the workspace checks the name.**
  The world that a broker names exists, and a world that an environment names is not deleted.
  A broker that names none starts from the [empty World](../domains/world.md).
  `environment` holds the name that a broker names, and `world` the name that a world has.
  `resource` writes each, and `workspace` compares them as text, so neither crate depends on the other.

The `workspace` crate also holds what no store holds: the [revision](identity.md#revision) of every definition.
It keeps it in memory, beside the definition, under its kind and its name.
It also holds the one counter of the process, and every change takes its next number from there.
The load takes the first number, and reads no store for it:
the workspace keeps the revision of every definition that changed since, and every other definition that a store holds has the revision of the load.

| When | The revision of the definition |
|---|---|
| The workspace loads its definitions. | The number of the load, for all of them. |
| Someone creates or updates the definition. | The number of that change. |
| Someone keeps a live rule. | The number of the keep. |
| A reload finds the definition new or changed. | The number of the reload. |
| A reload finds the definition as it was. | The one it had. |
| Someone deletes the definition, or a reload finds it gone. | Forgotten. The delete takes a number, which nothing has afterwards. |

A change that names the revision it expects changes nothing when the definition has another one.
The workspace checks that before it asks a store, so every store is held to it without knowing a revision.
The workspace knows no run: the host checks the run of a change before it asks the workspace.

`workspace`, `host` and `control_api` each offer the types they speak in: the workspace its revision and the counter, the host the ID of its run and what a change expects, and the control plane all of them in the form they travel in.
`resource` writes them, and stays [internal](#internal-crates).
`control_server` turns one into the other, by the number of a revision and the bits of a run ID.
`journal` writes a revision of its own the same way, for the revision that each entry holds.
`control_api` carries the entries of the journal, so it offers the UI one revision: the one of the journal, under its own name.
`host` turns the revision of a change into the one of its entry, by its number.

The workspace takes in what its stores hold at the load, and again on every [reload](storage.md#reloading).
On a reload it asks every store to read again, compares what they read with what it holds, by name, and validates the result as a whole.
It takes the changes in as one change, or none of them.
No store calls the workspace, so nothing changes behind it.

A workspace has one type parameter, its context.
The context names the stores of every kind, and the workspace reaches them through it.
`host` holds the workspace over the context it is handed, and names no store.
Only what puts a process together writes a context and names a store there: `gmq` picks files or memory, and `test` uses memory.

The traits are async, because a store of files waits for the file system, and a store can be a service somewhere else.
A blocking trait would make the edge block, and the edge [has no blocking variant](#the-io-edge-is-async).
A trait awaits nothing but the store itself, so the crates that hold one need no runtime and stay outside the IO edge.
They still compile to WebAssembly, with every feature: the store in memory brings no runtime either.
`world` is the one that the browser never builds: it reaches the Kafka codec, and the UI [shares none of its types](#what-compiles-to-webassembly).
`workspace` awaits the stores it is handed, and does nothing else that is async.
Its rules are plain functions over the definitions that the stores gave it.

| Stores | Behind the traits |
|---|---|
| Files | `workspace_fs`: the YAML files of a [workspace](storage.md#workspace). |
| Memory | `definition_memory` has the store, the crate of each kind makes it a store of its kind, and `workspace` has the seven as the stores of a workspace. For tests, and for an engine that runs without a workspace. |

A [run ID](identity.md#run) is made of random bits, and no sans-IO crate reads the randomness of the system.
Whoever puts a process together reads it once and hands the host its run ID: `gmq` does, and `test` does for a test that names none.
The ID of a [presence](control-plane.md#presence) has the same form, and `surface` holds its type, which the same macro of `resource` writes.
The control server reads the randomness of the system for each presence, and hands the bits in.

`definition_conformance` holds the behaviour of the contract once, as a check.
The conformance crate of each kind holds the check of its store trait on top of it.
Its own tests run the check against the store in memory, and the tests of `workspace_fs` run it against the files,
so a store of files is held to what a store in memory does.
The conformance crates are [test support](#test-support-crates): no code that ships holds a check or a sample.

### The recording seam

A recording is not tied to one format, and a format is not tied to files.
Three contracts keep them apart, and [recording storage](recording-storage.md) describes them.

| Contract | In | Speaks of | Behind it |
|---|---|---|---|
| [Recording storage](recording-storage.md#the-storage-contract) | `recording` | Recordings and their entries. It knows no bytes. | A layout: `recording_segments` is the first. |
| [The codec](recording-storage.md#the-codec) | `recording_compression` | Bytes in and bytes out, as a stream. It knows no entry and no segment. | A way to compress, out of a closed set that a header names by a number: Zstandard is the first and the default, and none is one. |
| [Segment backing](recording-storage.md#the-segment-backing) | `recording_segments` | The data segments, the index chunks and the manifest of a recording, as streams of bytes. It knows no entry. | A place for bytes: `recording_segments_fs` for files, and memory behind a feature of `recording_segments`. |

- **The engine holds a storage, and names no layout.**
  Whoever puts a process together picks one, as it picks the stores of the workspace:
  `gmq` picks the segment layout on files, and the host keeps the segment layout in memory when nobody hands it a storage: a test, and `gmq start --upstream` without a workspace.
- **Each contract holds its errors.**
  A storage returns the errors of `recording`, in the words of a recording, and none of them names a segment or a file.
  A backing returns the errors of `recording_segments`, and the layout turns each into one of `recording`.
- **Every reader is a stream, and nothing is copied twice.**
  A backing hands out the bytes of a segment as a stream of shared buffers: on files, ranges of a mapped file.
  The codec unpacks the chunks of a block into one buffer, once.
  A storage hands out that buffer as a batch, and `recording` checks it once and reads an entry through views into it, and a frame as a slice of the buffer of its frames.
  A reader holds a few blocks at most, by a budget that a property names, and whoever keeps a view keeps its block.
- **The encoding of an entry is the contract's, and it has versions.**
  Every layout keeps the same entries, so a reader is written once, against the views.
  A message cannot grow, so a change of `call` or `journal` is a new version of the encoding.
  `recording` keeps the stored types of every version and converts an older one, and no layout has a message of its own.
- **What decides is sans-IO.**
  The entries with their encoding and their views, the summaries, the recording mode and the blanking of credentials are in `recording`.
  The framing, the manifest, the order of writing and recovery are in `recording_segments`, as functions over bytes, and a codec is a transform of bytes.
  Only `recording_segments_fs` touches a file.
- **Both traits are async, for the reason the store traits are.**
  A backing waits for a disk, and it can be a service somewhere else.
- **Each contract has its check.**
  `recording_conformance` and `recording_segments_conformance` hold what every storage and every backing does.
  The tests of the backing on files run the check that the backing in memory passes.

## The host

`host` runs the environments of one process side by side, each with an engine of its own.

- **Whoever starts an environment configures it.**
  The host makes the configuration of each instance from the environment: where the proxy listens, and the cluster
  behind it. Everything else starts at its default.
  Whoever starts the environment then sets what a flag, a variable or a file says, in the
  [order](storage.md#process-configuration) in which they win, and hands the configuration to the host.
  The host does not care where the environment comes from: the workspace, or the flags of `gmq start`.
- **One start or stop at a time.**
  The host checks the listeners of an environment against those of the environments that run, and opens them,
  as one step. Two starts never claim one port, and a stop frees its addresses before the next start checks.
  Questions about the environments that run, and the rules they arm, wait for neither.
- **The lies of the build are handed over once.**
  Whoever makes the host names the lies of its build, and the engine of every environment tells the same set.
- **A rule resolves against the workspace.**
  Arming a rule in an environment looks up the selector and the preset it names in the workspace,
  and arms it in that environment alone.
  A rule that fires an incident arms where the backend applies that incident, and nowhere else:
  the host asks the backend as it does for a scenario, when someone arms the rule, creates a live rule armed, or changes an armed live rule.
  It asks again for every armed rule that a change of the workspace replaces, so no update and no reload turns a rule
  that is armed in front of a real cluster into one that fires an incident: not a change of the rule, and not a change of the preset that it names.
- **A scenario runs in one environment.**
  Activating it resolves it against the workspace, and asks the backend of the environment whether it supports the
  incidents that its rules fire. Then the engine runs it, below the rules that someone armed by hand, with the
  definition that it had when someone activated it. An activation, a deactivation and a step by hand each take one
  number, which the scenario and the rules that the change armed or disarmed share.
- **A rule fires by hand in one environment.**
  A lie waits for the next call that the rule matches.
  An incident goes to the backend of the environment at once, and the firing counts once the backend applied it.
- **A ⌘K sentence knows the names of an environment.**
  A sentence is read for an environment that runs.
  The host hands quick inject the presets and the selectors of the workspace, with their titles,
  and the topics, groups and clients that the traffic of the environment has seen.
  The traffic keeps as many names of each kind as its configuration says, and lets go of the name seen longest ago.
- **Live rules belong to one environment.**
  A live rule resolves against the workspace when someone makes it or changes it.
  Someone can make it armed: the host arms it and adds it as one step, so it is a live rule and armed, or neither.
  It stays in the memory of its environment until someone keeps it, deletes it, or stops the environment.
  *Keep* saves it in the workspace under its name, and it stays in the state it has.
  A change of a live rule that is armed keeps its counters.
- **A rule of the workspace never stands next to a live rule of its name.**
  The host refuses a live rule under the name of a rule of the workspace, and a rule of the workspace under the name of a live rule of any environment.
  It refuses to keep a live rule while another environment has a live rule of that name.
- **Whatever someone changes has a revision.**
  The workspace holds the [revision](identity.md#revision) of every definition, and the one counter of the process.
  The host holds the number of the last change of state of every rule in an environment, and of the scenario of every environment.
  It takes that number from the counter of the workspace with every change, whoever makes it: a request, a pad, a step, a lifetime or the start of an environment.
  The revision of a rule in an environment is the later of that number and the revision of its definition.
  A request that expects another revision changes nothing, and the host answers every change with the revision it left.
  A lifetime that ends and a budget that is spent disarm a rule inside its proxy, and tell nobody.
  The host counts such a change when it next looks at the armed rules: in the task that watches the environment, or when someone reads or changes a rule before that.
  The look and the change share one lock, so the revision of an answer stays the revision of the rule until something else changes it.
- **A process has one run.**
  The host holds the [run ID](identity.md#run) that it is handed when it is made, and every snapshot names it.
  A request that expects a revision of another run changes nothing.
- **An intent says what it did.**
  The host answers a press or a turn with the rule it acted on, whether it made that rule, and what the rule is now.
  Whoever sent the intent takes it back with that, and works nothing out.
- **Every change has a surface.**
  Whoever asks the host for a change says [where it comes from](control-plane.md#where-a-request-comes-from): the surface, and the cause of a change that takes back or repeats an earlier one.
  It is the last argument of every call that changes a definition, a rule of an environment or a live rule, of a firing by hand and of an intent.
  The control server hands it over from the `from` of the request, without the presence, which the host takes for a hold alone.
  The host keeps no history of what to undo: an undo reaches it as one more change.
- **The host writes the journal of every environment.**
  The engine of an environment keeps its [journal](../domains/observation.md#journal), and the host records every change there, with where it comes from and the revision it left.
  A change of a definition enters the journal of every environment that runs, and no journal when none runs.
  A live rule that someone keeps is kept in the journal of its environment, and created in the journal of every other one.
  A live rule that is made armed is made and armed, and an armed one that is deleted is disarmed and deleted: two entries with one revision.
  A firing by hand leaves an entry without a revision, after an entry for every incident that the backend applied.
  The start and the stop of an environment and the close of a session leave no entry, so those calls take no source.
- **The host names the surface of a change that nobody asked for.**
  A rule whose lifetime ended or whose budget is spent disarmed inside its proxy: the host records it with the surface `lifetime` when it counts the change.
  A rule that disarms because the presence that held its pad ended has the surface `pad`, as the release would have had.
  What a reload takes in has the surface `file`, whoever asked for it, so a reload takes no source.
  A step that the condition of a scenario ended gets the surface `step`: the host counts it when it next looks at the
  armed rules, as a lifetime that ended, and the step and the rules that it disarmed and armed share one number.
- **Nobody changes the rules of an environment behind the host.**
  The host hands out the armed rules of an environment to read, and never the handle that arms and disarms.
  Every arming and every disarming therefore goes through the host, and has a surface.
- **A pad plays the rules of one environment.**
  The pad points at the rule that has the name of its position: a rule of the workspace, or a live rule.
  A press arms it or disarms it, as the press says, and makes the live rule of the position first when the pad has none.
  The host counts the holds of a rule, and disarms it when the last one goes.
  A hold belongs to the [presence](control-plane.md#presence) that its press came from, when it came from one.
  Whoever lets clients connect opens a presence in the host and ends it there: the host knows no connection, and waits for no client.
  It ends the holds of a presence that ended, and refuses a hold of a presence that is not open.
  A rule that disarms because its last hold ended with a presence takes the next number, as one that a release disarms, and whoever follows the host learns of it.
  A turn changes a live rule as the encoders of the host's configuration say, and never a rule of the workspace,
  which changes in the workspace.
- **A task watches each environment.**
  It counts the calls of the environment in its traffic, and tells what happens to its sessions and its armed rules.
  The traffic matches each call against the selectors that someone follows, and the task hands the call to them.
  A rule that a firing spent or whose lifetime ended disarms there, as one that someone disarmed.
  The task takes every entry of the journal from the events of the engine, and tells it, so the entries of one environment reach a follower in the order of their IDs.
  The task ends a moment after the proxy, once it took every event, and the stop waits for it.
- **Every change reaches whoever follows the host.**
  The host tells each change once: an environment started or stopped, a definition changed through the host,
  a rule changed its state or a live rule its definition, a live rule left, what happened to a session,
  and an entry of a journal.
  A change names what changed, and whoever follows the host asks it for the state of that thing.
  What happened is no state, so it comes whole: what happened to a session, and an entry of a journal.
  Changes are states, so a follower that reads one late reads the newest state, and one that falls behind learns how
  many it missed and asks for everything again.
  A [reload](storage.md#reloading) is a change like the others.
  The workspace says which definitions it changed and what the stores read, before it takes the reload in.
  The host checks there what only it knows: that no rule of the files has the name of a live rule, that every armed rule still resolves,
  and that none of them would fire an incident that the backend of its environment does not apply.
  Then it takes the reload in, and replaces every armed rule that resolves to another rule, which keeps its counters.
  A rule of the workspace that the reload took away disarms.
  A reload that does not fit changes nothing, and the host answers with what does not fit.
- **An environment records on its own, into the storage of the process.**
  Whoever puts the process together hands the host a storage of recordings, and every engine holds it.
  The host starts and stops the recording of an environment, and names it by a clock of instants in UTC, to the
  millisecond: the wall clock, unless a test hands an instant that stands still. A recording that would start at the
  millisecond of the one before it in its environment starts at the next, as the [recording ID](identity.md#recording-id) says.
  A recording keeps as much of a call as the configuration of its environment says, and metadata alone in front of a
  real cluster until someone says otherwise.
  The start and the stop of a recording leave no entry in the journal, and no revision: what was recorded has happened.
  A recording that stops by itself leaves one, with the surface of its start, and whoever follows the host learns of
  every start and every end.
- **A recording is queried against the workspace.**
  The host resolves the selector of a query, or the filter of an index, against the selectors of the workspace,
  with a draft in place of the selector of its name, and the engine reads the recording.
  A query changes nothing: no file, no rule, no live state and no journal.

- **An environment with a broker starts both, on one clock.**
  The host asks the workspace for the world that the broker names, with its files, and starts the
  [task that drives the broker](#the-backend-seam) with the World that they give.
  A broker that names no world starts from the empty World, and the host asks the workspace for nothing.
  The engine of the proxy gets the handle to that task as its backend, and the clock that the task moves.
  An environment whose world does not read as a World does not start, and the error says everything that does not fit.
  A stop ends the proxy first and then the task, and the World goes with it: the next start begins at the world definition again.
- **Someone changes the clock of a broker through the host.**
  A pause, a speed and a step each go to the task of the broker, which moves the clock.
  The call says [where it comes from](control-plane.md#where-a-request-comes-from), and the host records it in the journal of the environment, without a revision:
  the clock moved, and nobody takes that back.
  An environment in front of a real cluster has no clock to change, and the host refuses.
- **An incident by hand goes to the broker of its environment.**
  The host hands it over as it hands over the incident of a rule that someone fires,
  and records what the broker applied, with the surface of the request and without a revision.
  A broker that rejects the incident changed nothing, and the host answers with the rejection.
  In front of a real cluster the backend rejects every incident, by hand as from a rule.
- **An incident that a rule fires on a call goes to the broker too.**
  The engine hands it over with its events, and the task of the broker takes those before its next message:
  the incident is in force before the broker takes the next request.
  The task records what the broker applied, with the surface `step` and without a revision.
  A broker that rejects the incident changed nothing, and the log of the process says why.
- **The World is read through the host.**
  The host asks the task of the broker for the state of its World, and for the records of a partition from an offset on.
  It hands out the state as `world` has it, with the world definition that the World started from, which says where the records of each topic come from.
  It hands out each record as a consumer reads it, with whether the broker made it up, and with its value decoded where the definition gives its topic a format.
  A preview holds no more records than the configuration of the host says.
  The control server turns both into the view of `control_api`.
  Reading changes nothing, and it waits for no call of a client.
  The worlds of the workspace need nothing of their own: they are definitions, which the workspace of the host lists with their revisions.
- **A change of the World reaches whoever follows the host.**
  The task tells the host when the broker said `WorldChanged`, and the host tells it as one more change:
  it names the environment, and whoever follows asks for the state.
- **A built-in registry is a listener of its environment.**
  The host starts the [schema registry](backends.md#the-built-in-registry) of an environment with a broker that names one,
  with the subjects of its World, and stops it with the environment.
  It checks the address of the registry with the listeners of the environment, in the one step of a start.
- **A broker records in full.**
  The recording of an environment with a broker keeps the whole of every call, unless the environment says otherwise:
  the [default](storage.md#privacy) of the Simulated backend.
- **A save and a seed create a world, as the host creates every definition.**
  A [save](control-plane.md#saving-and-seeding-a-world) starts from the state that the host hands out: the World as it stands, and the definition that it started from, which says where the records of its topics come from.
  A seed reads a recording of the storage of the host, whichever environment wrote it: `world_seed` makes the definition, from the reader that the engine hands out and the facets of the index of that recording.
  The journal of every environment that runs records the new world, and whoever follows the host learns of it.
  A workspace that is read-only is asked for nothing.
- **A topic whose records come from a recording starts with them.**
  The workspace reads such a topic as one that starts empty, because it knows no recording.
  The host reads each recording that the world of a broker names, once, before the World starts, and gives every such topic the logs that `world_seed` reads from it.
  An environment whose recording is not there does not start, and neither does one whose recording is metadata-only, which holds no records.

## Lies as crates

A lie has a definition and a behaviour, and they live in different crates.

| Part | Crate | Holds | Reaches `wire` |
|---|---|---|---|
| Definition | `lie` | Every lie kind as data: its parameters, its stage and its `serde` mapping. | No |
| Contract | `lie_api` | The `Lie` trait, and the effect that one lie asks the pipeline for. | Yes |
| Behaviour | One crate per kind, listed below | What a kind does to a request or a response. | Yes |

Rules, call records, the workspace and the control plane carry lie definitions.
A definition needs no Kafka codec, so none of them reaches `wire` through `lie`.
The `Lie` trait reads requests and responses, so `lie_api` depends on `wire`.
The pipeline decodes a request once, with the topics it knows by ID, and every lie reads that:
the trait takes the decoded request of `wire_edit`, and no behaviour decodes it again.

The split rests on one rule:
every lie definition is data in `lie`, and the `lie_*` crates hold behaviour only.
A `lie_*` crate with a definition type of its own would put `wire` back under every crate that carries a rule,
and so under `control_api` and the UI.

A lie kind gets its own crate when it reads or rewrites payloads.
Those kinds are large, they know specific Kafka APIs,
and they change at their own pace.

| Lie kind | Behaviour in | Reason |
|---|---|---|
| Refusal | `lie_refusal` | Knows the error shape of every API, and how to remove and merge partitions. |
| Topology | `lie_topology` | Knows Metadata, `FindCoordinator` and `DescribeCluster`. |
| Data | `lie_data` | Knows record batches, compression and checksums. |
| Progress | `lie_progress` | Knows offsets in Fetch, `ListOffsets` and `OffsetFetch`. |
| Configuration | `lie_config` | Knows `DescribeConfigs`. |
| Timing, silence, hang-up | `lie_api` | Each one is a single instruction to the pipeline: hold, drop or close. They need no payload code. |

Every kind implements the `Lie` trait from `lie_api`.
The pipeline works with a set of lies that the engine registers,
so `pipeline` depends on `lie` and `lie_api`, and on none of the crates of a lie kind.

The pipeline asks a lie when only the lie knows what to do to this call:
a refusal and a rewrite carry a request or a response, and a silence and a hang-up say whether to drop or to close.
It does not ask a timing lie.
The wait of a stage is the sum of the delays that apply there, and the throttle is their maximum.
Both are sums over lies, so they come from `combine`, and the pipeline holds the call once for all of them.
A new kind adds its definition to `lie` and its behaviour to a crate of its own, and it does not touch the pipeline.
A build can leave a kind out.
Such a build still reads that kind's definitions, because they are data in `lie`.

Incidents do not get a crate per incident.
An incident is a value in the `incident` crate.
`world` applies it, and nothing emulates one: [incidents need a broker](backends.md#capabilities).

## What compiles to WebAssembly

The UI runs in the browser.
It reaches the engine only through the [control plane](control-plane.md).
It shares the engine's definition types, and it runs none of the engine's behaviour and none of the Kafka codec.

The definition types are a public contract already, because they are the workspace's YAML files.
The control plane carries the same types, so a rule has one form in a file, in a request and in the UI.
A definition type only holds valid values.
The UI therefore checks a value in a form with the engine's own types, and without a round trip.

| Crate | The UI uses it to |
|---|---|
| `kernel` | Check and show topic names, partitions, offsets and the parts of an ACL binding with the engine's own types. |
| `definition_api` | Nothing by itself. The crates of the definitions hold their store traits over it, so it compiles wherever they do. |
| `resource` | Check a name or a title while someone types it, through the name and title types of `selector`, `rule` and `environment`. The crate is internal, so the UI never names it. |
| `field`, `selector` | Build and edit selector definitions. |
| `lie`, `incident`, `trigger`, `rule`, `scenario` | Edit definitions with the engine's own types. |
| `call`, `journal` | Render verdicts, explanations and the history of a rule. |
| `environment`, `clock` | Show environments, and the instants that calls and journal entries carry. |
| `surface` | Turn pad presses into intents. |
| `control_api`, `control_client` | Talk to the engine. |
| `ui` | Run in the browser: the views, and what the UI knows from the live stream. |

The UI names the definition types through `control_api`, which re-exports them.

Whatever needs the engine's logic is an operation of the control plane.

| The UI wants to | It asks the control plane to |
|---|---|
| Highlight the recorded calls a draft selector matches, while someone types. | Query the recording with the draft. |
| Preview a ⌘K sentence. | Parse the sentence. |
| Show the records of a topic in the World view. | Preview the records at an offset. |
| Check a definition against the rest of the workspace. | Create or update it. The host validates it with the `workspace` crate. |

See [drafts](control-plane.md#drafts).
The engine sees the whole recording and the whole workspace, and the browser only holds a window of both.
The CLI and tests get the same operations.

The World is the one district whose definition types the UI does not share.
Those types live in `world` and `virtual_log`, which reach `wire` and `schema`.
`control_api` holds its own view of the World's state instead.

`surface` does run behaviour in the browser:
it turns pad presses into intents.
That behaviour belongs to a control surface, not to the engine.

`ui` keeps the [undo history](../domains/control-surfaces.md#undo-and-redo) of its tab.
That is the memory of a surface, and no behaviour of the engine either:
the UI reads the inverse of a change from what the control plane answered, and the engine decides whether it still applies.

The crates in the table stay free of threads, files and sockets.
`control_client` is the exception.
It is part of the IO edge, and in the browser it reaches the engine through the browser's own HTTP and WebSocket.

The dependency closures of `control_api` and `ui` never reach `kafka-protocol`.
CI enforces the boundary for the crates in the table that exist.
It builds each one for WebAssembly, with all its features,
and it checks that the dependency closure of none of them reaches `kafka-protocol`.
Two missing edges keep it that way.
`lie` does not depend on `wire`, and `control_api` does not depend on `world`.

## Instances in a test

Two crates start GaslightMQ for a test.
`test` starts it inside the test's own process, and `testcontainers` starts it in a container.

| A test needs | `test` | `testcontainers` |
|---|---|---|
| An instance | A proxy in front of a real cluster, or a proxy in front of a broker, inside the test's own process. | A container from the GaslightMQ image, at the version the test names: `gmq start --upstream` in front of the cluster the test names, or `gmq start --simulated` in front of a broker. It starts the [environments](storage.md#environments) the test names once `gmq start` reads them. |
| Definitions | A workspace in memory, which the test fills through the control plane or hands over filled. A test that wants other stores hands over their context. | The files of the workspace the test hands over. The crate copies them into the container before the process starts, so what the process writes stays in the container. Without one, a workspace in memory. |
| A control plane | A control server on a free port, in the test's process. The test reaches the instance through it, as it would reach a container. | The control plane of the container, under the address the crate hands out. |
| An address | Every listener takes a free port, so tests run side by side. The crate hands out the addresses the test's clients connect to. | The container publishes every listener on a free port of the machine, so tests run side by side, and the proxy advertises its brokers under the published ports. The crate hands out the addresses under which the test reaches the Kafka endpoints and the control plane. |
| A moment to begin | The listeners accept connections from the moment the test holds the instance. | The crate waits until the process printed `ready`, and its [health](control-plane.md#health) says that its environments run. |

A cluster of several brokers needs no instances of its own.
One broker simulates a whole cluster, and its [World](../domains/world.md) says how many broker nodes the cluster has.
A proxy in front of that broker gives the test such a cluster behind a proxy.

From there, a test works the same way with both crates:
it activates a scenario, runs its clients and [asserts on the recording](control-plane.md#tests).
A test activates a scenario, starts and stops a recording, and queries it with a selector:
the answer holds the calls that the selector matches, with their verdicts and explanations, and their count over the whole recording.

`test` puts a process together, as `gmq` does:

- **The test holds GaslightMQ as one value.**
  The value holds the host, the control server in front of it and a client of the control plane.
  The listeners accept connections once the test holds it.
  A stop waits until everything has stopped and every address is free.
  A test that lets go of the value without a stop stops it a moment later, and waits for nothing.
- **It runs one environment.**
  The workspace gets the environment of the instance, under a name that the test may pick, so the control plane knows it by that name.
  A proxy in front of a real cluster is `proxy` until the test names it, and a proxy in front of a broker is `broker`.
  `test` starts it, so it configures it: every instance runs with the defaults of its configuration, on the listeners of the test, unless the test changes them.
- **The proxy tells every lie that GaslightMQ has.**
  A test of a user arms whatever lie it needs, without naming the lies of its build.
- **Its client is the surface `test`.**
  Every request says that it comes from a [test](control-plane.md#where-a-request-comes-from), and names no presence.
  The test has the process to itself, so it leaves `expects` out of its changes, and the [last change wins](control-plane.md#revisions).
  A test that wants another client, such as the UI in a browser, takes the address of the control plane.
- **The test names its run, or gets one.**
  A test may name the [run ID](identity.md#run), and compare it with what it reads.
  A test that names none gets one from the randomness of the system.
- **Everything tunable is a property.**
  The configuration of the environment, with the engine of the proxy and its backend, the one in front of the
  cluster or the broker with the speed that its clock starts with,
  the address that the listeners listen on, the host that clients reach the brokers under,
  the configuration of the host and the one of the control server each have a default, which a test may change.

`testcontainers` starts the image, and `gmq` puts the process together in it:

- **The test holds the container as one value.**
  The value holds the container and a client of the control plane, and it has the words of the value of `test`:
  the bootstrap address, the environment, the client, the address of the control plane and the run.
  The test holds it once the process is ready. A stop asks the process to stop, kills it after a stop timeout,
  and waits until the container is gone. A test that lets go of the value without a stop removes the container,
  and waits for that.
- **It runs `gmq start --upstream` in front of the cluster.**
  The test names the bootstrap server of its cluster, and may name the environment.
  The proxy tells the lies of the build of the image.
- **Or it runs `gmq start --simulated`.**
  A test that wants a fake cluster asks for a broker in place of a cluster, and hands over a world when it wants one.
  The crate writes a world that the test wrote inline into the copy of the workspace, as the file of its name, before the process starts.
  The container publishes a listener for each broker node that the test asks for, and the built-in registry when the test asks for one.
- **The test sets the networks up.**
  The container runs on the network of containers that the test names, through the network of the container
  runtime, and the crate creates none and picks none. The test hands over the bootstrap server of its cluster as the
  container reaches it: an alias and a port on that network, or any address that the network leads to.
  Whoever wants the container on several networks connects them, as with any other container.
- **The listeners serve the test through published ports.**
  The proxy listens on the ports that the image exposes: the bootstrap listener, a listener for each of as many brokers
  as the test asks for, and the control plane. The container publishes each on a free port of the machine, and the
  proxy names each broker to its clients under the host of the containers and its published port: the
  [advertised listeners](storage.md#the-flags-of-gmq) of `gmq start`, as a broker of Kafka has them.
  Nobody knows the published ports before the container runs, so the process waits for them on its standard input,
  and the crate writes them there once the container runs. The image holds no shell to wait in, so the binary waits.
- **No client in another container yet.**
  A client in another container of the network would need a listener of its own, which the proxy advertises under
  the alias of the container, as Kafka's own containers have one for each network.
  That needs a proxy with several listeners, each answering Metadata with the addresses of its own, and arrives with it.
- **The process says when it is ready.**
  The crate reads the lines that `gmq start` prints: its run, and `ready` last.
  It then asks the control plane for its health, where the container publishes it.
- **The files of the workspace are copied in.**
  The process runs as the owner of the copied files, so it writes its definitions and its recordings below them,
  in the container. The files of the test never change.
- **The image is a property.**
  The image of the release that the crate belongs to is the default. An environment variable names another image for
  a whole test run, and the configuration names one for a single container: `just test-image` builds the image and
  names it.
- **Its client is the surface `test`,** as the client of `test` is.
- **Everything tunable is a property.**
  The image, the name of the environment, the network, the number of brokers that get a published listener, the start
  timeout, the stop timeout and the lines of the log that an error shows each have a default, and so do the speed
  that the clock of a broker starts with, and whether it has a schema registry.

A test arms its rules one by one through the control plane, or activates a scenario there, and asserts on what its clients
saw, on what the cluster holds, on where the scenario stands, and on the calls that its recording holds.
A test that follows the calls of its environment on the live stream knows when the proxy handed a call to the recording,
because a call reaches the recording before it reaches a follower.
A proxy in front of a real cluster gives a free port to each broker that it finds, so a test names no broker,
however many the cluster has.

### What a test says

Both crates hand the test the same words, and `control_client` holds them:
the environment that runs, with its rules, its scenario, its recordings, the calls it follows and its journal.
A test writes what it does in the words of the files of a workspace, and in no other language.

```rust
let gaslight = GaslightMq::proxy_in_front_of(cluster)
    .recording(RecordingMode::Full)
    .recording_from_the_start()
    .activating(scenario! {
        mode: sequence,
        seed: 7,
        steps: [
            { until: { calls: 1, selector: { api: Produce } } },
            {
                arm: [{ selector: { api: Produce }, action: { lie: refusal, error: NOT_LEADER_OR_FOLLOWER } }],
                until: { firings: (TRIES_REFUSED) },
            },
            {},
        ],
    })
    .start()
    .await?;
let leader_moves = gaslight.rules().arm(rule! { selector: { api: Fetch }, action: { lie: silence } }).await?;
```

- **A definition is its YAML.**
  `rule!`, `scenario!` and `selector!` write the map of a definition as a file holds it, inside the code of the test, and
  read it with the reader of the files, so an error names the path of the key that failed: `trigger.first: a count is at least one`.
  A bare word or a literal is a value of the YAML, as in a file: `Produce`, `750ms`, `"orders.*"`.
  A Rust expression in parentheses is a value of the test: `(TRIES_REFUSED)`. Its `serde` form stands in the map.
  The text of a definition, pasted from a file, reads the same, and so does the name of a rule or a scenario of the workspace.
  The macros check nothing while the test compiles: the reader checks the definition when the test hands it over.
- **Nothing needs a name.**
  A rule and a step have the [names that identity gives them](identity.md#name).
  A live rule that a test arms takes its name with `-2`, `-3` and so on when a rule of the environment has it.
  A scenario that a test activates without a name is `scenario`, numbered the same way.
  Whatever the test armed or activated comes back as a value, and the test asserts and changes it through that value:
  an explanation says whether the rule applied, and the rule disarms, fires and counts its firings.
- **What the instance starts with is declared before it starts**, as a cluster of `test_kafka` declares its topics:
  the files of a workspace, the definitions of the workspace, the rules armed from the start, the scenario activated,
  the mode of its recordings, and whether a recording runs from the start.
  The instance does each through the control plane once it runs, and a start that one of them fails stops the instance again.
- **A test waits on the calls it follows, and never on the clock.**
  It follows the calls of a selector before it acts, and then waits until that many have reached the recording.
  The wait has a timeout, a property of the configuration of the client, so a call that never comes fails the test.
- **Every call has its error, named after it.**
  An error says whether the definition did not read, the control plane was not reached, or the operation refused,
  and holds the error of the operation then.
  The control client itself answers an operation with what the control plane answered, its answer or its error, or
  with a `SendError` when no answer of its own came.
- **The control client stays at hand,** for whatever the words of a test do not say.

A test that wants a fake cluster starts one from a world, with the same value and the same words:

```rust
let gaslight = GaslightMq::broker()
    .with_world(world! {
        brokers: 3,
        topics: [{
            name: orders,
            partitions: 3,
            replication: 3,
            records: { template: { id: "order-{{seq}}", amount: "{{number 5 500}}" }, existing: 1000 },
        }],
    })
    .start()
    .await?;

gaslight.clock().pause().await?;
let down = gaslight.world().apply(incident! { incident: broker-goes-down, broker: 2, failover: true }).await?;
gaslight.clock().step(SESSION_TIMEOUT).await?;
let world = gaslight.world().state().await?;
```

- **A fake cluster is a broker, and a proxy in front of it.**
  `GaslightMq::broker()` alone starts from the [empty World](../domains/world.md): a test then creates its topics as against a real cluster.
  `with_world` hands it a world as `world!` writes it, the text of a world file, or the name of a world of the workspace that the test hands over.
  The instance is a [proxy with a broker behind it](README.md#instances-and-processes), so every other word is there: its rules, its scenario, its recordings and the calls it follows.
  A test that arms nothing has a truthful fake Kafka.
- **`world!` writes a world as its file does.**
  A [template or a schema stands in it](../domains/world.md#templates), so a test names no file.
  A world without a name is `world`.
  The reader of the world files reads it when the instance starts, and a start whose world does not read fails with the path of the key.
  `control_client` holds the text and knows no World: the crate that starts the instance reads it.
- **The world is declared before the start, as everything that the instance starts with.**
  The control plane [carries no world definition](control-plane.md#saving-and-seeding-a-world), so a test creates none later.
  `test` creates a world that the test wrote in its workspace, before the environment that names it, and a start whose world is no start of a World fails there.
  A world of a name is one of the workspace that the test hands over: in its context, or among the files of a workspace.
  A start that names a world that is not there fails.
  `with_world` is a word of a broker alone: the configuration of a proxy in front of a real cluster, which has no World, has no such word, and a test that says it does not compile.
- **A world of the files brings its files.**
  A world names its templates, its schemas and its data files by their paths.
  `test` reads the ones that the worlds of the handed-over files name, once, and the store of the worlds of its workspace hands them out, where the context of the test holds no file of that path.
- **What a broker runs with is a property**, as what a proxy runs with is:
  the properties of a broker of Kafka and the speed that its clock starts with, in the configuration of its environment.
  A clock that starts paused stands at the start of its world until the test steps it.
- **The clock is the test's.**
  `clock()` pauses the clock, sets its speed and steps it, and tells its time.
  A test of a timeout steps over it, and waits for no real second.
  A test that steps the clock uses clients whose waits it controls, because [real clients live in real time](backends.md#simulated).
- **An incident is its YAML too.**
  `incident!` writes an incident as the action of a rule writes it, and `world().apply` hands it to the broker [by hand](control-plane.md#an-incident-by-hand).
  The answer is the incident with its consequences.
  A proxy in front of a real cluster has no World, and no incident.
- **`world()` reads the World**: its state as the control plane has it, and the records of a partition from an offset on.
  A test asserts on what the cluster holds there, as it asserts on a real cluster through the handles of `test_kafka`.
- **A broker has its own errors, named after what the test asked.**
  The words of the clock, of an incident and of the World each fail with an error of their own, as every word of a test does.

## The facade

`gaslightmq` is the one crate that a library user names.
A program that runs GaslightMQ as a part of itself builds on it: a tool of a platform team, or a harness that is no test.
A test of an application uses [`test`](#instances-in-a-test), which has the words of a test.

```rust
let staging = gaslightmq::Proxy::in_front_of(cluster)
    .listening_on(listeners)
    .with_workspace("gaslight")
    .await?
    .start()
    .await?;

let fake = gaslightmq::Broker::of(world! { brokers: 3, topics: [{ name: orders, partitions: 3 }] })
    .with_control_plane(address)
    .start()
    .await?;

let host = gaslightmq::Host::in_workspace("gaslight")
    .await?
    .with_control_plane(address)
    .start()
    .await?;
host.start_environment(&"orders-sim".parse()?).await?;
```

| Type | Is |
|---|---|
| `Proxy` | One environment: a proxy in front of a real cluster. |
| `Broker` | One environment: a proxy with a broker behind it, started from a world or empty. |
| `Host` | A process with several environments: it starts and stops the environments that its workspace names, over the [host](#the-host). |

- **The facade puts a process together, as `gmq` does.**
  It writes the context of the workspace, files or memory, picks the storage of the recordings, and makes the [ID of the run](identity.md#run).
  A `Proxy` and a `Broker` are a host with one environment.
- **It is thin.**
  It holds no behaviour that `host` does not have.
  Whatever a `Proxy`, a `Broker` or a `Host` does, it does through the host of `host`, and each of the three hands that host out for everything else.
- **The host that it hands out is one type.**
  A start picks files or memory when it runs, and the host has one type parameter, its [context](#the-store-seam).
  The facade writes one context for both, `WorkspaceStores`: a store of each kind that asks the files of the workspace or the store in memory, whichever the process holds, and keeps the store contract as that one does.
  So no type of the facade has a parameter for its stores.
- **A start is a value with named properties.**
  `Proxy::in_front_of`, `Broker::of`, `Broker::empty` and `Host::in_workspace` each make a start with every default: `ProxyStart`, `BrokerStart` and `HostStart`.
  A start holds the configuration of each part as a property: the engine of the proxy, its backend, the host and the control server.
  The program changes what it wants to, and `start` starts it.
  The words of a start are few: `named`, `listening_on`, `with_workspace` and `with_control_plane`.
- **It listens where it is told.**
  Its defaults are those of the [flags of `gmq`](storage.md#the-flags-of-gmq), and not the free ports of a test.
  The environment of a `Proxy` is called `proxy` and the one of a `Broker` is called `broker`, until the program names it.
  Such an environment is no definition of the workspace, as the one that the flags of `gmq start` describe is none: the workspace holds no environment of its name, or the start fails.
- **A workspace is its directory, and whether the process writes it.**
  `with_workspace` and `Host::in_workspace` take a directory, or the files of a workspace with their access: read-only, or written with each change or on a save.
  With the files of a workspace, the recordings are files below `recordings.directory`, and the live rules are in the [scratch](storage.md#scratch), unless the workspace is read-only.
  Without them, every definition, every recording and every live rule lives in memory.
- **A workspace brings its settings.**
  A start reads the [`gaslight.yaml`](storage.md#process-configuration) of a workspace once, when the program names the workspace: `with_workspace` and `Host::in_workspace` wait for the file.
  They set every property that the file names, as any word of a start sets its property, so the start holds what the file says.
  Whatever the program changes afterwards wins, and no start compares a property with its default to guess who set it.
  A program therefore names its workspace first.
  A file that does not read, or a setting whose value its configuration does not take, is a `WorkspaceSettingsError` there, and no start.
  `environments` and `control.listen` say what `gmq start` starts and where its control plane listens, and the facade reads neither: it starts what the program names, and listens where it is told.
- **A broker starts from a world of the workspace, from a world of the program, or empty.**
  `Broker::of` takes a `StartingWorld`: the name of a world of the workspace, the text of a world as `world!` or a file writes it, or a world definition.
  The workspace gets a world that the program hands over when the broker starts, as it gets every definition, and a text that names no world is `world`.
  A test declares its world with `WorldToStartFrom` of `control_client`, a name or text, and the facade takes that too: its own type has the definition as well, which no test hands over.
  `Broker::empty` starts from the [empty World](../domains/world.md).
- **A definition is its YAML in a program too.**
  The facade re-exports `rule!`, `scenario!`, `selector!`, `incident!` and `world!`, so a program writes a definition as a test does.
- **A host starts the environments of its workspace by their names.**
  `start_environment` reads the environment from the workspace, and starts it as its file describes it, with the seed and the settings of the recorder that `gaslight.yaml` names.
  The host starts none by itself.
- **It has a control plane when it is asked for one.**
  Without `with_control_plane`, the process serves no control plane and no UI, and the program drives the host with calls.
  With it, the facade starts the control server in front of the host, and hands out a client.
- **It tells the lies of its build.**
  The facade has one feature for each crate of a lie kind and one for each backend, as `gmq` has.
  `upstream` adds `Proxy` and `simulated` adds `Broker`, and each turns the feature of that name of `host` on.
  The workspace names `host` without its default features, so each crate that builds with it names the backends it runs.
  `control_server`, `test` and `gmq` name both, until each has the two features of its own.
  `test` tells every lie instead, because a test should not have to pick features.
- **It re-exports what its user names.**
  The definition types through `control_api`, one module per domain, the control client, the configuration of each part, and the error of every call that it offers.
  Each crate that a user names is a module of the facade: `gaslightmq::rule`, `gaslightmq::world`, `gaslightmq::host`.
  A user of the facade depends on no other crate of the workspace.
- **Each start has its error, named after it.**
  `ProxyStartError`, `BrokerStartError` and `HostStartError` say what did not start, in the words of the facade.
  A proxy and a broker are a host with one environment, so their errors keep the `HostStartError` of the host that did not start.
  A saved environment that does not start has a `SavedEnvironmentStartError`, and a workspace that is not taken a `WorkspaceSettingsError`.
- **The names follow the words of a test.**
  `in_front_of` and `start` mean what they mean in `test`, so someone who wrote a test reads a program.

## A real cluster in a test

`test_kafka` gives a test of this workspace a cluster of real brokers.
`test` and `testcontainers` start GaslightMQ for the test of a user, and `test_kafka` starts what GaslightMQ imitates.

It stands with the applications, because nothing of the product depends on it.
A crate that speaks to a real cluster takes it as a dev-dependency:
`kafka_client_native`, `backend_upstream`, `engine`, `host`, `control_server`, `test` and `testcontainers`.
It depends on vocabulary alone, so every crate above `wire` can use it without a cycle.

- **One cluster, several brokers.**
  A cluster has as many brokers as the test asks for.
  Each one is a real broker with an address of its own, and partitions have their leaders on different brokers.
  A client that does not follow leaders therefore fails against it.
- **The version of Kafka is a property.**
  The image has a default, which is the version this workspace tests against.
  An environment variable names another image for a whole test run, and a configuration names one for a single cluster.
- **What sets the cluster up is not what the test is about.**
  The handles of a cluster create topics, write records and read them back.
  Each sends one request at a fixed version to the broker that has to answer it.
  They negotiate nothing, retry nothing and follow no leader over time.
  A bug in a client cannot hide in the code that checks what the client did.
  Both sides share the codec of `wire`, so a bug that the codec makes the same way in both directions stays hidden.
- **The cluster ends with the test.**
  It ends when the test lets go of it, and when the process of the test ends for any other reason.
  Tests of one binary share one cluster, and keep apart by the names of their topics and groups.
- **The tests need Docker.**
  `cargo test --workspace` runs them, and so do `just test` and CI.
  Without Docker they fail, and the failure says that the cluster did not start and why.
- **A container next to the test reaches it on a network.**
  Every broker advertises an address of the machine, the loopback and a port that the container runtime published,
  which a container does not reach. A cluster that a configuration puts on a network of containers joins it under an
  alias, and every broker has a listener more there, which it advertises under that alias and a port of its own:
  the `withListener` of the Kafka containers of Testcontainers. The container of `testcontainers` reaches the
  brokers there. The cluster creates the network when it is missing, and removes it once it ends, if it created it.
- **A cluster has an authorizer when its configuration asks for one.**
  It is Kafka's standard authorizer, which the [broker imitates](../domains/acls.md#the-authorizer).
  The listeners stay plain, so the brokers of the cluster are `User:ANONYMOUS` themselves, as every client is.
  The cluster therefore starts with `allow.everyone.if.no.acl.found` set to `true`: its brokers reach each other before a binding exists.
  A test that puts a binding on the cluster itself keeps what the brokers need allowed there.
  The handles create, list and delete bindings.
- **The World that a test compares with it is its copy.**
  Its definition sets `allow.everyone.if.no.acl.found` to `true` too, and holds the bindings that the test made in the cluster.
  The property decides one case alone: a resource that no binding covers.
  A resource that a binding covers is decided the same under both values, so the comparison holds every other row of [the decision](../domains/acls.md#the-decision) for the default as well.
  The default of the property, `false`, refuses where no binding covers the resource.
  No plain cluster starts that way, because its own brokers would be refused, so no test compares that row with Kafka: the tests of `sim_acl` hold it to the table.
- **A binding for another principal matches nobody, on both sides.**
  Without principals, a binding for `User:ANONYMOUS` and one for `User:*` match the same clients, so neither shows that a principal is matched by its name.
  The comparison therefore puts bindings for a principal that no client is, such as `User:alice`, into the cluster and into the World.
  An `ALLOW` for `User:alice` alone on a topic covers the topic and allows nobody, so the client is refused there, and a `DENY` for `User:alice` beside an `ALLOW` for `User:*` refuses nobody.
  Both sides answer the same, in the errors and in the authorized operations.
- **That World has no principals, and no incident changes it.**
  Every client of a plain cluster is `User:ANONYMOUS`, so a real cluster has nothing to hold a [principal of a World](../domains/acls.md#the-principals-of-a-world) against,
  and it has no call that changes a set of bindings in one step.
  Both are [GaslightMQ's own](../domains/acls.md#what-kafka-does-not-have): the tests of `sim_acl`, of `world` and of `broker` hold them to their specification.
  What the comparison holds for `User:ANONYMOUS` holds for every principal, because the authorizer decides on a principal and never on where it came from.

## Third-party clients in a test

`test_clients` gives a test of this workspace clients that share nothing with GaslightMQ.
`test_kafka` starts what GaslightMQ imitates, and `test_clients` starts what GaslightMQ has to convince.

It stands with the applications, because nothing of the product depends on it.
It depends on `clock` alone, for the time spans of its configurations.

- **The clients are the ones that people run.**
  kcat is librdkafka, the client behind most clients that are not Java.
  The verifiable consumer and the verifiable producer are tools of Kafka itself, and Kafka holds its own brokers to them.
  Each picks the version of every request, refreshes its metadata, follows leaders, joins groups, commits and numbers its batches by itself.
  A deviation of the broker that the codec of `wire` hides from the clients of this workspace shows there.
- **A test asserts on what a client prints.**
  A verifiable tool prints one event for each thing it did, and the crate reads the events:
  the partitions of a rebalance, the records of a poll, a commit with its answer, the acknowledgement of a record.
  kcat prints records and metadata, and the test reads its lines.
- **The image of a program is pinned.**
  Each image has a tag and the digest of its content, so a tag that moves changes nothing.
  The tools of Kafka have the version of the brokers of `test_kafka`, and a test of the crate holds the two together.
  A configuration names another image for one program.
- **An example runs as its README says.**
  The reader of an example changes into its directory, and runs a few lines: `gmq`, and clients that reach it on `localhost`.
  The crate opens a machine for that reader: containers that share one `localhost`, so each example has the ports that its files name, and the examples run side by side.
  `gmq` runs from the image of GaslightMQ, in a copy of the directory of the example, and every other line runs in a shell next to it.
  A test hands over a line as the README writes it, and a line that the README does not hold is an error.
  A test ends by asking whether it ran every line of the README, so a line that someone adds there fails the test until the test runs it.
  The README and its test cannot say different things.
- **The port of the control plane comes from the image.**
  The image says in `GMQ_CONTROL_LISTEN` where its control plane listens, and the machine of the reader publishes that port, so the test asks the control plane what a README promises and no line of it shows.
- **A file of an example that is no line for a client runs as the file writes it.**
  A step of a CI file runs as its script, on the machine of the test, and what it publishes there it publishes on that machine.
  The crate knows the container that the step started by the ID that the step printed, and removes that one alone.
  A Compose file comes up through the same library as every container, in a project of its own.
- **Every program ends with the test.**
  A container is gone when the test lets go of it.
  A program that a line started inside the machine of a reader is gone with that machine.
- **The tests need Docker and the image of GaslightMQ.**
  `just test-clients` builds the image and runs them, and so does the job of that name in CI.
  `just test` leaves the crate out, as it leaves out `testcontainers`.

## Features

- Every crate with definition types has a `serde` feature.
  `control_api` has none: its types exist to travel, so their `serde` forms are always on, and so are those of the definition types it carries.
- `control_client` has one feature per transport: native and WebAssembly.
- `tls` has one feature per [crypto provider](#the-crypto-provider-of-a-build), and `control_client`, `test`, `testcontainers`, `gaslightmq` and `gmq` have the same two, and pass them on.
  `ui` has none.
- `host` has one feature per backend, `upstream` and `simulated`, both on until a build leaves one out.
  A build needs one of them.
  `gmq`, `test` and `gaslightmq` have the same two, and pass them on.
- `gmq` has one feature per backend and one per crate of a lie kind,
  so a build can ship the proxy without the fake broker.
  Today it has `refusal`, on by default. The one backend, in front of a real cluster, comes with `host`, so it has no feature yet.

## Build order

The crates arrive in the order the [first version](../README.md#first-version) needs them.

| Step | Crates | Result |
|---|---|---|
| 1 | `kernel`, `resource`, `field`, `clock`, `wire`, `selector`, `lie`, `incident`, `trigger`, `rule`, `combine` | Rules evaluate against hand-written calls in tests. |
| 2 | `wire_edit`, `lie_api`, `lie_refusal`, `session`, `call`, `pipeline` | The pipeline runs in tests, with partial refusals and explanations. |
| 3 | `environment`, `backend`, `overlay`, `backend_upstream`, `listener`, `clock_waitable`, `engine` | A proxy that lies. |
| 4 | `host`, `control_api`, `control_server`, `control_client`, `traffic`, `index`, `surface`, `quick_inject`, `definition_api`, `definition_memory`, `definition_conformance`, `selector_conformance`, `rule_conformance`, `surface_conformance`, `environment_conformance`, `workspace`, `ui` | The UI with live traffic, rules, pads and ⌘K. Definitions live in stores in memory. |
| 5 | `journal`, `scenario`, `scenario_conformance`, `workspace_fs`, `recording`, `recording_conformance`, `recording_compression`, `recording_segments`, `recording_segments_conformance`, `recording_segments_fs`, `test`, `testcontainers`, `gmq` | Definitions and scenarios in files, the journal, recordings, undo and redo in the UI, and tests in CI. |
| 6 | `schema`, `schema_registry`, `virtual_log`, `world`, `sim_log`, `sim_group`, `broker`, `world_seed`, `gaslightmq`, `test_clients` | The broker behind a proxy, the facade for library users, and third-party clients that hold both to Kafka. |
| 7 | `sim_acl`, `lie_topology`, `lie_data`, `lie_progress`, `lie_config`, `sim_txn`, and the client of `schema_registry` for a real registry | Simulated ACLs, the remaining lies, transactions, and a client for a real schema registry. |

`control_api` arrives in step 4 with the operations and the messages of that step:
the definitions, the environments, the rules of an environment and its live rules, pads, sessions, the backend and ⌘K.
The operations and messages of scenarios, the journal, recordings and capture join it in step 5, with the crates of their domains.
Its view of the World joins it in step 6, with the broker.

Step 5 also changes what step 4 built, before the new crates build on it:

| Change | In |
|---|---|
| A definition holds [what a person writes](identity.md#what-a-definition-holds): no definition, no `serde` form and no file holds a UUID. The workspace reads its stores at the load. | `resource`, `selector`, `rule`, `surface`, `environment`, `workspace`, `host`, `control_server`, and the examples. |
| Every request says [where it comes from](control-plane.md#where-a-request-comes-from), and a live rule can be created armed. | `control_api`, `control_server`, `control_client`, `host`, `ui`. |
| Whatever a request changes has a [revision](control-plane.md#revisions) from the one counter of the process, and the process has a [run ID](identity.md#run). A change can expect a revision of its run, keep and steps included, and every change answers with the revision it left. | `resource`, `workspace`, `host`, `control_api`, `control_server`, `control_client`, `ui`. |
| A press says the state it wants, and the host counts the holds of a rule. Keep and creating a rule refuse a name that a live rule of another environment has. | `surface`, `host`, `control_api`, `ui`. |
| A client of the control plane that is there is a [presence](control-plane.md#presence), and the holds of a presence end with it. | `surface`, `host`, `control_api`, `control_server`, `control_client`, `ui`. |
| Every call of the host that changes something says [where it comes from](control-plane.md#where-a-request-comes-from), and the host hands out the armed rules of an environment to read alone. | `host`, `control_server`. |
| The UI keeps an [undo history](../domains/control-surfaces.md#undo-and-redo) for each tab. | `ui`. |

The first three come before the crates of step 5 that build on them: the scenarios, the stores of files and the journal.
The source of every call of the host arrives with `journal`, which records it.

The stores of files bring two things with them, in `workspace_fs`, `workspace`, `host` and `control_api`:
the [check before a write](storage.md#the-check-before-a-write), and the [reload](storage.md#reloading) operation.
Nothing in step 5 watches a file.

In step 5, `gmq` runs a proxy in front of a real cluster, as [example 09](../../../examples/09-proxy-in-front-of-real-kafka/README.md) does.
`gmq start --upstream` runs it from its flags, over the files of a workspace or over memory, and its test arms the rule of the example.
Starting the environment of the example by its name, with `gmq start`, comes with that command, and its TLS and SASL with the backend that speaks them.
The stores of files read the definitions of every example: the selectors, presets, rules, scenarios, layouts and environments.
The worlds, templates, schemas and data files of the examples wait for step 6.
The Scenarios view of the UI is in: it lists the scenarios, shows the active one with its steps, activates, steps and deactivates it, and captures what someone plays as a Sequence.
The Journal view is in: it shows what changed in the environment shown, newest first, with the entries of one revision as one change, filters them by surface, kind, subject and cause, and shows the history of a rule. The Recordings view is in: it lists every recording of the process, starts and stops the one of the environment shown, opens any, and queries it with a saved selector, a draft or a filter built on its index. A stopped capture saves as a scenario from a sheet.

`test` and `testcontainers` arrive in step 5.
`testcontainers` needs the binary for its image and the files of a workspace to put into it.
`test` needs neither: its workspace is in memory, unless a test hands it another context.
Until step 6, the instance they start is a proxy in front of a real cluster.
From step 6 on, they start a proxy in front of a broker too.

`sim_acl` is the first crate of step 7, and it comes once step 6 is closed.

- **It comes after the tests that hold the broker to Kafka.**
  Step 6 ends with the tests that send the same requests to a broker and to a real cluster, and compare the answers.
  [What each call needs](../domains/acls.md#what-each-call-needs) is a table of what Kafka does, API by API, and those tests are what holds an implementation to it.
  The ACLs add a real cluster with an authorizer to them, and build nothing of their own for it.
- **It comes before `sim_txn`.**
  Transactions bring calls that ask about a transactional ID, and they arrive onto an authorizer that is there.
  The other way round, every call of `sim_txn` would be opened again for its checks.
- **It is no part of step 6.**
  Step 6 has its result, the broker behind a proxy, and nothing of that result waits for an authorizer.
- **It needs no lie of step 7**, so it waits for none of them.

It changes what step 6 built, in this order:

| Change | In |
|---|---|
| The parts of an ACL binding are value objects, and so is the principal that a client can be. `Glob` and `GlobError` move from `selector` to `kernel`, and `selector` re-exports them, so no crate that names them there changes. "ACLs added", "ACLs removed" and "ACLs replaced" are incidents that hold a set of bindings, whose resources a call may name. | `kernel`, `selector`, `incident`. |
| A World holds bindings and principals and says whether its cluster has an authorizer, a world definition has `acls`, `principals` and the two properties of the authorizer, and a saved world keeps them. | `world`, and `broker`, which says that it applies the three incidents. |
| The authorizer, and the three ACL APIs. The broker advertises them, knows the principal of every connection from its first request, and the answers of the broker itself ask the authorizer: the calls about the cluster and its topics, and their authorized operations, which were constants. | `sim_acl`, `broker`. |
| The log and the groups ask the authorizer, with who the client of each call is. | `sim_log`, `sim_group`, `broker`. |
| A real cluster with an authorizer, and the tests that compare a World with it: the error of every refusal, where it stands, and the authorized operations. | `test_kafka`, and the tests that hold the broker to Kafka. |
| The control plane shows the bindings and the principals of a World, and [what its authorizer answers a client](control-plane.md#access). | `host`, `control_api`, `control_server`, `control_client`. |
| The World view lists bindings, adds, removes and replaces a set of them, and says who is who, and the Clients board says whom the cluster takes a client for and what it denies it. | `ui`. |

The first two changes leave every World as it was: a World without an authorizer checks nothing.
An example of its own shows the result: a producer that loses its right to write in one step, and reads the same from every call, while a consumer on the same machine reads on.
