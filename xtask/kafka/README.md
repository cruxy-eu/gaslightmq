# Kafka's definitions of its protocol

This directory holds a copy of what Kafka defines its protocol with, of the version that the tests of this workspace run a real cluster of.
`cargo xtask kafka-parity` reads it, and holds the codec and the broker to it.

| File | From the source of Kafka | Says |
|---|---|---|
| `4.4.0/message/*.json` | `clients/src/main/resources/common/message/` | Every message of the protocol: its versions, its fields and its tagged fields. Kafka generates its Java code from these files. |
| `4.4.0/ApiKeys.java` | `clients/src/main/java/org/apache/kafka/common/protocol/` | The lowest version of Produce that a broker advertises, which the JSON does not say. |
| `4.4.0/Errors.java` | The same directory. | Every error code, with its name. |

The files are those of the tag `4.4.0` of <https://github.com/apache/kafka>, unchanged.
Kafka is licensed under the Apache License 2.0, and each file carries its notice.

## Another version of Kafka

The directory is named after the version, and the check fails when that is not the version of the image of `gaslightmq_test_kafka`.
To move to another version:

1. Download the source of the new tag, and replace this directory's one version with the same files of the new one, under the new name.
2. Run `cargo xtask kafka-parity`. It lists what the new version brought: versions that the broker does not advertise yet, fields that the codec does not read, and errors that it does not know.
3. Read the diff of the JSON files in the pull request: it is the change of the protocol.
