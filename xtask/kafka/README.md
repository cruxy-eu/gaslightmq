# Kafka's definitions of its protocol

This directory holds a copy of what Kafka defines its protocol with, of the version that the tests of this workspace run a real cluster of.
`cargo xtask kafka-parity` reads it, and holds the codec and the broker to it.

| File | From the source of Kafka | Says |
|---|---|---|
| `4.4.0/message/*.json` | `clients/src/main/resources/common/message/` | The request and the response of every API that a broker answers: their versions, their fields and their tagged fields. Kafka generates its Java code from these files. |
| `4.4.0/ApiKeys.java` | `clients/src/main/java/org/apache/kafka/common/protocol/` | The lowest version of Produce that a broker advertises, which the JSON does not say. |
| `4.4.0/Errors.java` | The same directory. | Every error code, with its name. |
| `4.4.0/SHA256SUMS` | Written when the files are fetched. | The SHA-256 of each file above. |

The files are those of the tag `4.4.0` of <https://github.com/apache/kafka>, unchanged: the check fails for a file whose checksum is not the one in `SHA256SUMS`, and `shasum -a 256 -c SHA256SUMS` in `4.4.0/` says the same.
Kafka is licensed under the Apache License 2.0, and each file carries its notice.

The copy leaves out what no check reads: the messages that only controllers answer, the headers, and the records that Kafka writes into its own logs.

## Another version of Kafka

The directory is named after the version, and the check fails when that is not the version of the image of `gaslightmq_test_kafka`.
To move to another version:

1. Run `just protocol-refresh 4.5.0`, with the new version. It downloads the source of that tag, and replaces this directory's one version with the files of the new one and their checksums.
2. Run `just checks kafka-parity`. It lists what the new version brought: versions that the broker does not advertise yet, fields that the codec does not read, and errors that it does not know.
3. Read the diff of the JSON files in the pull request: it is the change of the protocol.
