//! `gmq start` and `gmq run` in front of a broker: the binary in a process of its own, with a real client in front
//! of its proxy.
//!
//! The broker is in the process of `gmq`, so the tests need no Docker.
//! The clients are those of `gaslightmq_kafka_client_native`, which know the bootstrap address of the proxy and
//! nothing else.
//! Each test reads what `gmq` prints: what stands behind its proxy, where it listens, and `ready` once it accepts
//! connections. Every listener takes a free port of `127.0.0.1`.

use std::net::SocketAddr;
use std::path::Path;
use std::process::Stdio;
use std::time::Duration;

use anyhow::Context;
use gaslightmq_kafka_client_api::ClientError;
use gaslightmq_kafka_client_native::{KafkaConsumer, KafkaProducer, ProducerConfiguration};
use gaslightmq_wire::{Offset, Partition, Record, ResponseError};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::Command;

/// The binary under test.
const GMQ: &str = env!("CARGO_BIN_EXE_gmq");

/// Example 02: a world whose topic `orders` holds a hundred million orders that the broker makes up.
const EXAMPLE_02: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../examples/02-virtual-records");

/// Example 06: a world whose topic `orders` holds Avro records, with the schema of `schemas/order.avsc`.
const EXAMPLE_06: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../examples/06-avro-and-schema-registry"
);

/// The files of example 06 that its world is made of, each by its path below the workspace.
const WORLD_OF_EXAMPLE_06: [&str; 2] = ["worlds/orders-world.yaml", "schemas/order.avsc"];

/// The name that the files of both examples give their world, and its topic of made-up orders.
const ORDERS_WORLD: &str = "orders-world";
const ORDERS: &str = "orders";

/// The key of the first order of `orders/0`. The world of example 02 gives its topic the key `order-{{seq}}`, and
/// the first record of a partition has the sequence number 0.
const FIRST_ORDER_KEY: &[u8] = b"order-0";

/// The subjects of the world of example 06: the values of its one topic have a schema.
const ORDER_SUBJECTS: &str = r#"["orders-value"]"#;

/// The saved environment of the tests: a proxy in front of a broker, on free ports.
const ORDERS_SIM: &str = "orders-sim";

/// A second saved environment with a broker, for a start of two.
const PAYMENTS_SIM: &str = "payments-sim";

/// A topic that no World of a test has until a client names it.
const PAYMENTS: &str = "payments";

/// The rule of the scenario: the broker writes the record, and the client is told that the Produce timed out.
const LOSE_ACKNOWLEDGEMENTS: &str = "\
- name: lose-order-acknowledgements
  selector:
    api: Produce
  action:
    lie: refusal
    error: REQUEST_TIMED_OUT
    stage: after
";

/// A Sequence of one step, which ends once its rule fired once.
const LOST_ORDERS: &str = "\
name: lost-orders
mode: sequence
seed: 7
steps:
  - name: lose-one
    arm: [lose-order-acknowledgements]
    until: { firings: 1, rule: lose-order-acknowledgements }
";

/// How long `gmq run` takes at most to end once its scenario ended.
const ENDS_WITHIN: Duration = Duration::from_secs(30);

/// The file of a saved environment of that name: a proxy on free ports in front of a broker, which is `broker`,
/// such as `{}` for the empty World, with `more` after it.
fn environment_with_a_broker(name: &str, broker: &str, more: &str) -> String {
    format!(
        "name: {name}\n\
         broker: {broker}\n\
         {more}\
         proxy:\n  listen:\n    bootstrap: 127.0.0.1:0\n    brokers: 127.0.0.1:0\n    advertise: 127.0.0.1\n"
    )
}

/// When the payments of these tests were settled, in milliseconds since 1970.
/// A record with a timestamp of its own reads back as it was written.
const SETTLED_AT: i64 = 1_700_000_000_000;

/// Every line that `gmq` printed up to `ready`, which it prints last.
///
/// # Errors
///
/// What `gmq` wrote on its standard error, when it ended before it was ready.
async fn until_ready(
    gmq: &mut tokio::process::Child,
    lines: &mut tokio::io::Lines<BufReader<tokio::process::ChildStdout>>,
) -> anyhow::Result<Vec<String>> {
    let mut printed = Vec::new();
    while let Some(line) = lines.next_line().await? {
        let ready = line.starts_with("ready");
        printed.push(line);
        if ready {
            return Ok(printed);
        }
    }
    let mut why = String::new();
    if let Some(mut stderr) = gmq.stderr.take() {
        tokio::io::AsyncReadExt::read_to_string(&mut stderr, &mut why).await?;
    }
    anyhow::bail!("gmq ended before it was ready, after {printed:?}: {why}")
}

#[tokio::test]
async fn a_start_in_front_of_a_broker_without_a_world_takes_the_topic_that_a_client_names() -> anyhow::Result<()> {
    // The directory that someone starts the command in, which is no workspace.
    let anywhere = tempfile::tempdir()?;
    let mut gmq = Command::new(GMQ)
        .args(["start", "--simulated"])
        .args(["--listen", "127.0.0.1:0", "--brokers", "127.0.0.1:0"])
        .args(["--advertise", "127.0.0.1", "--control-listen", "127.0.0.1:0"])
        .current_dir(anywhere.path())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()?;
    let mut lines = BufReader::new(gmq.stdout.take().context("the output of gmq")?).lines();
    let printed = until_ready(&mut gmq, &mut lines).await?;

    // The environment has no file, so it is called `broker`, and its broker starts from the empty World: one node.
    assert_eq!(
        printed[1..3],
        [
            "no workspace: every definition and every recording lives in memory",
            "environment \"broker\" in front of a broker of the empty World",
        ],
        "{printed:?}"
    );
    let brokers: Vec<&String> = printed.iter().filter(|line| line.starts_with("broker ")).collect();
    assert_eq!(brokers.len(), 1, "{printed:?}");
    assert!(brokers[0].starts_with("broker 1 on 127.0.0.1:"), "{printed:?}");
    let bootstrap = printed
        .iter()
        .find_map(|line| line.strip_prefix("bootstrap on "))
        .context("gmq printed where the proxy listens")?
        .parse::<SocketAddr>()?;
    let payment = Record::new("settled").with_key("p-1").with_timestamp(SETTLED_AT);

    // The producer names a topic that is not there, and the broker creates it as a broker of Kafka does.
    let written = KafkaProducer::from(bootstrap)
        .send(PAYMENTS, Partition::new(0), std::slice::from_ref(&payment))
        .await;
    let read = KafkaConsumer::from(bootstrap)
        .fetch(PAYMENTS, Partition::new(0), Offset::new(0))
        .await?;

    assert_eq!(written, Ok(Offset::new(0)));
    assert_eq!(read, [payment.with_offset(Offset::new(0))]);
    gmq.kill().await?;
    // A start that names nothing of a workspace writes nothing where someone starts it.
    assert_eq!(std::fs::read_dir(anywhere.path())?.count(), 0);
    Ok(())
}

#[tokio::test]
async fn a_broker_of_the_world_that_the_flags_name_makes_up_the_records_that_a_client_fetches() -> anyhow::Result<()> {
    // The broker reads the world of example 02 and the template that it names, and the process never writes them.
    let mut gmq = Command::new(GMQ)
        .args(["start", "--simulated", "--world", ORDERS_WORLD])
        .args(["--listen", "127.0.0.1:0", "--brokers", "127.0.0.1:0"])
        .args(["--advertise", "127.0.0.1", "--control-listen", "127.0.0.1:0"])
        .args(["--workspace", EXAMPLE_02, "--read-only"])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()?;
    let mut lines = BufReader::new(gmq.stdout.take().context("the output of gmq")?).lines();
    let printed = until_ready(&mut gmq, &mut lines).await?;

    // The environment is called `broker`, and never takes the name of its world.
    assert!(
        printed.contains(&format!(
            "environment \"broker\" in front of a broker of the world {ORDERS_WORLD:?}"
        )),
        "{printed:?}"
    );
    let bootstrap = printed
        .iter()
        .find_map(|line| line.strip_prefix("bootstrap on "))
        .context("gmq printed where the proxy listens")?
        .parse::<SocketAddr>()?;

    // Nobody produced an order: the broker makes each one up when a consumer asks for it.
    let made_up = KafkaConsumer::from(bootstrap)
        .fetch(ORDERS, Partition::new(0), Offset::new(0))
        .await?;

    let first = made_up
        .first()
        .context("orders/0 holds records when the World starts")?;
    assert_eq!(first.offset, Some(Offset::new(0)));
    assert_eq!(first.key.as_deref(), Some(FIRST_ORDER_KEY));
    gmq.kill().await?;
    Ok(())
}

#[tokio::test]
async fn the_built_in_registry_answers_where_the_flag_says() -> anyhow::Result<()> {
    let mut gmq = Command::new(GMQ)
        .args(["start", "--simulated", "--world", ORDERS_WORLD])
        .args(["--schema-registry-listen", "127.0.0.1:0"])
        .args(["--listen", "127.0.0.1:0", "--brokers", "127.0.0.1:0"])
        .args(["--advertise", "127.0.0.1", "--no-control"])
        .args(["--workspace", EXAMPLE_06, "--read-only"])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()?;
    let mut lines = BufReader::new(gmq.stdout.take().context("the output of gmq")?).lines();
    let printed = until_ready(&mut gmq, &mut lines).await?;
    // The registry listens on a free port, and the start says which.
    let registry = printed
        .iter()
        .find_map(|line| line.strip_prefix("schema registry on "))
        .context("gmq printed where the schema registry listens")?;

    let subjects = reqwest::get(format!("{registry}/subjects")).await?.text().await?;

    assert_eq!(subjects, ORDER_SUBJECTS);
    gmq.kill().await?;
    Ok(())
}

#[tokio::test]
async fn a_saved_environment_with_a_broker_starts_by_its_name_and_says_where_it_listens() -> anyhow::Result<()> {
    // A workspace of its own, with the world of example 06, and an environment whose listeners take free ports.
    let workspace = tempfile::tempdir()?;
    let directory = workspace.path();
    for directories in ["environments", "worlds", "schemas"] {
        std::fs::create_dir(directory.join(directories))?;
    }
    for file in WORLD_OF_EXAMPLE_06 {
        std::fs::copy(Path::new(EXAMPLE_06).join(file), directory.join(file))?;
    }
    std::fs::write(
        directory.join(format!("environments/{ORDERS_SIM}.yaml")),
        environment_with_a_broker(
            ORDERS_SIM,
            &format!("{{ world: {ORDERS_WORLD} }}"),
            "schema_registry:\n  listen: 127.0.0.1:0\n",
        ),
    )?;

    let mut gmq = Command::new(GMQ)
        .args(["start", ORDERS_SIM, "--control-listen", "127.0.0.1:0"])
        .current_dir(directory)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()?;
    let mut lines = BufReader::new(gmq.stdout.take().context("the output of gmq")?).lines();
    let printed = until_ready(&mut gmq, &mut lines).await?;

    // The environment, then every endpoint of its proxy, one for each node of the World, then its registry.
    let of_the_environment: Vec<&str> = printed[3..7]
        .iter()
        .map(|line| line.split_once(" on ").map_or(line.as_str(), |(what, _)| what))
        .collect();
    assert_eq!(
        of_the_environment,
        [
            "environment \"orders-sim\" in front of a broker of the world \"orders-world\"",
            "bootstrap",
            "broker 1",
            "schema registry",
        ],
        "{printed:?}"
    );
    let bootstrap = printed
        .iter()
        .find_map(|line| line.strip_prefix("bootstrap on "))
        .context("gmq printed where the proxy listens")?
        .parse::<SocketAddr>()?;
    let registry = printed
        .iter()
        .find_map(|line| line.strip_prefix("schema registry on "))
        .context("gmq printed where the schema registry listens")?;

    let made_up = KafkaConsumer::from(bootstrap)
        .fetch(ORDERS, Partition::new(0), Offset::new(0))
        .await?;
    let subjects = reqwest::get(format!("{registry}/subjects")).await?.text().await?;

    let first = made_up
        .first()
        .context("orders/0 holds records when the World starts")?;
    assert_eq!(first.offset, Some(Offset::new(0)));
    assert_eq!(subjects, ORDER_SUBJECTS);
    gmq.kill().await?;
    Ok(())
}

#[tokio::test]
async fn a_run_in_front_of_a_broker_ends_once_the_last_step_of_its_sequence_ended() -> anyhow::Result<()> {
    let workspace = tempfile::tempdir()?;
    let directory = workspace.path();
    for directories in ["environments", "rules", "scenarios"] {
        std::fs::create_dir(directory.join(directories))?;
    }
    // `broker: {}`: the environment names no world, and its broker starts from the empty World.
    std::fs::write(
        directory.join(format!("environments/{ORDERS_SIM}.yaml")),
        environment_with_a_broker(ORDERS_SIM, "{}", ""),
    )?;
    std::fs::write(directory.join("rules/orders.yaml"), LOSE_ACKNOWLEDGEMENTS)?;
    std::fs::write(directory.join("scenarios/lost-orders.yaml"), LOST_ORDERS)?;

    let mut gmq = Command::new(GMQ)
        .args(["run", ORDERS_SIM, "--scenario", "lost-orders", "--no-control"])
        .arg("--workspace")
        .arg(directory)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()?;
    let mut lines = BufReader::new(gmq.stdout.take().context("the output of gmq")?).lines();
    let printed = until_ready(&mut gmq, &mut lines).await?;
    assert!(
        printed.contains(&format!(
            "environment {ORDERS_SIM:?} in front of a broker of the empty World"
        )),
        "{printed:?}"
    );
    assert!(
        printed.contains(&"scenario \"lost-orders\" active, at step \"lose-one\"".to_owned()),
        "{printed:?}"
    );
    let bootstrap = printed
        .iter()
        .find_map(|line| line.strip_prefix("bootstrap on "))
        .context("gmq printed where the proxy listens")?
        .parse::<SocketAddr>()?;

    // The one Produce of the client takes the one firing of the step, and the scenario ends with it.
    let mut producer = ProducerConfiguration::new(bootstrap);
    producer.retries = 0;
    let written = KafkaProducer::new(producer)
        .send(PAYMENTS, Partition::new(0), &[Record::new("settled")])
        .await;
    let ended = tokio::time::timeout(ENDS_WITHIN, gmq.wait()).await??;

    assert_eq!(
        written,
        Err(ClientError::Refused {
            error: ResponseError::RequestTimedOut
        })
    );
    assert!(ended.success());
    let mut after = Vec::new();
    while let Some(line) = lines.next_line().await? {
        after.push(line);
    }
    assert_eq!(after, ["scenario \"lost-orders\" ended"]);
    Ok(())
}

#[tokio::test]
async fn a_world_without_simulated_is_refused_and_the_error_says_what_to_add() -> anyhow::Result<()> {
    let refused = Command::new(GMQ)
        .args(["start", "--world", ORDERS_WORLD])
        .args(["--workspace", EXAMPLE_02, "--read-only"])
        .output()
        .await?;

    assert!(!refused.status.success());
    assert_eq!(refused.stdout, b"");
    let why = String::from_utf8(refused.stderr)?;
    assert!(
        why.starts_with("error: the following required arguments were not provided:\n  --simulated\n"),
        "{why}"
    );
    Ok(())
}

#[tokio::test]
async fn what_stands_behind_the_proxy_is_refused_next_to_the_name_of_a_saved_environment() -> anyhow::Result<()> {
    for behind in [
        &["--simulated"][..],
        &["--simulated", "--world", ORDERS_WORLD],
        &["--upstream", "kafka:9092"],
    ] {
        let refused = Command::new(GMQ)
            .args(["start", "checkout-test"])
            .args(behind)
            .args(["--workspace", EXAMPLE_06, "--read-only"])
            .output()
            .await?;

        assert!(!refused.status.success(), "{behind:?}");
        assert_eq!(refused.stdout, b"", "{behind:?}");
        let why = String::from_utf8(refused.stderr)?;
        // The error names the name and the flag that do not go together.
        assert!(
            why.starts_with("error: the argument '[ENVIRONMENT]...' cannot be used with") && why.contains(behind[0]),
            "{behind:?}: {why}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn a_name_is_a_saved_environment_also_when_a_world_has_it() -> anyhow::Result<()> {
    let refused = Command::new(GMQ)
        .args(["start", ORDERS_WORLD])
        .args(["--workspace", EXAMPLE_02, "--read-only"])
        .output()
        .await?;

    assert!(!refused.status.success());
    assert_eq!(
        String::from_utf8(refused.stderr)?,
        format!("the workspace has no environment named {ORDERS_WORLD:?}\n")
    );
    Ok(())
}

#[tokio::test]
async fn a_broker_does_not_start_from_a_world_that_the_workspace_does_not_have() -> anyhow::Result<()> {
    let refused = Command::new(GMQ)
        .args(["start", "--simulated", "--world", "payments-world"])
        .args(["--listen", "127.0.0.1:0", "--brokers", "127.0.0.1:0", "--no-control"])
        .args(["--workspace", EXAMPLE_02, "--read-only"])
        .output()
        .await?;

    assert!(!refused.status.success());
    assert_eq!(refused.stdout, b"");
    assert_eq!(
        String::from_utf8(refused.stderr)?,
        "environment \"broker\" did not start: the workspace has no world \"payments-world\"\n"
    );
    Ok(())
}

#[tokio::test]
async fn the_clock_of_one_environment_is_refused_on_a_start_of_several() -> anyhow::Result<()> {
    let workspace = tempfile::tempdir()?;
    let directory = workspace.path();
    std::fs::create_dir(directory.join("environments"))?;
    for name in [ORDERS_SIM, PAYMENTS_SIM] {
        std::fs::write(
            directory.join(format!("environments/{name}.yaml")),
            environment_with_a_broker(name, "{}", ""),
        )?;
    }

    let refused = Command::new(GMQ)
        .args(["start", ORDERS_SIM, PAYMENTS_SIM, "--clock", "60", "--no-control"])
        .arg("--workspace")
        .arg(directory)
        .output()
        .await?;

    assert!(!refused.status.success());
    assert_eq!(refused.stdout, b"");
    assert_eq!(
        String::from_utf8(refused.stderr)?,
        format!("--clock sets something of one environment, and the start has 2: {ORDERS_SIM:?}, {PAYMENTS_SIM:?}\n")
    );
    Ok(())
}
