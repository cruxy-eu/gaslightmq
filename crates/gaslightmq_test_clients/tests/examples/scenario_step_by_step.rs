//! Example 07: an exact test case in steps.

use gaslightmq_clock::TimeSpan;
use gaslightmq_test_clients::Example;

/// The directory of the example.
const SCENARIO_STEP_BY_STEP: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../examples/07-scenario-step-by-step");

/// What `gmq run` prints for the scenario: each step as it starts, and its end.
const STEPS: [&str; 4] = [
    "scenario \"consumer-survives-leader-churn\" active, at step \"warm-up\"",
    "scenario \"consumer-survives-leader-churn\" active, at step \"leader-churn\"",
    "scenario \"consumer-survives-leader-churn\" active, at step \"recovery\"",
    "scenario \"consumer-survives-leader-churn\" ended",
];

/// How every line of `gmq run` about its scenario starts.
const SCENARIO: &str = "scenario ";

/// How long the consumer gets to fetch through the three steps: two hundred fetches, and three that fail.
const ENDS_WITHIN: TimeSpan = TimeSpan::from_secs(120);

#[tokio::test]
async fn the_run_goes_through_its_three_steps_while_the_consumer_reads_and_then_exits() -> anyhow::Result<()> {
    let example = Example::in_directory(SCENARIO_STEP_BY_STEP).open().await?;
    let gmq = example
        .start("gmq run checkout-test --scenario consumer-survives-leader-churn &")
        .await?;

    let consumer = example.follow("kcat -b localhost:9092 -C -t orders")?;
    let run = gmq.ended(ENDS_WITHIN).await?;

    // The recovery ends after a hundred fetches that pass, so the consumer read on after the three that failed.
    let steps: Vec<&String> = run.lines().iter().filter(|line| line.starts_with(SCENARIO)).collect();
    assert_eq!(steps, STEPS);
    assert!(consumer.count() > 0);
    consumer.stop().await;
    Ok(())
}
