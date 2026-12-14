//! Example 07: an exact test case in steps.

use gaslightmq_clock::TimeSpan;
use gaslightmq_control_client::{ControlClient, ControlClientConfiguration};
use gaslightmq_test_clients::Example;

/// The directory of the example.
const SCENARIO_STEP_BY_STEP: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../examples/07-scenario-step-by-step");

/// The environment of the example, the selector of its scenario by its name, and the rule that its second step arms.
const CHECKOUT_TEST: &str = "checkout-test";
const ORDER_FETCHES: &str = "order-fetches";
const REFUSE_WITH_NOT_LEADER: &str = "refuse-with-not-leader";

/// The fetches that the test follows: the hundred of the warm-up, the three that fail, and half of the recovery,
/// while the control plane of the run still answers.
const FETCHES_FOLLOWED: u64 = 150;

/// The fetches that fail: the budget of the second step.
const REFUSALS: usize = 3;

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
async fn exactly_three_fetches_fail_and_the_run_ends_once_the_consumer_fetched_through_its_recovery()
-> anyhow::Result<()> {
    let example = Example::in_directory(SCENARIO_STEP_BY_STEP).open().await?;
    let gmq = example
        .start("gmq run checkout-test --scenario consumer-survives-leader-churn &")
        .await?;
    let mut control = ControlClientConfiguration::new(example.control_plane().into());
    control.follow_timeout = ENDS_WITHIN;
    let checkout = ControlClient::new(control).environment(CHECKOUT_TEST.parse()?);
    let mut fetches = checkout.follow(ORDER_FETCHES).await?;

    let consumer = example.follow("kcat -b localhost:9092 -C -t orders").await?;
    let followed = fetches.wait_for(FETCHES_FOLLOWED).await?;
    let run = gmq.ended(ENDS_WITHIN).await?;

    // The rule has a budget of three firings: three fetches fail, and never four.
    let refused: Vec<usize> = followed
        .iter()
        .enumerate()
        .filter(|(_, fetch)| fetch.explanation().applied(REFUSE_WITH_NOT_LEADER))
        .map(|(position, _)| position)
        .collect();
    assert_eq!(refused.len(), REFUSALS, "{refused:?}");
    // The consumer recovers: it fetches on after the last fetch that failed.
    let last_refused = refused.last().copied().unwrap_or_default();
    assert!(followed.len() > last_refused + 1, "{refused:?}");
    // The run goes through its three steps, and ends by itself after the hundred fetches of the recovery.
    let steps: Vec<&String> = run.lines().iter().filter(|line| line.starts_with(SCENARIO)).collect();
    assert_eq!(steps, STEPS);
    example.ran_every_line()?;
    consumer.stop().await;
    Ok(())
}
