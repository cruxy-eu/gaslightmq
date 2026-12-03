//! A host that is handed a scratch keeps the definitions of the live rules of every environment there, and makes them
//! live rules again, disarmed, when the environment starts.
//!
//! The tests need Docker: an environment runs in front of a real Kafka broker, which each test starts.
//! The scratch of a test keeps the live rules in memory, so a test reads what the host wrote, and hands it to the host
//! of the next start, as the scratch file of a workspace would be.

use std::collections::BTreeMap;
use std::net::{IpAddr, Ipv4Addr};
use std::sync::{Arc, Mutex, PoisonError};

use gaslightmq_clock::TimeSpan;
use gaslightmq_environment::prelude::*;
use gaslightmq_host::prelude::*;
use gaslightmq_journal::prelude::*;
use gaslightmq_kernel::prelude::*;
use gaslightmq_lie::prelude::*;
use gaslightmq_lie_api::prelude::*;
use gaslightmq_rule::prelude::*;
use gaslightmq_selector::prelude::*;
use gaslightmq_test_kafka::KafkaCluster;
use gaslightmq_workspace::prelude::*;

/// The address that the listeners of a test listen on.
const LOCALHOST: IpAddr = IpAddr::V4(Ipv4Addr::LOCALHOST);

/// The run of the first host of a test.
const RUN: RunId = RunId::from_random_bits(0x4be0_643f_1d98_573b_97cd_ca98_a653_47dd);

/// The run of the host that starts again after it.
const NEXT_RUN: RunId = RunId::from_random_bits(0x1f0a_52c7_9be3_4d16_8a70_3c5e_d294_6b08);

/// How long the live rule of the tests holds a Produce.
const HOLD: TimeSpan = TimeSpan::from_millis(20);

/// The live rules of every environment, in memory, which outlive the host that wrote them.
#[derive(Debug, Clone, Default)]
struct Remembered {
    kept: Arc<Mutex<BTreeMap<EnvironmentName, Vec<Rule>>>>,
}

impl Remembered {
    /// The live rules that the scratch keeps for the environment.
    fn rules_of(&self, environment: &EnvironmentName) -> Vec<Rule> {
        let kept = self.kept.lock().unwrap_or_else(PoisonError::into_inner);
        kept.get(environment).cloned().unwrap_or_default()
    }
}

impl Scratch for Remembered {
    fn read(&self, environment: &EnvironmentName) -> impl Future<Output = Result<Vec<Rule>, ScratchReadError>> {
        std::future::ready(Ok(self.rules_of(environment)))
    }

    fn write(
        &self,
        environment: &EnvironmentName,
        rules: &[Rule],
    ) -> impl Future<Output = Result<(), ScratchWriteError>> {
        let mut kept = self.kept.lock().unwrap_or_else(PoisonError::into_inner);
        kept.insert(environment.clone(), rules.to_vec());
        std::future::ready(Ok(()))
    }
}

/// A proxy in front of the cluster of a test, whose every listener takes a free port.
fn staging(cluster: &KafkaCluster) -> anyhow::Result<Environment> {
    let any = ListenAddress::new(LOCALHOST, 0);
    let brokers = BrokerListeners::any_port(LOCALHOST);
    Ok(Environment::new(
        "staging-proxy".parse()?,
        Instances::ProxyInFrontOfCluster {
            proxy: ProxyDefinition::new(Listeners::new(any, brokers, LOCALHOST.into())?),
            upstream: Upstream::new(cluster.brokers()[0].address().to_string().parse()?),
        },
    ))
}

/// "Hold every Produce 20 ms", as ⌘K makes it.
fn hold_produce() -> anyhow::Result<Rule> {
    Ok(Rule::new(
        "hold-produce".parse()?,
        Conditions::from(Condition::is(ApiKey::PRODUCE)),
        TimingLie::new().with_delay(HOLD),
    ))
}

/// "Answer no Fetch", as a pad makes it.
fn quiet_fetch() -> anyhow::Result<Rule> {
    Ok(Rule::new(
        "quiet-fetch".parse()?,
        Conditions::from(Condition::is(ApiKey::FETCH)),
        LieDefinition::Silence,
    ))
}

#[tokio::test]
async fn the_live_rules_outlive_the_process_in_the_scratch_and_come_back_disarmed() -> anyhow::Result<()> {
    let cluster = KafkaCluster::plaintext().start().await?;
    let staging = staging(&cluster)?;
    let scratch = Remembered::default();
    let host = Host::new(
        HostConfiguration::default(),
        MemoryContext::new(),
        Lies::of_every_build(),
        RUN,
    )
    .with_scratch(scratch.clone());
    host.create(staging.clone(), ChangeSurface::Test).await?;
    host.start(EnvironmentConfiguration::new(&staging)?).await?;
    // ⌘K made one live rule armed, and a pad made another one.
    let hold = hold_produce()?;
    let quiet = quiet_fetch()?;
    host.create_live_rule_armed(staging.name(), hold.clone(), ChangeSurface::QuickInject)
        .await?;
    host.create_live_rule(staging.name(), quiet.clone(), ChangeSurface::Pad)
        .await?;

    // The process ends, and its scratch keeps the definitions, without the arming.
    host.stop_all().await;
    assert_eq!(scratch.rules_of(staging.name()), [hold.clone(), quiet.clone()]);

    // It starts again: the live rules are there, and nothing is armed.
    let again = Host::new(
        HostConfiguration::default(),
        MemoryContext::new(),
        Lies::of_every_build(),
        NEXT_RUN,
    )
    .with_scratch(scratch.clone());
    again.create(staging.clone(), ChangeSurface::Test).await?;
    again.start(EnvironmentConfiguration::new(&staging)?).await?;

    let rules: Vec<(Rule, bool, RuleState)> = again
        .rules_of(staging.name())
        .await?
        .into_iter()
        .map(|rule| (rule.rule, rule.live, rule.state))
        .collect();
    assert_eq!(
        rules,
        [(hold, true, RuleState::Disarmed), (quiet, true, RuleState::Disarmed),]
    );
    again.stop_all().await;
    Ok(())
}

#[tokio::test]
async fn a_live_rule_that_is_kept_or_deleted_leaves_the_scratch() -> anyhow::Result<()> {
    let cluster = KafkaCluster::plaintext().start().await?;
    let staging = staging(&cluster)?;
    let scratch = Remembered::default();
    let host = Host::new(
        HostConfiguration::default(),
        MemoryContext::new(),
        Lies::of_every_build(),
        RUN,
    )
    .with_scratch(scratch.clone());
    host.create(staging.clone(), ChangeSurface::Test).await?;
    host.start(EnvironmentConfiguration::new(&staging)?).await?;
    let hold = hold_produce()?;
    let quiet = quiet_fetch()?;
    host.create_live_rule(staging.name(), hold.clone(), ChangeSurface::QuickInject)
        .await?;
    host.create_live_rule(staging.name(), quiet.clone(), ChangeSurface::Pad)
        .await?;

    // Someone keeps the one in the workspace, and deletes the other.
    host.keep(staging.name(), hold.name(), None, ChangeSurface::Ui).await?;
    host.delete_live_rule(staging.name(), quiet.name(), None, ChangeSurface::Ui)?;

    host.stop_all().await;
    assert_eq!(scratch.rules_of(staging.name()), []);
    Ok(())
}

#[tokio::test]
async fn a_live_rule_of_the_scratch_whose_name_the_workspace_took_since_is_left_out() -> anyhow::Result<()> {
    let cluster = KafkaCluster::plaintext().start().await?;
    let staging = staging(&cluster)?;
    let scratch = Remembered::default();
    let hold = hold_produce()?;
    let quiet = quiet_fetch()?;
    // The last process kept both live rules, and someone wrote a rule of the workspace with the name of one since.
    scratch.write(staging.name(), &[hold.clone(), quiet.clone()]).await?;
    let host = Host::new(
        HostConfiguration::default(),
        MemoryContext::new(),
        Lies::of_every_build(),
        RUN,
    )
    .with_scratch(scratch.clone());
    host.create(staging.clone(), ChangeSurface::Test).await?;
    let of_the_workspace = Rule::new(
        hold.name().clone(),
        Conditions::from(Condition::is(ApiKey::METADATA)),
        LieDefinition::Silence,
    );
    host.create(of_the_workspace.clone(), ChangeSurface::Test).await?;

    host.start(EnvironmentConfiguration::new(&staging)?).await?;

    let rules: Vec<(Rule, bool)> = host
        .rules_of(staging.name())
        .await?
        .into_iter()
        .map(|rule| (rule.rule, rule.live))
        .collect();
    assert_eq!(rules, [(of_the_workspace, false), (quiet.clone(), true)]);
    // The scratch keeps what the environment has, and no longer the rule that it left out.
    host.stop_all().await;
    assert_eq!(scratch.rules_of(staging.name()), [quiet]);
    Ok(())
}
