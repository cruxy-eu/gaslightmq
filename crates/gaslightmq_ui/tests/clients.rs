//! The board of the Clients view: one column per scope from the rules and the clients of an environment, a drop that
//! changes the scope of a rule, its undo, and when the tab lists the clients again.
//!
//! What the control plane lists and answers is a plain value. No browser and no server take part.

#![expect(
    clippy::unwrap_used,
    reason = "a panic is how a test fails, also in a helper outside a `#[test]` function"
)]

use std::collections::BTreeMap;
use std::num::NonZeroUsize;

use gaslightmq_control_api::clock::Instant;
use gaslightmq_control_api::environment::EnvironmentName;
use gaslightmq_control_api::field::{ClientSoftware, ConnectionNumber, Endpoint};
use gaslightmq_control_api::kernel::{ApiKey, ClientId};
use gaslightmq_control_api::prelude::*;
use gaslightmq_control_api::rule::{PresetName, Rule, RuleState};
use gaslightmq_control_api::selector::{Scope, SelectorName};
use gaslightmq_ui::clients::{ClientBoard, ClientList, ScopeColumn};
use gaslightmq_ui::history::{Change, History, Step};
use gaslightmq_ui::rules::{RuleCommand, RuleOperation, operation};
use gaslightmq_ui::{Live, UiConfiguration};

/// The environment that the board shows.
const ENVIRONMENT: &str = "orders-sim";

/// Another environment, which the tab shows next.
const OTHER_ENVIRONMENT: &str = "payments-sim";

/// The client that produces the orders.
const ORDER_INGEST: &str = "order-ingest";

/// The client that consumes them.
const BILLING: &str = "billing";

/// The host that order-ingest connects from.
const INGEST_HOST: &str = "10.0.4.27";

/// A second host that order-ingest connects from too.
const SECOND_INGEST_HOST: &str = "10.0.4.28";

/// The host that billing connects from.
const BILLING_HOST: &str = "10.0.4.31";

/// The first connection of order-ingest, to the bootstrap endpoint.
const INGEST_BOOTSTRAP: ConnectionNumber = ConnectionNumber::new(7);

/// The second connection of order-ingest, to broker 1.
const INGEST_TO_BROKER: ConnectionNumber = ConnectionNumber::new(9);

/// The connection of billing.
const BILLING_CONNECTION: ConnectionNumber = ConnectionNumber::new(12);

/// A rule for every client.
const SLOW_EVERYONE: &str = "slow-everyone";

/// A rule for order-ingest.
const SLOW_INGEST: &str = "slow-ingest";

/// A rule for billing.
const SLOW_BILLING: &str = "slow-billing";

/// A rule for one connection.
const SLOW_CONNECTION: &str = "slow-connection";

/// A rule for order-ingest on one host.
const SLOW_INGEST_HOST: &str = "slow-ingest-host";

/// The port that order-ingest connects from.
const INGEST_PORT: u16 = 52114;

/// The broker that the second connection of order-ingest goes to.
const BROKER: &str = "broker 1";

/// The run of the process, as its snapshot names it.
const RUN: &str = "4be0643f1d98573b97cdca98a65347dd";

/// The revision that the control plane told beside each rule.
const SHOWN: Revision = Revision::new(7);

/// The revision that the update of a drop left.
const LEFT_BY_THE_DROP: Revision = Revision::new(8);

/// The rule `name` of the specs' selector `order-producers` and preset `delay-1s`, with `scope`.
fn rule(name: &str, scope: Scope) -> Rule {
    Rule::new(
        name.parse().unwrap(),
        "order-producers".parse::<SelectorName>().unwrap(),
        "delay-1s".parse::<PresetName>().unwrap(),
    )
    .scoped(scope)
}

/// `rule` as the environment holds it: armed, with the revision that the tab shows.
fn armed(rule: Rule, live: bool) -> RuleStatus {
    RuleStatus {
        rule,
        live,
        state: RuleState::Armed,
        revision: SHOWN,
    }
}

/// The scope of the client `id` alone.
fn client_scope(id: &str) -> Scope {
    Scope::client(ClientId::new(id).unwrap())
}

/// The client `id` on `host`, with its open connections, as `list-clients` answers it.
fn client(id: &str, host: &str, connections: &[ConnectionNumber]) -> ClientStatus {
    ClientStatus {
        client: Some(ClientId::new(id).unwrap()),
        host: host.parse().unwrap(),
        software: None,
        group: Vec::new(),
        member: Vec::new(),
        instance: Vec::new(),
        transactional_id: Vec::new(),
        connections: connections.to_vec(),
        calls: BTreeMap::new(),
        topics: Vec::new(),
    }
}

#[test]
fn the_board_has_a_column_for_all_clients_and_one_for_each_client_id() {
    let everyone = armed(rule(SLOW_EVERYONE, Scope::all()), false);
    let slow_ingest = armed(rule(SLOW_INGEST, client_scope(ORDER_INGEST)), true);
    let clients = [
        client(ORDER_INGEST, INGEST_HOST, &[INGEST_BOOTSTRAP, INGEST_TO_BROKER]),
        client(BILLING, BILLING_HOST, &[BILLING_CONNECTION]),
    ];

    let board = ClientBoard::new(&[everyone.clone(), slow_ingest.clone()], &clients);

    let scopes: Vec<&Scope> = board.columns().iter().map(ScopeColumn::scope).collect();
    assert_eq!(
        scopes,
        [&Scope::all(), &client_scope(BILLING), &client_scope(ORDER_INGEST)],
        "All clients first, then each client in the order of its ID"
    );
    let ingest = board.column(&client_scope(ORDER_INGEST)).unwrap();
    assert_eq!(board.column(&Scope::all()).unwrap().rules(), [everyone]);
    assert_eq!(
        board.column(&client_scope(BILLING)).unwrap().rules(),
        [],
        "billing has no rule of its own"
    );
    assert_eq!(ingest.rules(), [slow_ingest]);
    assert_eq!(ingest.connections(), [INGEST_BOOTSTRAP, INGEST_TO_BROKER]);
}

#[test]
fn a_rule_with_another_scope_stands_on_no_column_and_the_rules_view_has_it() {
    let one_connection = armed(rule(SLOW_CONNECTION, Scope::connection(INGEST_BOOTSTRAP)), true);
    let clients = [client(ORDER_INGEST, INGEST_HOST, &[INGEST_BOOTSTRAP])];

    let board = ClientBoard::new(std::slice::from_ref(&one_connection), &clients);

    assert!(board.columns().iter().all(|column| column.rules().is_empty()));
    assert_eq!(board.elsewhere(), [one_connection]);
}

#[test]
fn a_client_that_left_keeps_its_column_while_a_rule_has_its_scope() {
    let slow_billing = armed(rule(SLOW_BILLING, client_scope(BILLING)), true);

    // The environment no longer holds billing: the list names only order-ingest.
    let board = ClientBoard::new(
        std::slice::from_ref(&slow_billing),
        &[client(ORDER_INGEST, INGEST_HOST, &[INGEST_BOOTSTRAP])],
    );

    let billing = board.column(&client_scope(BILLING)).unwrap();
    assert_eq!(billing.rules(), [slow_billing]);
    assert_eq!(billing.connections(), [], "the column shows no connection");
}

#[test]
fn a_client_on_two_hosts_is_one_column_with_the_calls_of_both_the_most_called_first() {
    const PRODUCED_ON_THE_FIRST: u64 = 1204;
    const PRODUCED_ON_THE_SECOND: u64 = 96;
    const METADATA_ON_EACH: u64 = 14;
    let mut first = client(ORDER_INGEST, INGEST_HOST, &[INGEST_BOOTSTRAP]);
    first.software = Some(ClientSoftware::new("apache-kafka-java", "3.8.0").unwrap());
    first.calls = BTreeMap::from([
        (ApiKey::PRODUCE, PRODUCED_ON_THE_FIRST),
        (ApiKey::METADATA, METADATA_ON_EACH),
    ]);
    first.topics = vec!["orders.us".parse().unwrap()];
    let mut second = client(ORDER_INGEST, SECOND_INGEST_HOST, &[INGEST_TO_BROKER]);
    second.calls = BTreeMap::from([
        (ApiKey::PRODUCE, PRODUCED_ON_THE_SECOND),
        (ApiKey::METADATA, METADATA_ON_EACH),
    ]);
    second.topics = vec!["orders.eu".parse().unwrap(), "orders.us".parse().unwrap()];

    let board = ClientBoard::new(&[], &[first, second]);

    let ingest = board.column(&client_scope(ORDER_INGEST)).unwrap();
    assert_eq!(board.columns().len(), 2, "All clients, and order-ingest once");
    assert_eq!(ingest.hosts().len(), 2);
    assert_eq!(
        ingest.calls(),
        [
            (ApiKey::PRODUCE, PRODUCED_ON_THE_FIRST + PRODUCED_ON_THE_SECOND),
            (ApiKey::METADATA, 2 * METADATA_ON_EACH),
        ]
    );
    let topics: Vec<String> = ingest.topics().iter().map(ToString::to_string).collect();
    assert_eq!(topics, ["orders.eu", "orders.us"]);
    assert_eq!(ingest.software().len(), 1);
}

#[test]
fn a_drop_on_another_column_updates_the_scope_of_the_rule_where_the_rule_lives() {
    let environment: EnvironmentName = ENVIRONMENT.parse().unwrap();
    let slow_ingest = armed(rule(SLOW_INGEST, client_scope(ORDER_INGEST)), true);
    let slow_everyone = armed(rule(SLOW_EVERYONE, Scope::all()), false);
    let clients = [
        client(ORDER_INGEST, INGEST_HOST, &[INGEST_BOOTSTRAP]),
        client(BILLING, BILLING_HOST, &[BILLING_CONNECTION]),
    ];
    let board = ClientBoard::new(&[slow_ingest.clone(), slow_everyone.clone()], &clients);
    let billing = board.column(&client_scope(BILLING)).unwrap();
    let all = board.column(&Scope::all()).unwrap();

    // A live rule changes in its environment.
    assert_eq!(
        billing.rescope(&environment, &slow_ingest),
        Some(RuleOperation::UpdateLive(UpdateLiveRule {
            environment: environment.clone(),
            rule: rule(SLOW_INGEST, client_scope(BILLING)),
            expects: None,
        }))
    );
    // A drop on All clients leaves the rule without a scope.
    assert_eq!(
        all.rescope(&environment, &slow_ingest),
        Some(RuleOperation::UpdateLive(UpdateLiveRule {
            environment: environment.clone(),
            rule: rule(SLOW_INGEST, Scope::all()),
            expects: None,
        }))
    );
    // A rule of the workspace changes in the workspace.
    assert_eq!(
        billing.rescope(&environment, &slow_everyone),
        Some(RuleOperation::UpdateWorkspace(UpdateDefinition {
            expects: None,
            definition: rule(SLOW_EVERYONE, client_scope(BILLING)),
        }))
    );
}

#[test]
fn a_drop_on_the_column_the_rule_stands_in_sends_nothing() {
    let environment: EnvironmentName = ENVIRONMENT.parse().unwrap();
    let slow_ingest = armed(rule(SLOW_INGEST, client_scope(ORDER_INGEST)), true);
    let board = ClientBoard::new(std::slice::from_ref(&slow_ingest), &[]);

    let ingest = board.column(&client_scope(ORDER_INGEST)).unwrap();

    assert_eq!(ingest.rescope(&environment, &slow_ingest), None);
}

#[test]
fn the_undo_of_a_drop_sets_the_scope_of_the_rule_back() {
    let environment: EnvironmentName = ENVIRONMENT.parse().unwrap();
    let run: RunId = RUN.parse().unwrap();
    let slow_ingest = armed(rule(SLOW_INGEST, client_scope(ORDER_INGEST)), true);
    let board = ClientBoard::new(
        std::slice::from_ref(&slow_ingest),
        &[client(BILLING, BILLING_HOST, &[BILLING_CONNECTION])],
    );
    let mut history = History::new(NonZeroUsize::new(100).unwrap());
    history.apply(&StreamMessage::Snapshot(ProcessState {
        run,
        definitions: Definitions::default(),
        workspace: WorkspaceStatus::default(),
        environments: Vec::new(),
    }));

    // The view sends the drop expecting the revision it shows, and the control plane applies it.
    let Some(RuleOperation::UpdateLive(update)) = board
        .column(&client_scope(BILLING))
        .unwrap()
        .rescope(&environment, &slow_ingest)
        .map(|operation| operation.expecting(Some(Expects { run, revision: SHOWN })))
    else {
        panic!("a drop of a live rule updates the live rule");
    };
    history.record(Step::updated_live(
        update,
        slow_ingest.rule.clone(),
        Revised {
            revision: LEFT_BY_THE_DROP,
        },
    ));

    // ⌘Z sets the rule back to the scope of order-ingest, expecting what the drop left.
    let back = UpdateLiveRule {
        environment,
        rule: rule(SLOW_INGEST, client_scope(ORDER_INGEST)),
        expects: Some(Expects {
            run,
            revision: LEFT_BY_THE_DROP,
        }),
    };
    assert_eq!(history.undo(), Some(Change::UpdateLiveRule(back)));
}

#[test]
fn a_session_that_opens_is_identified_or_closes_and_every_stats_list_the_clients_again() {
    let environment: EnvironmentName = ENVIRONMENT.parse().unwrap();
    let connection = INGEST_BOOTSTRAP;
    let makes_the_list_old = [
        StreamMessage::SessionOpened {
            environment: environment.clone(),
            session: SessionStatus {
                connection,
                address: format!("{INGEST_HOST}:{INGEST_PORT}").parse().unwrap(),
                endpoint: "bootstrap".parse().unwrap(),
                opened: Instant::ZERO,
                identity: None,
            },
        },
        StreamMessage::SessionIdentified {
            environment: environment.clone(),
            connection,
            identity: SessionIdentity {
                client: Some(ClientId::new(ORDER_INGEST).unwrap()),
                software: None,
            },
        },
        StreamMessage::SessionClosed {
            environment: environment.clone(),
            connection,
            by: SessionCloser::Client,
        },
        StreamMessage::Stats {
            environment: environment.clone(),
            stats: Stats::default(),
        },
    ];

    for message in makes_the_list_old {
        let mut clients = ClientList::default();
        clients.to_list(&environment).unwrap();
        clients.listed(&environment, Vec::new());
        assert!(!clients.wants_listing(&environment));

        clients.apply(&message);

        assert_eq!(
            clients.to_list(&environment),
            Some(ListClients {
                environment: environment.clone()
            }),
            "{message:?} makes the list old"
        );
    }
}

#[test]
fn the_stats_of_another_environment_leave_the_list_as_it_is() {
    let environment: EnvironmentName = ENVIRONMENT.parse().unwrap();
    let mut clients = ClientList::default();
    clients.to_list(&environment).unwrap();
    clients.listed(&environment, Vec::new());

    clients.apply(&StreamMessage::Stats {
        environment: OTHER_ENVIRONMENT.parse().unwrap(),
        stats: Stats::default(),
    });

    assert_eq!(clients.to_list(&environment), None);
}

#[test]
fn a_session_that_comes_while_the_list_is_out_lists_again_after_the_answer() {
    let environment: EnvironmentName = ENVIRONMENT.parse().unwrap();
    let mut clients = ClientList::default();
    clients.to_list(&environment).unwrap();

    clients.apply(&StreamMessage::SessionClosed {
        environment: environment.clone(),
        connection: INGEST_BOOTSTRAP,
        by: SessionCloser::Client,
    });
    clients.listed(
        &environment,
        vec![client(ORDER_INGEST, INGEST_HOST, &[INGEST_BOOTSTRAP])],
    );

    assert!(
        clients.wants_listing(&environment),
        "the answer may miss the session that closed"
    );
    assert_eq!(
        clients.clients(&environment).len(),
        1,
        "it shows what it listed until then"
    );
}

#[test]
fn another_environment_lists_its_own_clients_and_a_late_answer_of_the_first_changes_nothing() {
    let orders: EnvironmentName = ENVIRONMENT.parse().unwrap();
    let payments: EnvironmentName = OTHER_ENVIRONMENT.parse().unwrap();
    let mut clients = ClientList::default();
    clients.to_list(&orders).unwrap();

    assert_eq!(
        clients.to_list(&payments),
        Some(ListClients {
            environment: payments.clone()
        })
    );
    clients.listed(&orders, vec![client(ORDER_INGEST, INGEST_HOST, &[INGEST_BOOTSTRAP])]);

    assert_eq!(clients.clients(&payments), []);
    assert_eq!(clients.clients(&orders), [], "the tab no longer lists orders-sim");
}

#[test]
fn a_tab_follows_the_live_stream_and_lists_again_with_the_stats() {
    let environment: EnvironmentName = ENVIRONMENT.parse().unwrap();
    let mut live = Live::new(&UiConfiguration::default());
    live.opened();
    live.apply(StreamMessage::Snapshot(ProcessState {
        run: RUN.parse().unwrap(),
        definitions: Definitions::default(),
        workspace: WorkspaceStatus::default(),
        environments: Vec::new(),
    }));
    live.clients_mut().to_list(&environment).unwrap();
    live.clients_mut().listed(&environment, Vec::new());

    live.apply(StreamMessage::Stats {
        environment: environment.clone(),
        stats: Stats::default(),
    });

    assert!(live.clients().wants_listing(&environment));
}

#[test]
fn a_rule_for_one_client_on_one_host_stands_on_no_column_either() {
    let one_host = armed(
        rule(
            SLOW_INGEST_HOST,
            Scope::client_instance(ClientId::new(ORDER_INGEST).unwrap(), INGEST_HOST.parse().unwrap()),
        ),
        true,
    );

    let board = ClientBoard::new(
        std::slice::from_ref(&one_host),
        &[client(ORDER_INGEST, INGEST_HOST, &[INGEST_BOOTSTRAP])],
    );

    assert!(board.columns().iter().all(|column| column.rules().is_empty()));
    assert_eq!(board.elsewhere(), [one_host]);
}

#[test]
fn the_head_of_a_column_says_the_endpoint_that_each_connection_goes_to() {
    let broker: Endpoint = BROKER.parse().unwrap();
    let session = |connection, endpoint| SessionStatus {
        connection,
        address: format!("{INGEST_HOST}:{INGEST_PORT}").parse().unwrap(),
        endpoint,
        opened: Instant::ZERO,
        identity: None,
    };
    // The stream told the session of the first connection of order-ingest, and of billing's, but not yet of the second.
    let sessions = [
        session(INGEST_BOOTSTRAP, Endpoint::Bootstrap),
        session(BILLING_CONNECTION, broker),
    ];
    let board = ClientBoard::new(
        &[],
        &[client(ORDER_INGEST, INGEST_HOST, &[INGEST_BOOTSTRAP, INGEST_TO_BROKER])],
    );

    let ingest = board.column(&client_scope(ORDER_INGEST)).unwrap();

    assert_eq!(
        ingest.reaches(&sessions),
        [(INGEST_BOOTSTRAP, Some(Endpoint::Bootstrap)), (INGEST_TO_BROKER, None)]
    );
}

#[test]
fn a_card_disarms_its_armed_rule_and_arms_it_again() {
    let environment: EnvironmentName = ENVIRONMENT.parse().unwrap();
    let slow_ingest = armed(rule(SLOW_INGEST, client_scope(ORDER_INGEST)), true);
    let board = ClientBoard::new(std::slice::from_ref(&slow_ingest), &[]);
    let card = &board.column(&client_scope(ORDER_INGEST)).unwrap().rules()[0];
    let disarmed = RuleStatus {
        state: RuleState::Disarmed,
        ..card.clone()
    };

    assert_eq!(
        operation(&environment, card, RuleCommand::Disarm),
        RuleOperation::Disarm(DisarmRule {
            environment: environment.clone(),
            rule: SLOW_INGEST.parse().unwrap(),
            expects: None,
        })
    );
    assert_eq!(
        operation(&environment, &disarmed, RuleCommand::Arm),
        RuleOperation::Arm(ArmRule {
            environment,
            rule: SLOW_INGEST.parse().unwrap(),
            expects: None,
        })
    );
}

#[test]
fn a_drop_of_a_rule_of_the_workspace_on_all_clients_and_its_undo_restore_the_scope_it_had() {
    let environment: EnvironmentName = ENVIRONMENT.parse().unwrap();
    let run: RunId = RUN.parse().unwrap();
    let slow_billing = armed(rule(SLOW_BILLING, client_scope(BILLING)), false);
    let board = ClientBoard::new(std::slice::from_ref(&slow_billing), &[]);
    let mut history = History::new(NonZeroUsize::new(100).unwrap());
    history.apply(&StreamMessage::Snapshot(ProcessState {
        run,
        definitions: Definitions::default(),
        workspace: WorkspaceStatus::default(),
        environments: Vec::new(),
    }));

    // The drop on All clients leaves the rule without a scope.
    let Some(RuleOperation::UpdateWorkspace(update)) = board
        .column(&Scope::all())
        .unwrap()
        .rescope(&environment, &slow_billing)
        .map(|operation| operation.expecting(Some(Expects { run, revision: SHOWN })))
    else {
        panic!("a drop of a rule of the workspace updates it in the workspace");
    };
    assert_eq!(update.definition, rule(SLOW_BILLING, Scope::all()));
    history.record(Step::updated_rule(
        update,
        slow_billing.rule.clone(),
        Revised {
            revision: LEFT_BY_THE_DROP,
        },
    ));

    // ⌘Z sets the scope of billing back.
    let back = UpdateDefinition {
        expects: Some(Expects {
            run,
            revision: LEFT_BY_THE_DROP,
        }),
        definition: rule(SLOW_BILLING, client_scope(BILLING)),
    };
    assert_eq!(history.undo(), Some(Change::UpdateRule(back)));
}
