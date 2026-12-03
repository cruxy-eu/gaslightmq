//! The task that watches one environment: it counts its calls, and tells the changes of its sessions and its rules.

use std::sync::{Arc, Mutex};

use gaslightmq_engine::{ArmedRules, EngineEvent, EveryEvent, Journal, RuleChanges, SessionEvent};
use gaslightmq_environment::EnvironmentName;
use tokio::sync::broadcast;

use crate::calls::{Watched, lock};
use crate::revisions::{self, RuleRevisions};
use crate::{HostChange, journaling};

/// Watches the environment `environment` until its proxy stopped and every event of it is taken.
///
/// | It takes | And |
/// |---|---|
/// | The record of a call | Counts it in `traffic`, which hands it to the followers of the calls its selectors match. |
/// | What happened to a session | Tells it as a [`HostChange::Session`]. |
/// | That the engine let go of the context of a client | Tells `traffic` to forget what the client did. |
/// | An entry of the journal | Tells it as a [`HostChange::Journaled`]. |
/// | The start or the end of a recording | Tells it as a [`HostChange::RecordingStarted`] or a [`HostChange::RecordingStopped`]. |
/// | A change of the armed rules | Counts every step that the scenario took by itself, so it takes its number in `revisions`, records it in `journal` with the surface `step`, and tells a [`HostChange::ScenarioChanged`]. Counts every rule that disarmed without anyone counting it, so it takes its number, records it with the surface `lifetime`, and tells a [`HostChange::RuleChanged`] for it. |
///
/// The host counts, records and tells what someone arms or disarms through it.
/// What is left for the task is what nobody asked the host for: a step whose condition held, and a rule whose
/// lifetime ended or whose budget is spent.
///
/// The task follows the armed rules `armed` from the moment of this call, before the environment takes its first
/// change, so it misses none of them.
pub(super) fn watch(
    environment: EnvironmentName,
    mut events: EveryEvent,
    armed: ArmedRules,
    journal: Journal,
    revisions: Arc<Mutex<RuleRevisions>>,
    traffic: Arc<Mutex<Watched>>,
    changes: broadcast::Sender<HostChange>,
) -> impl Future<Output = ()> + Send + 'static {
    let mut rules = Some(armed.changes());
    async move {
        let tell = |change: HostChange| {
            // A change that nobody follows is gone.
            let _ = changes.send(change);
        };
        loop {
            tokio::select! {
                event = events.next() => match event {
                    Some(EngineEvent::CallRecorded(call)) => lock(&traffic).record(&call),
                    Some(EngineEvent::Session(event)) => {
                        // The statistics count the calls of a session from its opening to its closing.
                        match &event {
                            SessionEvent::Opened(session) => lock(&traffic).session_opened(session.connection()),
                            SessionEvent::Closed { connection, .. } => lock(&traffic).session_closed(*connection),
                            _ => {}
                        }
                        tell(HostChange::Session {
                            environment: environment.clone(),
                            event,
                        });
                    }
                    // The engine let go of the context of a client, and the traffic forgets what the client did.
                    Some(EngineEvent::ClientLeft(client)) => {
                        lock(&traffic).client_left(client.client_id(), client.host());
                    }
                    Some(EngineEvent::Journaled(entry)) => tell(HostChange::Journaled {
                        environment: environment.clone(),
                        entry,
                    }),
                    Some(EngineEvent::RecordingStarted(recording)) => tell(HostChange::RecordingStarted {
                        environment: environment.clone(),
                        recording,
                    }),
                    Some(EngineEvent::RecordingStopped { recording, why }) => tell(HostChange::RecordingStopped {
                        environment: environment.clone(),
                        recording,
                        why,
                    }),
                    // No backend applies an incident yet, so an incident that a rule fired on a call goes nowhere.
                    Some(_) => {}
                    // The proxy stopped, and every event is taken: the followers of its calls get no more.
                    None => {
                        lock(&traffic).end();
                        return;
                    }
                },
                armed_or_disarmed = next_change(&mut rules) => match armed_or_disarmed {
                    Some(()) => {
                        // The armed rules are read under the lock, so a change that the host is counting is
                        // counted once, by the host.
                        let uncounted = {
                            let mut revisions = revisions::lock(&revisions);
                            journaling::catch_up(&mut revisions, &armed.take_steps(), &journal)
                        };
                        if uncounted.scenario {
                            tell(HostChange::ScenarioChanged { environment: environment.clone() });
                        }
                        for rule in uncounted.rules {
                            tell(HostChange::RuleChanged {
                                environment: environment.clone(),
                                rule,
                            });
                        }
                    }
                    // The armed rules are gone with the proxy, and the events tell the end.
                    None => rules = None,
                },
            }
        }
    }
}

/// Waits until the armed rules changed, or returns `None` once they are gone. Waits forever once they are gone.
async fn next_change(rules: &mut Option<RuleChanges>) -> Option<()> {
    match rules {
        Some(rules) => rules.next().await.map(|_| ()),
        None => std::future::pending().await,
    }
}
