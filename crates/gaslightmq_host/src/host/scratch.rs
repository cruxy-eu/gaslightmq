//! The scratch of the live rules: where a host keeps the definitions of the live rules of every environment, so that
//! a crash does not lose them.

use std::collections::BTreeMap;
use std::future::Future;

use gaslightmq_environment::EnvironmentName;
use gaslightmq_journal::ChangeSurface;
use gaslightmq_rule::Rule;
use gaslightmq_workspace::WorkspaceContext;
use tokio::sync::{mpsc, oneshot};

use super::{Host, Running};

/// Where a host keeps the definitions of the live rules of each environment, so that a crash does not lose them.
///
/// The host [writes](Self::write) the live rules of an environment whenever one of them changes: someone makes it,
/// changes it, keeps it in the workspace or deletes it. It [reads](Self::read) them when the environment starts,
/// and makes each one a live rule there again, disarmed. The scratch holds definitions only, and no armed state.
///
/// Whoever puts the process together picks it, as it picks the stores of the workspace: `gmq` picks
/// `.gaslight/scratch/<environment>.yaml` in the files of a workspace that it may write. A host that is handed none
/// keeps its live rules in memory alone, as a process without a workspace and one with a read-only workspace do.
///
/// ```
/// use std::collections::BTreeMap;
/// use std::sync::Mutex;
///
/// use gaslightmq_environment::EnvironmentName;
/// use gaslightmq_host::prelude::*;
/// use gaslightmq_rule::Rule;
///
/// /// The live rules of every environment, in memory.
/// #[derive(Default)]
/// struct Remembered(Mutex<BTreeMap<EnvironmentName, Vec<Rule>>>);
///
/// impl Scratch for Remembered {
///     fn read(&self, environment: &EnvironmentName) -> impl Future<Output = Result<Vec<Rule>, ScratchReadError>> {
///         let kept = self.0.lock().expect("nobody panics while holding it");
///         std::future::ready(Ok(kept.get(environment).cloned().unwrap_or_default()))
///     }
///
///     fn write(&self, environment: &EnvironmentName, rules: &[Rule]) -> impl Future<Output = Result<(), ScratchWriteError>> {
///         let mut kept = self.0.lock().expect("nobody panics while holding it");
///         kept.insert(environment.clone(), rules.to_vec());
///         std::future::ready(Ok(()))
///     }
/// }
/// ```
pub trait Scratch: Send + Sync + 'static {
    /// The live rules that the scratch keeps for the environment, or none when it keeps nothing for it.
    ///
    /// # Errors
    ///
    /// [`ScratchReadError`] when what the scratch keeps could not be read.
    fn read(&self, environment: &EnvironmentName) -> impl Future<Output = Result<Vec<Rule>, ScratchReadError>> + Send;

    /// Keeps `rules` for the environment, in the place of what the scratch kept for it: every live rule that the
    /// environment has, in the order of their names. With no rule, the scratch keeps nothing for it.
    ///
    /// # Errors
    ///
    /// [`ScratchWriteError`] when the rules could not be kept. The scratch then keeps what it kept.
    fn write(
        &self,
        environment: &EnvironmentName,
        rules: &[Rule],
    ) -> impl Future<Output = Result<(), ScratchWriteError>> + Send;
}

/// Why a [`Scratch`] did not read the live rules of an environment. `reason` says why.
///
/// ```
/// use gaslightmq_host::prelude::*;
///
/// let error = ScratchReadError { reason: "[0].trigger.every: a count is at least one".to_owned() };
/// assert_eq!(
///     error.to_string(),
///     "the live rules of the scratch do not read: [0].trigger.every: a count is at least one"
/// );
/// ```
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("the live rules of the scratch do not read: {reason}")]
pub struct ScratchReadError {
    /// What went wrong.
    pub reason: String,
}

/// Why a [`Scratch`] did not keep the live rules of an environment. `reason` says why.
///
/// ```
/// use gaslightmq_host::prelude::*;
///
/// let error = ScratchWriteError { reason: "the disk is full".to_owned() };
/// assert_eq!(error.to_string(), "the live rules were not written to the scratch: the disk is full");
/// ```
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("the live rules were not written to the scratch: {reason}")]
pub struct ScratchWriteError {
    /// What went wrong.
    pub reason: String,
}

/// The task that reads and writes the scratch of a host, one order after the other, in the order of the changes.
///
/// A change of a live rule never waits for the scratch: it hands the task the live rules of its environment as they
/// stand after the change. Of several writes of one environment that wait, the task writes the last one alone.
pub(super) struct ScratchKeeper {
    orders: mpsc::UnboundedSender<Order>,
}

/// What the task of the scratch does next.
enum Order {
    /// Write the live rules of an environment, as they stand after a change.
    Write {
        environment: EnvironmentName,
        rules: Vec<Rule>,
    },
    /// Read the live rules of an environment, after every write that came before.
    Read {
        environment: EnvironmentName,
        answer: oneshot::Sender<Result<Vec<Rule>, ScratchReadError>>,
    },
    /// Say once every write that came before is done.
    Written { done: oneshot::Sender<()> },
}

impl ScratchKeeper {
    /// Starts the task of the scratch, on the runtime that the call runs on.
    fn start<S: Scratch>(scratch: S) -> Self {
        let (orders, taken) = mpsc::unbounded_channel();
        tokio::spawn(keep(scratch, taken));
        Self { orders }
    }

    /// Hands the task the live rules of an environment, as they stand after a change.
    fn write(&self, environment: &EnvironmentName, running: &Running) {
        let rules = running.live.values().cloned().collect();
        // A task that is gone writes nothing more: the host is going away.
        let _ = self.orders.send(Order::Write {
            environment: environment.clone(),
            rules,
        });
    }

    /// The live rules that the scratch keeps for an environment.
    async fn read(&self, environment: &EnvironmentName) -> Result<Vec<Rule>, ScratchReadError> {
        let (answer, answered) = oneshot::channel();
        let gone = || ScratchReadError {
            reason: "the task of the scratch stopped".to_owned(),
        };
        self.orders
            .send(Order::Read {
                environment: environment.clone(),
                answer,
            })
            .map_err(|_| gone())?;
        answered.await.map_err(|_| gone())?
    }

    /// Waits until every write that came before is done.
    async fn written(&self) {
        let (done, finished) = oneshot::channel();
        if self.orders.send(Order::Written { done }).is_ok() {
            // A task that is gone writes nothing more.
            let _ = finished.await;
        }
    }
}

/// Takes the orders of the scratch until the host lets go of it, and writes what waits before it ends.
async fn keep<S: Scratch>(scratch: S, mut taken: mpsc::UnboundedReceiver<Order>) {
    while let Some(order) = taken.recv().await {
        // The writes that wait, the last one of each environment. A read or a wait comes after them.
        let mut waiting = BTreeMap::new();
        let mut next = Some(order);
        while let Some(order) = next {
            match order {
                Order::Write { environment, rules } => {
                    waiting.insert(environment, rules);
                }
                Order::Read { environment, answer } => {
                    write_all(&scratch, &mut waiting).await;
                    // Whoever asked may have stopped waiting.
                    let _ = answer.send(scratch.read(&environment).await);
                }
                Order::Written { done } => {
                    write_all(&scratch, &mut waiting).await;
                    let _ = done.send(());
                }
            }
            next = taken.try_recv().ok();
        }
        write_all(&scratch, &mut waiting).await;
    }
}

/// Writes every write that waits, and says which did not reach the scratch.
async fn write_all<S: Scratch>(scratch: &S, waiting: &mut BTreeMap<EnvironmentName, Vec<Rule>>) {
    for (environment, rules) in std::mem::take(waiting) {
        if let Err(error) = scratch.write(&environment, &rules).await {
            tracing::warn!("environment {:?}: {error}", environment.as_str());
        }
    }
}

impl<C: WorkspaceContext> Host<C> {
    /// The same host, which keeps the live rules of every environment in `scratch` from now on, and makes the live
    /// rules that it keeps for an environment live rules there again when the environment starts.
    ///
    /// Whoever puts the process together picks the scratch, before an environment starts, and calls this on the
    /// Tokio runtime that the host runs on: the scratch is read and written by a task of its own. A host that is
    /// handed none keeps its live rules in memory alone.
    #[must_use]
    pub fn with_scratch(mut self, scratch: impl Scratch) -> Self {
        self.scratch = Some(ScratchKeeper::start(scratch));
        self
    }

    /// Hands the scratch the live rules of an environment, as they stand after a change. The change does not wait
    /// for the write.
    pub(super) fn scratch_changed(&self, environment: &EnvironmentName, running: &Running) {
        if let Some(scratch) = &self.scratch {
            scratch.write(environment, running);
        }
    }

    /// Makes every live rule that the scratch keeps for an environment that just started a live rule there again,
    /// disarmed, and says which it leaves out: one that a rule of the workspace, or of a scenario, has the name of by
    /// now, and one that no longer resolves against the workspace.
    pub(super) async fn load_scratch(&self, environment: &EnvironmentName) {
        let Some(scratch) = &self.scratch else {
            return;
        };
        let rules = match scratch.read(environment).await {
            Ok(rules) => rules,
            Err(error) => {
                tracing::warn!(
                    "environment {:?} starts without the live rules of its scratch: {error}",
                    environment.as_str()
                );
                return;
            }
        };
        let had_rules = !rules.is_empty();
        for rule in rules {
            let name = rule.name().clone();
            if let Err(error) = self.create_live_rule(environment, rule, ChangeSurface::File).await {
                tracing::warn!(
                    "environment {:?} leaves out the live rule {:?} of its scratch: {error}",
                    environment.as_str(),
                    name.as_str()
                );
            }
        }
        // The scratch keeps the live rules that the environment has, and no rule that it left out.
        if had_rules {
            self.with_running(environment, |running| self.scratch_changed(environment, running))
                .ok();
        }
    }

    /// Waits until the scratch holds every change of a live rule that came before.
    pub(super) async fn scratch_written(&self) {
        if let Some(scratch) = &self.scratch {
            scratch.written().await;
        }
    }
}
