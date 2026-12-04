//! An incident by hand: one incident that someone hands to the broker of an environment, without a rule.

use gaslightmq_environment::EnvironmentName;
use gaslightmq_incident::{ExpandedIncident, IncidentDefinition, IncidentKind};
use serde::{Deserialize, Serialize};

use crate::Operation;
use crate::scenarios::listed;

/// Hand one incident to the broker of an environment: a person breaks a broker node in the UI, and a test moves a
/// leader between two calls of its client.
///
/// The incident is written as the action of a rule writes it, with everything that it is about: an incident by hand
/// has no call that could name its partition. The answer is what the broker applied, the incident with its
/// consequences.
///
/// It is no change of what someone set: the journal records it as `incident-applied`, without a revision, and
/// nothing undoes it. Whoever wants a broker back applies "broker comes back".
/// Every client hears of it as a [`WorldChanged`](crate::StreamMessage::WorldChanged).
///
/// ```
/// use gaslightmq_control_api::incident::IncidentDefinition;
/// use gaslightmq_control_api::kernel::BrokerId;
/// use gaslightmq_control_api::prelude::*;
///
/// let down = ApplyIncident {
///     environment: "orders-sim".parse().expect("an environment name"),
///     incident: IncidentDefinition::BrokerGoesDown { broker: Some(BrokerId::from(2)), failover: true },
/// };
/// let request = serde_json::to_value(AnyOperation::from(down)).expect("a request has a form");
/// assert_eq!(
///     request,
///     serde_json::json!({
///         "operation": "apply-incident",
///         "environment": "orders-sim",
///         "incident": { "incident": "broker-goes-down", "broker": 2, "failover": true },
///     }),
/// );
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ApplyIncident {
    /// The environment.
    pub environment: EnvironmentName,
    /// The incident, as the action of a rule writes it. It names everything that it is about.
    pub incident: IncidentDefinition,
}

impl Operation for ApplyIncident {
    type Answer = ExpandedIncident;
    type Error = ApplyIncidentError;
}

/// Why the broker of an environment did not [apply an incident](ApplyIncident). It changed nothing.
///
/// With `serde`, an incident that names no broker is
/// `{ "error": "incomplete", "environment": "orders-sim", "reason": "broker-goes-down needs a broker, and none is named" }`.
///
/// ```
/// use gaslightmq_control_api::prelude::*;
///
/// let error = ApplyIncidentError::Impossible {
///     environment: "orders-sim".parse().expect("an environment name"),
///     reason: "the cluster has no broker 9".to_owned(),
/// };
/// assert_eq!(
///     error.to_string(),
///     "the broker of environment \"orders-sim\" rejected the incident: the cluster has no broker 9",
/// );
/// ```
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error, Serialize, Deserialize)]
#[serde(tag = "error", rename_all = "kebab-case", deny_unknown_fields)]
pub enum ApplyIncidentError {
    /// The environment does not run.
    #[error("environment {:?} does not run", .environment.as_str())]
    NotRunning { environment: EnvironmentName },
    /// The incident leaves out what it is about, which only the call of a rule could name.
    /// `reason` names the key that it leaves out.
    #[error("the incident for environment {:?} is incomplete: {reason}", .environment.as_str())]
    Incomplete {
        environment: EnvironmentName,
        reason: String,
    },
    /// The broker rejected the incident: the cluster has no broker of its ID, or the broker is down already.
    /// `reason` says why.
    #[error("the broker of environment {:?} rejected the incident: {reason}", .environment.as_str())]
    Impossible {
        environment: EnvironmentName,
        reason: String,
    },
    /// The backend of the environment cannot apply these incidents, the incident or one of its consequences, in the
    /// order of their kinds. In front of a real cluster, the backend applies no incident by hand.
    #[error(
        "the backend of environment {:?} cannot apply {}",
        .environment.as_str(),
        listed(.incidents)
    )]
    Unsupported {
        environment: EnvironmentName,
        incidents: Vec<IncidentKind>,
    },
}
