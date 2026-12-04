//! What the broker does with a request that it has no response for.

use std::fmt::Display;

use gaslightmq_backend::BackendFailure;
use gaslightmq_wire::Response;

/// What the broker does with a request that it reads.
#[derive(Debug)]
pub(crate) enum Reply {
    /// It answers now, with this response.
    Now(Response),
    /// It answers nothing, because the request expects no response: a Produce with `acks=0`.
    NoResponse,
    /// It keeps the call, and answers it in a later step.
    Later,
}

/// Why the broker answers a request with no response.
#[derive(Debug)]
pub(crate) enum Unanswered {
    /// The broker closes the connection, as a broker of Kafka does: the request is of an API or a version that it did
    /// not advertise, or it does not read.
    Closed { reason: String },
    /// The broker cannot write its response.
    NotBuilt { reason: String },
}

impl Unanswered {
    pub(crate) fn closed(reason: impl Display) -> Self {
        Self::Closed {
            reason: reason.to_string(),
        }
    }

    pub(crate) fn not_built(reason: impl Display) -> Self {
        Self::NotBuilt {
            reason: reason.to_string(),
        }
    }

    /// The failure that ends the call, and with it the session.
    pub(crate) fn into_failure(self) -> BackendFailure {
        match self {
            Self::Closed { reason } => BackendFailure::ConnectionLost {
                reason: format!("the broker closed the connection: {reason}"),
            },
            Self::NotBuilt { reason } => BackendFailure::ResponseNotBuilt { reason },
        }
    }
}
