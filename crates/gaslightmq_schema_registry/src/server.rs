//! The server: one listener, and every request handed to the registry.

use std::fmt;
use std::net::SocketAddr;
use std::sync::Arc;

use axum::Router;
use axum::body::{Body, to_bytes};
use axum::extract::{Request, State};
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use gaslightmq_clock::TimeSpan;
use gaslightmq_schema::Subjects;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::{Answer, Registry, RegistryRequest, RegistryServerConfiguration, RegistryServerError, RequestSizeLimit};

/// The HTTP server of the built-in schema registry, on the address it is handed, from the subjects it is handed.
///
/// It answers every request as [`Registry::answer`] does.
/// It runs from [`start`](Self::start) until someone [stops](Self::stop) it.
/// Whoever lets go of it without stopping it stops it a moment later, and waits for nothing.
pub struct RegistryServer {
    address: SocketAddr,
    stop_timeout: TimeSpan,
    stopping: watch::Sender<bool>,
    serving: JoinHandle<()>,
}

/// What every request of one server reaches.
#[derive(Clone)]
struct Shared {
    registry: Arc<Registry>,
    request_limit: RequestSizeLimit,
}

impl RegistryServer {
    /// Starts the server of the subjects, on the address of `configuration`.
    ///
    /// The server answers requests from the moment the call returns, on the runtime that the caller runs on.
    ///
    /// ```no_run
    /// use gaslightmq_schema::{Schema, SubjectName, Subjects};
    /// use gaslightmq_schema_registry::prelude::*;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> Result<(), RegistryServerError> {
    /// let order = Schema::json(r#"{"type": "object"}"#).expect("a JSON Schema");
    /// let subjects = Subjects::new([(SubjectName::value_of("orders"), order)]).expect("one subject");
    /// let server = RegistryServer::start(RegistryServerConfiguration::default(), subjects).await?;
    ///
    /// // A client of the registry asks `http://127.0.0.1:8081/subjects`.
    /// server.stop().await;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// [`RegistryServerError::ListenerNotOpened`] when the server cannot listen on the address.
    pub async fn start(
        configuration: RegistryServerConfiguration,
        subjects: Subjects,
    ) -> Result<Self, RegistryServerError> {
        let not_opened = |reason: String| RegistryServerError::ListenerNotOpened {
            address: configuration.listen,
            reason,
        };
        let listener = TcpListener::bind(configuration.listen)
            .await
            .map_err(|error| not_opened(error.to_string()))?;
        let address = listener.local_addr().map_err(|error| not_opened(error.to_string()))?;
        let (stopping, mut stopped) = watch::channel(false);
        let shared = Shared {
            registry: Arc::new(Registry::new(subjects)),
            request_limit: configuration.request_limit,
        };
        let routes = Router::new().fallback(answer).with_state(shared);
        let serving = tokio::spawn(async move {
            let serve = axum::serve(listener, routes).with_graceful_shutdown(async move {
                // A server whose stop signal went away stops too.
                let _ = stopped.wait_for(|stopping| *stopping).await;
            });
            // The listener fails only when the runtime ends, and the server ends with it.
            let _ = serve.await;
        });
        Ok(Self {
            address,
            stop_timeout: configuration.stop_timeout,
            stopping,
            serving,
        })
    }

    /// The address the server listens on.
    ///
    /// It names the port that the system picked, where the configuration asked for port 0.
    pub fn address(&self) -> SocketAddr {
        self.address
    }

    /// Stops the server, and waits until it has stopped.
    ///
    /// The server takes no new request. The requests that are being answered get their answers, for as long as the
    /// [stop timeout](RegistryServerConfiguration::stop_timeout). The address is free once the call returns.
    pub async fn stop(self) {
        let Self {
            stopping,
            mut serving,
            stop_timeout,
            ..
        } = self;
        stopping.send_replace(true);
        if tokio::time::timeout(stop_timeout.duration(), &mut serving)
            .await
            .is_err()
        {
            serving.abort();
            // The task ends at its next wait, and the listener with it.
            let _ = serving.await;
        }
    }
}

/// Writes the address the server listens on.
impl fmt::Debug for RegistryServer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RegistryServer")
            .field("address", &self.address)
            .finish_non_exhaustive()
    }
}

/// Answers one request: reads its body, and hands it to the registry.
async fn answer(State(shared): State<Shared>, request: Request) -> Response {
    let (parts, body): (_, Body) = request.into_parts();
    let answer = match to_bytes(body, shared.request_limit.bytes()).await {
        Ok(body) => shared
            .registry
            .answer(&RegistryRequest::new(parts.method.as_str(), parts.uri.path(), &body)),
        Err(error) => Answer::body_not_read(shared.request_limit, &error.to_string()),
    };
    let status = StatusCode::from_u16(answer.status()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    (
        status,
        [(header::CONTENT_TYPE, Answer::CONTENT_TYPE)],
        answer.into_body(),
    )
        .into_response()
}
