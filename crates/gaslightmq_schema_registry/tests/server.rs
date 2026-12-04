//! The registry over real HTTP, on a free port: a client reads a subject, registers the schema it writes with, and
//! learns that the registry is read-only, as a client of a schema registry does.

use std::net::{Ipv4Addr, SocketAddr};

use gaslightmq_schema::{Schema, SubjectName, Subjects};
use gaslightmq_schema_registry::prelude::*;
use reqwest::header::CONTENT_TYPE;
use serde_json::{Value, json};

/// The schema of an order.
const ORDER: &str = r#"{"type": "record", "name": "Order", "namespace": "shop", "fields": [
    {"name": "id", "type": "string"}
]}"#;

#[tokio::test]
async fn a_client_reads_and_registers_over_http() -> anyhow::Result<()> {
    let subjects = Subjects::new([(SubjectName::value_of("orders"), Schema::avro(ORDER)?)])?;
    let mut configuration = RegistryServerConfiguration::default();
    configuration.listen = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
    let server = RegistryServer::start(configuration, subjects).await?;
    let url = format!("http://{}", server.address());
    let client = reqwest::Client::new();

    let version = client
        .get(format!("{url}/subjects/orders-value/versions/latest"))
        .send()
        .await?;
    let content_type = version.headers().get(CONTENT_TYPE).cloned();
    let version: Value = serde_json::from_str(&version.text().await?)?;
    let registration = client
        .post(format!("{url}/subjects/orders-value/versions"))
        .header(CONTENT_TYPE, Answer::CONTENT_TYPE)
        .body(json!({ "schema": ORDER }).to_string())
        .send()
        .await?;
    let registration_status = registration.status().as_u16();
    let registration: Value = serde_json::from_str(&registration.text().await?)?;
    let deletion = client.delete(format!("{url}/subjects/orders-value")).send().await?;
    let deletion_status = deletion.status().as_u16();
    let deletion: Value = serde_json::from_str(&deletion.text().await?)?;
    server.stop().await;

    assert_eq!(
        content_type.as_ref().map(|value| value.to_str()).transpose()?,
        Some(Answer::CONTENT_TYPE)
    );
    assert_eq!(
        version,
        json!({ "subject": "orders-value", "version": 1, "id": 1, "schemaType": "AVRO", "schema": ORDER })
    );
    assert_eq!((registration_status, registration), (200, json!({ "id": 1 })));
    assert_eq!((deletion_status, &deletion["error_code"]), (422, &json!(42205)));
    Ok(())
}

#[tokio::test]
async fn a_body_over_the_limit_is_not_read() -> anyhow::Result<()> {
    let mut configuration = RegistryServerConfiguration::default();
    configuration.listen = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
    configuration.request_limit = RequestSizeLimit::new(16)?;
    let server = RegistryServer::start(configuration, Subjects::default()).await?;

    let answer = reqwest::Client::new()
        .post(format!("http://{}/subjects/orders-value/versions", server.address()))
        .body(json!({ "schema": ORDER }).to_string())
        .send()
        .await?;
    let status = answer.status().as_u16();
    let body: Value = serde_json::from_str(&answer.text().await?)?;
    server.stop().await;

    assert_eq!((status, &body["error_code"]), (413, &json!(413)), "{body}");
    Ok(())
}

#[tokio::test]
async fn a_taken_address_is_named_in_the_error() -> anyhow::Result<()> {
    let mut configuration = RegistryServerConfiguration::default();
    configuration.listen = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
    let first = RegistryServer::start(configuration.clone(), Subjects::default()).await?;
    let taken = first.address();
    configuration.listen = taken;

    let second = RegistryServer::start(configuration, Subjects::default()).await;
    first.stop().await;

    match second {
        Err(RegistryServerError::ListenerNotOpened { address, .. }) => assert_eq!(address, taken),
        Ok(server) => {
            server.stop().await;
            anyhow::bail!("a second registry listened on the address of the first");
        }
    }
    Ok(())
}
