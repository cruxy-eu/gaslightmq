//! What the registry answers to each request of the interface, without a server: the subjects of a World with an
//! Avro, a Protobuf and a JSON Schema, read and registered as the clients of a schema registry read and register
//! them, and the refusals with the error codes of the interface.

use gaslightmq_schema::{Schema, SchemaError, SubjectName, Subjects};
use gaslightmq_schema_registry::prelude::*;
use http::Method;
use serde_json::{Value, json};

/// The schema of an order, which `orders.eu` and `orders.us` share.
const ORDER: &str = r#"{"type": "record", "name": "Order", "namespace": "shop", "fields": [
    {"name": "id", "type": "string"},
    {"name": "amount", "type": "long"}
]}"#;

/// The same schema, as a client writes it: other spacing, and the keys in another order.
const ORDER_AS_A_CLIENT_WRITES_IT: &str = r#"{"namespace":"shop","name":"Order","type":"record","fields":[{"name":"id","type":"string"},{"name":"amount","type":"long"}]}"#;

/// An order with one more field, which no subject has.
const ORDER_WITH_CURRENCY: &str = r#"{"type": "record", "name": "Order", "namespace": "shop", "fields": [
    {"name": "id", "type": "string"},
    {"name": "amount", "type": "long"},
    {"name": "currency", "type": "string"}
]}"#;

/// The `.proto` file of a payment.
const PAYMENT: &str = r#"syntax = "proto3";
package shop;

message Payment {
  string order_id = 1;
  int64 amount = 2;
}
"#;

/// The JSON Schema of a shipment.
const SHIPMENT: &str = r#"{"type": "object", "properties": {"order_id": {"type": "string"}}}"#;

/// The registry of a World with four topics: two orders that share a schema, a payment and a shipment.
fn registry() -> Result<Registry, SchemaError> {
    let order = Schema::avro(ORDER)?;
    let subjects = Subjects::new([
        (SubjectName::value_of("orders.eu"), order.clone()),
        (SubjectName::value_of("orders.us"), order),
        (SubjectName::value_of("payments"), Schema::protobuf(PAYMENT)?),
        (SubjectName::value_of("shipments"), Schema::json(SHIPMENT)?),
    ])
    .expect("one schema for each subject");
    Ok(Registry::new(subjects))
}

/// The status and the JSON body of an answer.
fn read(answer: &Answer) -> (u16, Value) {
    let body = serde_json::from_str(answer.body()).expect("a JSON body");
    (answer.status().as_u16(), body)
}

/// The body of a lookup or a registration of the schema.
fn schema_body(schema_type: &str, schema: &str) -> Vec<u8> {
    json!({ "schemaType": schema_type, "schema": schema })
        .to_string()
        .into_bytes()
}

#[test]
fn the_subjects_come_in_the_order_of_their_names() -> anyhow::Result<()> {
    let answer = registry()?.answer(&RegistryRequest::get("/subjects"));

    assert_eq!(
        read(&answer),
        (
            200,
            json!([
                "orders.eu-value",
                "orders.us-value",
                "payments-value",
                "shipments-value"
            ])
        )
    );
    Ok(())
}

#[test]
fn a_subject_has_one_version() -> anyhow::Result<()> {
    let answer = registry()?.answer(&RegistryRequest::get("/subjects/payments-value/versions"));

    assert_eq!(read(&answer), (200, json!([1])));
    Ok(())
}

#[test]
fn a_version_names_its_subject_id_type_and_schema() -> anyhow::Result<()> {
    let registry = registry()?;
    let payment = json!({
        "subject": "payments-value",
        "version": 1,
        "id": 2,
        "schemaType": "PROTOBUF",
        "schema": PAYMENT,
    });

    for version in ["1", "latest", "-1"] {
        let answer = registry.answer(&RegistryRequest::get(&format!(
            "/subjects/payments-value/versions/{version}"
        )));
        assert_eq!(read(&answer), (200, payment.clone()), "version {version}");
    }
    Ok(())
}

#[test]
fn the_schema_of_a_version_comes_alone_as_it_was_written() -> anyhow::Result<()> {
    let answer = registry()?.answer(&RegistryRequest::get(
        "/subjects/orders.eu-value/versions/latest/schema",
    ));

    assert_eq!(answer.status(), 200);
    assert_eq!(answer.body(), ORDER);
    Ok(())
}

#[test]
fn a_schema_by_its_id_has_its_type() -> anyhow::Result<()> {
    let registry = registry()?;

    let order = registry.answer(&RegistryRequest::get("/schemas/ids/1"));
    let shipment = registry.answer(&RegistryRequest::get(
        "/schemas/ids/3?fetchMaxId=false&subject=shipments-value",
    ));

    assert_eq!(read(&order), (200, json!({ "schema": ORDER, "schemaType": "AVRO" })));
    assert_eq!(
        read(&shipment),
        (200, json!({ "schema": SHIPMENT, "schemaType": "JSON" }))
    );
    Ok(())
}

#[test]
fn the_versions_of_an_id_are_every_subject_that_has_it() -> anyhow::Result<()> {
    let answer = registry()?.answer(&RegistryRequest::get("/schemas/ids/1/versions"));

    assert_eq!(
        read(&answer),
        (
            200,
            json!([
                { "subject": "orders.eu-value", "version": 1 },
                { "subject": "orders.us-value", "version": 1 },
            ])
        )
    );
    Ok(())
}

#[test]
fn the_types_config_and_mode_are_fixed() -> anyhow::Result<()> {
    let registry = registry()?;

    let types = registry.answer(&RegistryRequest::get("/schemas/types"));
    let config = registry.answer(&RegistryRequest::get("/config"));
    let subject_config = registry.answer(&RegistryRequest::get("/config/orders.eu-value"));
    let mode = registry.answer(&RegistryRequest::get("/mode"));

    assert_eq!(read(&types), (200, json!(["AVRO", "JSON", "PROTOBUF"])));
    assert_eq!(read(&config), (200, json!({ "compatibilityLevel": "NONE" })));
    assert_eq!(read(&subject_config), (200, json!({ "compatibilityLevel": "NONE" })));
    assert_eq!(read(&mode), (200, json!({ "mode": "READONLY" })));
    Ok(())
}

#[test]
fn a_registration_of_the_schema_a_subject_has_answers_with_its_id() -> anyhow::Result<()> {
    let registry = registry()?;
    // A body without `schemaType` holds an Avro schema.
    let order = json!({ "schema": ORDER_AS_A_CLIENT_WRITES_IT }).to_string();
    let payment = schema_body("PROTOBUF", PAYMENT);

    let order_us = registry.answer(&RegistryRequest::post(
        "/subjects/orders.us-value/versions?normalize=false",
        order.as_bytes(),
    ));
    let payments = registry.answer(&RegistryRequest::post("/subjects/payments-value/versions", &payment));

    assert_eq!(read(&order_us), (200, json!({ "id": 1 })));
    assert_eq!(read(&payments), (200, json!({ "id": 2 })));
    Ok(())
}

#[test]
fn a_registration_of_another_schema_is_refused_as_read_only() -> anyhow::Result<()> {
    let registry = registry()?;
    let currency = schema_body("AVRO", ORDER_WITH_CURRENCY);
    let order = schema_body("AVRO", ORDER);
    let with_a_reference = json!({
        "schema": ORDER,
        "references": [{ "name": "shop.Currency", "subject": "currencies-value", "version": 1 }],
    })
    .to_string();

    let another_schema = registry.answer(&RegistryRequest::post("/subjects/orders.eu-value/versions", &currency));
    let another_subject = registry.answer(&RegistryRequest::post("/subjects/refunds-value/versions", &order));
    let another_type = registry.answer(&RegistryRequest::post(
        "/subjects/orders.eu-value/versions",
        &schema_body("JSON", SHIPMENT),
    ));
    let references = registry.answer(&RegistryRequest::post(
        "/subjects/orders.eu-value/versions",
        with_a_reference.as_bytes(),
    ));

    for answer in [another_schema, another_subject, another_type, references] {
        let (status, body) = read(&answer);
        assert_eq!((status, &body["error_code"]), (422, &json!(42205)), "{body}");
    }
    Ok(())
}

#[test]
fn a_lookup_finds_the_version_whose_schema_the_body_holds() -> anyhow::Result<()> {
    let registry = registry()?;
    let order = schema_body("AVRO", ORDER_AS_A_CLIENT_WRITES_IT);

    let answer = registry.answer(&RegistryRequest::post("/subjects/orders.eu-value", &order));

    assert_eq!(
        read(&answer),
        (
            200,
            json!({
                "subject": "orders.eu-value",
                "version": 1,
                "id": 1,
                "schemaType": "AVRO",
                "schema": ORDER,
            })
        )
    );
    Ok(())
}

#[test]
fn what_is_not_there_is_not_found() -> anyhow::Result<()> {
    let registry = registry()?;
    let currency = schema_body("AVRO", ORDER_WITH_CURRENCY);
    let order = schema_body("AVRO", ORDER);

    let cases = [
        (RegistryRequest::get("/subjects/refunds-value/versions"), 404, 40401),
        (RegistryRequest::get("/subjects/refunds-value/versions/1"), 404, 40401),
        (RegistryRequest::post("/subjects/refunds-value", &order), 404, 40401),
        (RegistryRequest::get("/subjects/orders.eu-value/versions/2"), 404, 40402),
        (
            RegistryRequest::get("/subjects/orders.eu-value/versions/2/schema"),
            404,
            40402,
        ),
        (RegistryRequest::get("/schemas/ids/4"), 404, 40403),
        (RegistryRequest::get("/schemas/ids/4/versions"), 404, 40403),
        (
            RegistryRequest::post("/subjects/orders.eu-value", &currency),
            404,
            40403,
        ),
        (
            RegistryRequest::get("/subjects/orders.eu-value/versions/first"),
            422,
            42202,
        ),
        (RegistryRequest::get("/contexts"), 404, 404),
    ];

    for (request, status, code) in cases {
        let (answered, body) = read(&registry.answer(&request));
        assert_eq!(
            (answered, &body["error_code"]),
            (status, &json!(code)),
            "{request:?}: {body}"
        );
    }
    Ok(())
}

#[test]
fn the_messages_of_the_refusals_name_what_is_not_there() -> anyhow::Result<()> {
    let registry = registry()?;

    let subject = registry.answer(&RegistryRequest::get("/subjects/refunds-value/versions"));
    let version = registry.answer(&RegistryRequest::get("/subjects/orders.eu-value/versions/2"));
    let id = registry.answer(&RegistryRequest::get("/schemas/ids/4"));

    assert_eq!(
        read(&subject),
        (
            404,
            json!({ "error_code": 40401, "message": "Subject 'refunds-value' not found." })
        )
    );
    assert_eq!(
        read(&version),
        (404, json!({ "error_code": 40402, "message": "Version 2 not found." }))
    );
    assert_eq!(
        read(&id),
        (404, json!({ "error_code": 40403, "message": "Schema 4 not found" }))
    );
    Ok(())
}

#[test]
fn a_schema_that_does_not_read_is_invalid() -> anyhow::Result<()> {
    let registry = registry()?;
    let broken = schema_body("AVRO", r#"{"type": "record", "name": "Order"}"#);
    let unknown_type = schema_body("XML", "<order/>");

    for subject in ["orders.eu-value", "refunds-value"] {
        let answer = registry.answer(&RegistryRequest::post(
            &format!("/subjects/{subject}/versions"),
            &broken,
        ));
        let (status, body) = read(&answer);
        assert_eq!((status, &body["error_code"]), (422, &json!(42201)), "{subject}: {body}");
    }
    let (status, body) = read(&registry.answer(&RegistryRequest::post("/subjects/orders.eu-value", &unknown_type)));
    assert_eq!((status, &body["error_code"]), (422, &json!(42201)), "{body}");
    Ok(())
}

#[test]
fn a_body_without_a_schema_is_unprocessable() -> anyhow::Result<()> {
    let answer = registry()?.answer(&RegistryRequest::post("/subjects/orders.eu-value/versions", b"{}"));

    let (status, body) = read(&answer);
    assert_eq!((status, &body["error_code"]), (422, &json!(422)), "{body}");
    Ok(())
}

#[test]
fn every_other_change_is_refused_as_read_only() -> anyhow::Result<()> {
    let registry = registry()?;
    let compatibility = json!({ "compatibility": "BACKWARD" }).to_string();

    let requests = [
        RegistryRequest::new(Method::PUT, "/config", compatibility.as_bytes()),
        RegistryRequest::new(Method::PUT, "/mode", br#"{"mode": "READWRITE"}"#),
        RegistryRequest::new(Method::DELETE, "/subjects/orders.eu-value", b""),
        RegistryRequest::new(Method::DELETE, "/subjects/orders.eu-value/versions/1", b""),
        RegistryRequest::post("/compatibility/subjects/orders.eu-value/versions/latest", b"{}"),
    ];

    for request in requests {
        let (status, body) = read(&registry.answer(&request));
        assert_eq!(
            (status, &body["error_code"]),
            (422, &json!(42205)),
            "{request:?}: {body}"
        );
    }
    Ok(())
}

#[test]
fn a_method_outside_the_interface_is_not_allowed() -> anyhow::Result<()> {
    let answer = registry()?.answer(&RegistryRequest::new(Method::OPTIONS, "/subjects", b""));

    let (status, body) = read(&answer);
    assert_eq!((status, &body["error_code"]), (405, &json!(405)), "{body}");
    Ok(())
}

#[test]
fn a_subject_in_a_path_is_percent_decoded() -> anyhow::Result<()> {
    let subjects = Subjects::new([(SubjectName::new("orders/eu value")?, Schema::avro(ORDER)?)])?;
    let registry = Registry::new(subjects);

    let answer = registry.answer(&RegistryRequest::get("/subjects/orders%2Feu%20value/versions/1"));

    let (status, body) = read(&answer);
    assert_eq!((status, &body["subject"]), (200, &json!("orders/eu value")), "{body}");
    Ok(())
}

#[test]
fn an_empty_registry_has_no_subjects() {
    let registry = Registry::new(Subjects::default());

    let subjects = registry.answer(&RegistryRequest::get("/subjects"));
    let schema = registry.answer(&RegistryRequest::get("/schemas/ids/1"));

    assert_eq!(read(&subjects), (200, json!([])));
    assert_eq!(read(&schema).0, 404);
}
