//! The subjects of a World get the IDs of their schemas from the subjects alone.

#![cfg(feature = "json")]

use gaslightmq_schema::{Schema, SchemaId, SubjectName, SubjectNameError, Subjects, SubjectsError};

fn schema(text: &str) -> Schema {
    Schema::json(text).expect("a JSON Schema")
}

fn order() -> Schema {
    schema(r#"{"type": "object", "properties": {"id": {"type": "string"}}}"#)
}

fn payment() -> Schema {
    schema(r#"{"type": "object", "properties": {"amount": {"type": "number"}}}"#)
}

fn shipment() -> Schema {
    schema(r#"{"type": "object", "properties": {"carrier": {"type": "string"}}}"#)
}

fn ids(subjects: &Subjects) -> Vec<(String, u32)> {
    subjects
        .iter()
        .map(|subject| (subject.name().to_string(), subject.id().get()))
        .collect()
}

#[test]
fn subjects_take_ids_in_the_order_of_their_names() -> Result<(), SubjectsError> {
    let subjects = Subjects::new([
        (SubjectName::value_of("shipments"), shipment()),
        (SubjectName::value_of("payments"), payment()),
        (SubjectName::value_of("orders.us"), order()),
        (SubjectName::value_of("orders.eu"), order()),
        // A capital letter comes before every lower-case one, byte by byte.
        (SubjectName::value_of("Zones"), shipment()),
    ])?;

    assert_eq!(
        ids(&subjects),
        [
            ("Zones-value".to_owned(), 1),
            ("orders.eu-value".to_owned(), 2),
            ("orders.us-value".to_owned(), 2),
            ("payments-value".to_owned(), 3),
            ("shipments-value".to_owned(), 1),
        ]
    );
    Ok(())
}

#[test]
fn the_same_subjects_get_the_same_ids_in_any_order() -> Result<(), SubjectsError> {
    let forward = Subjects::new([
        (SubjectName::value_of("orders"), order()),
        (SubjectName::value_of("payments"), payment()),
    ])?;
    let backward = Subjects::new([
        (SubjectName::value_of("payments"), payment()),
        (SubjectName::value_of("orders"), order()),
    ])?;

    assert_eq!(forward, backward);
    Ok(())
}

#[test]
fn the_same_schema_in_other_spacing_shares_an_id() -> Result<(), SubjectsError> {
    let subjects = Subjects::new([
        (SubjectName::value_of("orders.eu"), order()),
        (
            SubjectName::value_of("orders.us"),
            schema(r#"{"properties":{"id":{"type":"string"}},"type":"object"}"#),
        ),
    ])?;

    assert_eq!(
        ids(&subjects),
        [("orders.eu-value".to_owned(), 1), ("orders.us-value".to_owned(), 1)]
    );
    Ok(())
}

#[test]
fn a_subject_and_a_schema_are_found_by_name_and_by_id() -> Result<(), SubjectsError> {
    let subjects = Subjects::new([
        (SubjectName::value_of("orders.eu"), order()),
        (SubjectName::value_of("orders.us"), order()),
        (SubjectName::value_of("payments"), payment()),
    ])?;

    let payments = subjects
        .get(&SubjectName::value_of("payments"))
        .expect("the subject of payments");
    let sharing: Vec<&str> = subjects
        .with_id(SchemaId::from(1))
        .map(|subject| subject.name().as_str())
        .collect();

    assert_eq!(payments.id(), SchemaId::from(2));
    assert_eq!(payments.schema(), &payment());
    assert_eq!(subjects.schema(SchemaId::from(1)), Some(&order()));
    assert_eq!(subjects.schema(SchemaId::from(3)), None);
    assert_eq!(sharing, ["orders.eu-value", "orders.us-value"]);
    assert_eq!(subjects.get(&SubjectName::value_of("shipments")), None);
    Ok(())
}

#[test]
fn two_topics_that_name_one_subject_name_one_schema() {
    let subject = SubjectName::new("orders").expect("a subject name");

    let same = Subjects::new([(subject.clone(), order()), (subject.clone(), order())]);
    let different = Subjects::new([(subject.clone(), order()), (subject.clone(), payment())]);

    assert_eq!(same.map(|subjects| subjects.len()), Ok(1));
    assert_eq!(different, Err(SubjectsError { subject }));
    assert_eq!(
        Subjects::new([
            (SubjectName::value_of("orders"), order()),
            (SubjectName::value_of("orders"), payment())
        ])
        .expect_err("two schemas")
        .to_string(),
        "the subject `orders-value` has two different schemas"
    );
}

#[test]
fn a_subject_name_is_not_empty() {
    assert_eq!(SubjectName::new(""), Err(SubjectNameError::Empty));
    assert!(Subjects::new([]).is_ok_and(|subjects| subjects.is_empty()));
}
