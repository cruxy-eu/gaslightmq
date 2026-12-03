//! The value of a record reads from JSON text and writes back as a template writes it.

use gaslightmq_schema::{JsonError, Number, NumberError, Value};

#[test]
fn json_text_reads_and_writes_back_compact() -> Result<(), JsonError> {
    let text =
        r#"{ "id": "order-17", "amount": 129.50, "tags": ["a", "b"], "paid": true, "note": null, "rate": -1.5e3 }"#;

    let order = Value::from_json(text)?;

    assert_eq!(
        order,
        Value::object([
            ("id", Value::from("order-17")),
            ("amount", Value::from(Number::decimal(12950, 2))),
            ("tags", Value::list([Value::from("a"), Value::from("b")])),
            ("paid", Value::from(true)),
            ("note", Value::Null),
            ("rate", Value::from("-1.5e3".parse::<Number>().expect("a number"))),
        ])
    );
    assert_eq!(
        order.to_json(),
        r#"{"id":"order-17","amount":129.50,"tags":["a","b"],"paid":true,"note":null,"rate":-1.5e3}"#
    );
    assert_eq!(Value::from_json(&order.to_json())?, order);
    Ok(())
}

#[test]
fn an_object_keeps_the_order_of_its_keys() -> Result<(), JsonError> {
    let order = Value::from_json(r#"{"z": 1, "a": 2, "m": 3}"#)?;

    assert_eq!(order.to_json(), r#"{"z":1,"a":2,"m":3}"#);
    Ok(())
}

#[test]
fn a_string_has_the_escapes_that_json_demands_and_no_others() -> Result<(), JsonError> {
    let text = Value::from("quote \" backslash \\ slash / tab \t line \n bell \u{7} é 🦀");

    let json = text.to_json();

    assert_eq!(
        json,
        "\"quote \\\" backslash \\\\ slash / tab \\t line \\n bell \\u0007 é 🦀\""
    );
    assert_eq!(Value::from_json(&json)?, text);
    assert_eq!(Value::from_json(r#""\u00e9\ud83e\udd80\/""#)?, Value::from("é🦀/"));
    Ok(())
}

#[test]
fn bytes_write_as_one_character_for_each_byte() {
    let bytes = Value::Bytes(vec![0x00, 0x41, 0xff]);

    assert_eq!(bytes.to_json(), "\"\\u0000A\u{ff}\"");
}

#[test]
fn text_that_is_no_json_says_where_it_stops() {
    let cases = [
        (r#"{"id": "order-17",}"#, 18, "a key is not in quotes"),
        (r#"{"id": 1, "id": 2}"#, 10, "the key \"id\" appears twice"),
        ("[1, 2", 5, "neither a comma nor the end of the array follows"),
        ("01", 1, "there is text after the value"),
        ("\"tab\there\"", 4, "a control character stands inside a string"),
        (r#""\ud83e""#, 7, "half a surrogate pair stands alone"),
        ("", 0, "the text ends before a value"),
    ];

    for (text, at, problem) in cases {
        let error = Value::from_json(text).expect_err(text);

        assert_eq!(
            error,
            JsonError {
                at,
                problem: problem.to_owned()
            },
            "{text}"
        );
    }
    assert_eq!(
        Value::from_json(r#"{"id" 1}"#).expect_err("no colon").to_string(),
        "not JSON at byte 6: no colon follows the key"
    );
}

#[test]
fn json_that_nests_too_deep_does_not_read() {
    let deep = format!("{}{}", "[".repeat(129), "]".repeat(129));
    let deepest = format!("{}{}", "[".repeat(128), "]".repeat(128));

    assert!(Value::from_json(&deep).is_err());
    assert!(Value::from_json(&deepest).is_ok());
}

#[test]
fn a_number_keeps_its_text() -> Result<(), NumberError> {
    assert_eq!(Number::decimal(5, 2).as_str(), "0.05");
    assert_eq!(Number::decimal(-73272, 2).as_str(), "-732.72");
    assert_eq!(Number::decimal(493, 0).as_str(), "493");
    assert_eq!(Number::try_from(732.72)?.as_str(), "732.72");
    assert_eq!("168.17".parse::<Number>()?.as_decimal(), Some((16817, 2)));
    assert_eq!("493".parse::<Number>()?.as_i64(), Some(493));
    assert_eq!("4.0".parse::<Number>()?.as_i64(), None);
    assert!(matches!(
        Number::try_from(f64::INFINITY),
        Err(NumberError::NotFinite { .. })
    ));
    for not_a_number in ["", "-", "01", "1.", ".5", "1e", "+1", "0x10", "NaN"] {
        assert_eq!(
            not_a_number.parse::<Number>(),
            Err(NumberError::NotANumber {
                text: not_a_number.to_owned()
            })
        );
    }
    Ok(())
}
