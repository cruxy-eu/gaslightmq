//! The value of a record reads from JSON text and writes back as a template writes it.

use gaslightmq_schema::{JsonError, JsonLimits, Number, NumberError, Value};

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
fn every_control_character_is_escaped_and_nothing_else() -> Result<(), JsonError> {
    let text = Value::from("\u{8}\u{c}\r\u{1f}\u{7f}\u{2028}");

    let json = text.to_json();

    // JSON demands the escape of U+0000 to U+001F, and of no other character: DEL and U+2028 stay as they are.
    assert_eq!(json, "\"\\b\\f\\r\\u001f\u{7f}\u{2028}\"");
    assert_eq!(Value::from_json(&json)?, text);
    Ok(())
}

#[test]
fn a_key_that_appears_twice_does_not_read() {
    // JSON leaves open what an object with a key twice means, so a value never holds one that it read.
    let error = Value::from_json(r#"{"id": 1, "amount": 2, "id": 3}"#).expect_err("a key twice");

    assert_eq!(error.to_string(), "not JSON at byte 23: the key \"id\" appears twice");
}

#[test]
fn numbers_read_and_write_as_they_are_written() -> Result<(), JsonError> {
    let text = "[-0,-0.0,0.5,1e3,1E+2,2.5e-7,-1.25E-3,18446744073709551616,-9223372036854775809,1234567890123456789012345678901234567890]";

    let numbers = Value::from_json(text)?;

    assert_eq!(numbers.to_json(), text);
    let Value::List(items) = numbers else { panic!("a list") };
    let number = |index: usize| match &items[index] {
        Value::Number(number) => number.clone(),
        other => panic!("{other:?} is no number"),
    };
    assert_eq!(number(0).as_i64(), Some(0));
    assert!(!number(3).is_whole());
    assert_eq!(number(3).to_f64(), 1000.0);
    assert_eq!(number(4).as_decimal(), None, "an exponent has no digits and decimals");
    // Past i64 and u64, a whole number keeps its digits, and 128 bits still read it.
    assert_eq!(number(7).as_i64(), None);
    assert_eq!(number(7).as_i128(), Some(18_446_744_073_709_551_616));
    assert_eq!(number(8).as_i128(), Some(-9_223_372_036_854_775_809));
    assert_eq!(number(9).as_i128(), None);
    assert_eq!(number(9).as_str(), "1234567890123456789012345678901234567890");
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
        ("-01", 2, "there is text after the value"),
        ("[00]", 2, "neither a comma nor the end of the array follows"),
        ("\"tab\there\"", 4, "a control character stands inside a string"),
        (r#""\ud83e""#, 7, "half a surrogate pair stands alone"),
        ("", 0, "the text ends before a value"),
        ("  ", 2, "the text ends before a value"),
        ("{} x", 3, "there is text after the value"),
        ("[x]", 1, "no value starts here"),
        ("nul", 0, "no value starts here"),
        ("[1,]", 3, "no value starts here"),
        ("-a", 0, "no number starts here"),
        ("1.", 0, "no number starts here"),
        ("1e+", 0, "no number starts here"),
        (
            r#"{"a":1 "b":2}"#,
            7,
            "neither a comma nor the end of the object follows",
        ),
        (r#"{"a" 1}"#, 5, "no colon follows the key"),
        (r"{1:2}", 1, "a key is not in quotes"),
        (r#""abc"#, 4, "the text ends inside a string"),
        (r#""\x""#, 2, "JSON has no such escape"),
        (r#""\u12""#, 3, "four hexadecimal digits do not follow"),
        (r#""\u12g4""#, 3, "four hexadecimal digits do not follow"),
        (r#""\udc00""#, 7, "half a surrogate pair stands alone"),
        (r#""\ud83e\u0041""#, 13, "half a surrogate pair stands alone"),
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

    assert_eq!(
        Value::from_json(&deep),
        Err(JsonError {
            at: 128,
            problem: "arrays and objects nest deeper than 128".to_owned()
        })
    );
    assert!(Value::from_json(&deepest).is_ok());
}

#[test]
fn the_nesting_of_json_is_a_limit_that_someone_sets() {
    let three = JsonLimits { nesting: 3 };

    assert!(Value::from_json_within(r#"{"a": [{"b": 1}]}"#, three).is_ok());
    assert_eq!(
        Value::from_json_within(r#"{"a": [{"b": [1]}]}"#, three),
        Err(JsonError {
            at: 13,
            problem: "arrays and objects nest deeper than 3".to_owned()
        })
    );
    assert_eq!(JsonLimits::default(), JsonLimits { nesting: 128 });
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
