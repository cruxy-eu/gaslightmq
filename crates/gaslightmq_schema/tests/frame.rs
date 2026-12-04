//! The frame that the clients of a schema registry read in front of a record.

use gaslightmq_schema::{Format, FormatError, Frame, FrameError, SchemaId};

#[test]
fn a_frame_is_a_zero_byte_and_the_id_with_the_highest_byte_first() {
    let mut record = Vec::new();

    Frame::new(SchemaId::from(0x0102_0304)).write(&mut record);

    assert_eq!(record, [0x00, 0x01, 0x02, 0x03, 0x04]);
}

#[test]
fn a_frame_reads_back_with_the_rest_of_the_record() -> Result<(), FrameError> {
    let record = b"\0\0\0\0\x07{\"id\":\"order-0\"}";

    let (frame, body) = Frame::read(Format::Json, record)?;

    assert_eq!(frame, Frame::new(SchemaId::from(7)));
    assert_eq!(body, b"{\"id\":\"order-0\"}");
    Ok(())
}

#[test]
fn a_record_without_a_frame_says_so() {
    assert_eq!(
        Frame::read(Format::Json, b"\0\0\x01"),
        Err(FrameError::TooShort { length: 3 })
    );
    assert_eq!(
        Frame::read(Format::Json, b"{\"id\":1}"),
        Err(FrameError::NoMagicByte { first: b'{' })
    );
    assert_eq!(
        FrameError::NoMagicByte { first: b'{' }.to_string(),
        "a record that starts with the byte 123 has no frame of a schema, which starts with 0"
    );
}

#[test]
fn a_format_reads_from_its_word() {
    assert_eq!("json".parse(), Ok(Format::Json));
    assert_eq!(Format::Json.to_string(), "json");
    assert_eq!("xml".parse::<Format>(), Err(FormatError { text: "xml".to_owned() }));
}

#[cfg(feature = "avro")]
#[test]
fn avro_reads_from_its_word() {
    assert_eq!("avro".parse(), Ok(Format::Avro));
    assert_eq!(Format::Avro.to_string(), "avro");
}

#[cfg(feature = "protobuf")]
#[test]
fn protobuf_reads_from_its_word_and_its_frame_holds_a_place() -> Result<(), FrameError> {
    use gaslightmq_schema::MessagePlace;

    assert_eq!("protobuf".parse(), Ok(Format::Protobuf));
    assert_eq!(Format::Protobuf.to_string(), "protobuf");

    let mut record = Vec::new();
    Frame::of_message(SchemaId::from(3), MessagePlace::new(2, [0, 1])).write(&mut record);
    record.push(0x08);
    // Three indexes, 2, 0 and 1, each in zigzag form.
    assert_eq!(record, [0, 0, 0, 0, 3, 6, 4, 0, 2, 0x08]);

    let (frame, body) = Frame::read(Format::Protobuf, &record)?;
    assert_eq!(frame.message().map(MessagePlace::indexes), Some(&[2, 0, 1][..]));
    assert_eq!(body, [0x08]);
    Ok(())
}
