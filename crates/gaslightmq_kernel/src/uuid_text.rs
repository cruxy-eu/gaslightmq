//! The text form of the 16 bytes of a Kafka UUID: 22 characters of URL-safe base64 without padding,
//! as Kafka's own tools print a topic ID or a cluster ID.

use std::fmt::{self, Write};

/// How many characters the text has.
pub(crate) const TEXT_LEN: usize = 22;

/// What the text form is, as an error says it.
pub(crate) const TEXT_FORM: &str = "22 characters of URL-safe base64";

const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

/// Why a text is not the text form of 16 bytes. Each type that reads the form turns it into its own error.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum UuidTextFault {
    /// The text has no characters.
    Empty,
    /// The text has a character that URL-safe base64 does not have, at `position`, counted in characters from zero.
    InvalidCharacter { character: char, position: usize },
    /// The text is not 22 characters that stand for 16 bytes.
    Malformed,
}

/// The six bits that one character stands for.
fn sextet(character: char) -> Option<u8> {
    let byte = u8::try_from(character).ok()?;
    (0u8..)
        .zip(ALPHABET)
        .find_map(|(index, &letter)| (letter == byte).then_some(index))
}

/// Reads the 16 bytes of a text form.
pub(crate) fn read(text: &str) -> Result<[u8; 16], UuidTextFault> {
    if text.is_empty() {
        return Err(UuidTextFault::Empty);
    }
    let mut sextets = [0u8; TEXT_LEN];
    let mut count = 0;
    for (position, character) in text.chars().enumerate() {
        let bits = sextet(character).ok_or(UuidTextFault::InvalidCharacter { character, position })?;
        *sextets.get_mut(position).ok_or(UuidTextFault::Malformed)? = bits;
        count += 1;
    }
    // 22 characters carry 132 bits, and a UUID has 128: the last four bits are zero.
    if count != TEXT_LEN || sextets[TEXT_LEN - 1] & 0b1111 != 0 {
        return Err(UuidTextFault::Malformed);
    }

    let mut bytes = [0u8; 16];
    for (group, chunk) in sextets.chunks(4).enumerate() {
        let mut bits = 0u32;
        for index in 0..4 {
            bits = bits << 6 | u32::from(chunk.get(index).copied().unwrap_or(0));
        }
        let [_, first, second, third] = bits.to_be_bytes();
        for (index, byte) in [first, second, third].into_iter().enumerate() {
            if let Some(slot) = bytes.get_mut(group * 3 + index) {
                *slot = byte;
            }
        }
    }
    Ok(bytes)
}

/// Writes the text form of 16 bytes.
pub(crate) fn write(bytes: &[u8; 16], f: &mut fmt::Formatter<'_>) -> fmt::Result {
    for chunk in bytes.chunks(3) {
        let mut bits = 0u32;
        for index in 0..3 {
            bits = bits << 8 | u32::from(chunk.get(index).copied().unwrap_or(0));
        }
        // Three bytes give four characters, and the last byte gives two.
        for index in 0..=chunk.len() {
            let sextet = (bits >> (18 - 6 * index)) & 0b11_1111;
            f.write_char(char::from(ALPHABET[sextet as usize]))?;
        }
    }
    Ok(())
}
