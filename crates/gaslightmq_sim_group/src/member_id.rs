//! The member IDs that a coordinator makes up.

use gaslightmq_kernel::prelude::*;

/// Makes up the member ID of a new member, as Kafka does: the client ID, or the group instance ID of a static member,
/// a dash, and a UUID.
///
/// Kafka takes a random UUID. These follow from how many IDs came before, so every run gives the same IDs.
#[derive(Debug, Clone, Default)]
pub(crate) struct MemberIds {
    made: u64,
}

impl MemberIds {
    /// The next member ID that starts with `prefix`, and that `taken` says nobody has.
    pub(crate) fn next(&mut self, prefix: &str, taken: impl Fn(&MemberId) -> bool) -> MemberId {
        loop {
            self.made = self.made.wrapping_add(1);
            let uuid = uuid(self.made);
            let id = MemberId::new(format!("{prefix}-{uuid}")).or_else(|_| MemberId::new(uuid));
            if let Ok(id) = id
                && !taken(&id)
            {
                return id;
            }
        }
    }

    /// The next member ID that is a UUID as Kafka writes its own: 22 characters of URL-safe base64, as a coordinator
    /// of the consumer protocol makes up for a member of version 0 that brings none.
    /// Kafka takes no UUID whose text starts with a dash, and this takes none either.
    pub(crate) fn next_uuid(&mut self, taken: impl Fn(&MemberId) -> bool) -> MemberId {
        loop {
            self.made = self.made.wrapping_add(1);
            let (high, low) = bits(self.made);
            let mut bytes = [0; 16];
            bytes[..8].copy_from_slice(&high.to_be_bytes());
            bytes[8..].copy_from_slice(&low.to_be_bytes());
            let text = base64_url(&bytes);
            if text.starts_with('-') {
                continue;
            }
            if let Ok(id) = MemberId::new(text)
                && !taken(&id)
            {
                return id;
            }
        }
    }
}

/// The 128 bits of a UUID made from `seed`, as two halves.
fn bits(seed: u64) -> (u64, u64) {
    let high = mix(seed);
    (high, mix(high ^ seed))
}

/// Bytes in URL-safe base64 without padding, as Kafka writes a UUID.
fn base64_url(bytes: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut text = String::new();
    for chunk in bytes.chunks(3) {
        let word = chunk.iter().enumerate().fold(0u32, |word, (index, byte)| {
            word | (u32::from(*byte) << (16 - 8 * index))
        });
        for index in 0..=chunk.len() {
            let sextet = (word >> (18 - 6 * index)) & 0x3F;
            text.push(char::from(ALPHABET[sextet as usize]));
        }
    }
    text
}

/// A UUID of version 4 in the text form of Java's `UUID.toString`, made from `seed`.
fn uuid(seed: u64) -> String {
    let (high, low) = bits(seed);
    let high = (high & !0xF000) | 0x4000;
    let low = (low & !(0b11 << 62)) | (0b10 << 62);
    format!(
        "{:08x}-{:04x}-{:04x}-{:04x}-{:012x}",
        high >> 32,
        (high >> 16) & 0xFFFF,
        high & 0xFFFF,
        low >> 48,
        low & 0xFFFF_FFFF_FFFF
    )
}

/// `SplitMix64`: spreads the bits of a counter over the whole word.
fn mix(seed: u64) -> u64 {
    let mut z = seed.wrapping_add(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_member_id_is_a_prefix_and_a_uuid_of_version_4() {
        let mut ids = MemberIds::default();
        let id = ids.next("consumer-payments-1", |_| false);
        let (prefix, uuid) = id.as_str().split_at("consumer-payments-1-".len());
        assert_eq!(prefix, "consumer-payments-1-");
        assert_eq!(uuid.len(), 36);
        assert_eq!(&uuid[14..15], "4");
        assert!(matches!(&uuid[19..20], "8" | "9" | "a" | "b"), "{uuid}");
    }

    #[test]
    fn the_ids_follow_from_those_before() {
        let mut first = MemberIds::default();
        let mut second = MemberIds::default();
        let one = first.next("", |_| false);
        assert_eq!(one, second.next("", |_| false));
        assert_ne!(one, first.next("", |_| false));
    }

    #[test]
    fn a_uuid_member_id_is_22_characters_of_url_safe_base64() {
        let mut ids = MemberIds::default();
        let id = ids.next_uuid(|_| false);
        assert_eq!(id.as_str().len(), 22);
        assert!(
            id.as_str()
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_'),
            "{id}"
        );
        assert_eq!(base64_url(b"foobarbazqux1234"), "Zm9vYmFyYmF6cXV4MTIzNA");
    }

    #[test]
    fn an_id_that_is_taken_is_skipped() {
        let mut ids = MemberIds::default();
        let taken = MemberIds::default().next("c", |_| false);
        assert_ne!(ids.next("c", |id| *id == taken), taken);
    }
}
