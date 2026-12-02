//! The colour of each client: one of a small palette, the same wherever the client shows and in every tab.

/// The colour of a client, by its client ID: one of [`ClientColor::COUNT`] colours of the theme.
///
/// The colour follows from the client ID alone, so a client keeps it in every view, in every tab and after a reload,
/// without anyone keeping a list. Two clients can share a colour when there are more clients than colours.
///
/// ```
/// use gaslightmq_ui::clients::ClientColor;
///
/// let order_ingest = ClientColor::of("order-ingest");
/// assert_eq!(order_ingest, ClientColor::of("order-ingest"), "the same client has the same colour");
/// assert!(order_ingest.place() < ClientColor::COUNT);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ClientColor {
    place: usize,
}

impl ClientColor {
    /// How many colours the theme has for clients.
    pub const COUNT: usize = 8;

    /// The colour of the client with `client_id`.
    pub fn of(client_id: &str) -> Self {
        // FNV-1a: the same text gives the same number on every platform and in every build.
        const OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
        const PRIME: u64 = 0x0100_0000_01b3;
        let hash = client_id
            .bytes()
            .fold(OFFSET, |hash, byte| (hash ^ u64::from(byte)).wrapping_mul(PRIME));
        let count = Self::COUNT as u64;
        Self {
            place: usize::try_from(hash % count).unwrap_or_default(),
        }
    }

    /// The place of the colour in the palette of the theme, from 0.
    pub const fn place(self) -> usize {
        self.place
    }
}
