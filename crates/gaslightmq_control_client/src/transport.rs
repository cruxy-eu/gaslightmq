//! The IO of the client: HTTP, the WebSocket and a timer, from the transport of the target it builds for.
//!
//! Each transport has the same three: a `Transport` that posts a request and reads the answer, and opens a
//! `Socket` that sends and receives text, and a `sleep`. A `Transport` is made from the configuration of the client,
//! and holds whatever the transport needs for every call to come, such as whom a native client trusts.

#[cfg(all(feature = "wasm", target_arch = "wasm32"))]
mod browser;
#[cfg(all(feature = "native", not(target_arch = "wasm32")))]
mod native;

#[cfg(all(feature = "wasm", target_arch = "wasm32"))]
pub(crate) use browser::{Socket, Transport, sleep};
#[cfg(all(feature = "native", not(target_arch = "wasm32")))]
pub(crate) use native::{Socket, Transport, sleep};
