//! The IO of the client: HTTP, the WebSocket and a timer, from the transport of the target it builds for.
//!
//! Each transport has the same three: an `Http` that posts a request and reads the answer,
//! a `Socket` that sends and receives text, and a `sleep`.
//! Each also says whether it `ENCRYPTS`: whether it reaches a control plane at an `https` address.

#[cfg(all(feature = "wasm", target_arch = "wasm32"))]
mod browser;
#[cfg(all(feature = "native", not(target_arch = "wasm32")))]
mod native;

#[cfg(all(feature = "wasm", target_arch = "wasm32"))]
pub(crate) use browser::{ENCRYPTS, Http, Socket, sleep};
#[cfg(all(feature = "native", not(target_arch = "wasm32")))]
pub(crate) use native::{ENCRYPTS, Http, Socket, sleep};
