//! Where the control plane of a page is: the origin that the browser loaded the page from.
//!
//! The control server serves the UI and `/api/…` on one origin, and so does a reverse proxy in front of it that
//! holds a certificate. The page of `https://gaslight.example.com/rules` therefore has the control plane
//! `https://gaslight.example.com`, and its live stream is encrypted as the page is.

use gaslightmq_control_client::{ControlPlaneAddress, ControlPlaneAddressError};

/// The control plane of a page that the browser loaded from `origin`: the scheme, the host and the port of the page.
///
/// ```
/// use gaslightmq_ui::{PageAddressError, control_plane_of};
///
/// // A page of the control server itself, and one behind a reverse proxy that encrypts.
/// assert_eq!(control_plane_of("http://127.0.0.1:7092")?.to_string(), "http://127.0.0.1:7092/");
/// assert!(control_plane_of("https://gaslight.example.com")?.is_encrypted());
/// # Ok::<(), PageAddressError>(())
/// ```
///
/// # Errors
///
/// [`PageAddressError::NotAControlPlane`] when `origin` is no address that a control plane can have.
pub fn control_plane_of(origin: &str) -> Result<ControlPlaneAddress, PageAddressError> {
    origin
        .parse()
        .map_err(|error: ControlPlaneAddressError| PageAddressError::NotAControlPlane { error })
}

/// Why a page has no control plane: the UI opens no live stream, and shows this error in place of its views.
///
/// ```
/// use gaslightmq_control_client::ControlPlaneAddressError;
/// use gaslightmq_ui::{PageAddressError, control_plane_of};
///
/// let error = control_plane_of("moz-extension://4be0643f").expect_err("no control plane serves an extension");
/// assert_eq!(
///     error,
///     PageAddressError::NotAControlPlane {
///         error: ControlPlaneAddressError::WrongScheme { input: "moz-extension://4be0643f".to_owned() },
///     }
/// );
/// assert_eq!(
///     error.to_string(),
///     "the page has no address that a control plane can have: \
///      control plane address \"moz-extension://4be0643f\": the scheme is neither http nor https"
/// );
/// ```
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum PageAddressError {
    /// The origin of the page is no address of a control plane. `error` says what is wrong with it.
    #[error("the page has no address that a control plane can have: {error}")]
    NotAControlPlane { error: ControlPlaneAddressError },
}
