//! Where the control plane of a page is: the UI reads it from the origin that the browser loaded the page from.
//!
//! The tests hand over the origin as the browser writes it. No browser and no server take part.

use gaslightmq_control_client::{ControlPlaneAddress, ControlPlaneAddressError};
use gaslightmq_ui::{PageAddressError, control_plane_of};

#[test]
fn a_page_of_the_control_server_has_the_control_plane_of_its_origin() -> Result<(), PageAddressError> {
    let address = control_plane_of("http://127.0.0.1:7092")?;

    assert_eq!(
        address,
        ControlPlaneAddress::from(std::net::SocketAddr::from(([127, 0, 0, 1], 7092)))
    );
    assert!(!address.is_encrypted());
    Ok(())
}

#[test]
fn a_page_behind_a_reverse_proxy_that_encrypts_has_an_encrypted_control_plane() -> Result<(), PageAddressError> {
    let address = control_plane_of("https://gaslight.example.com")?;

    assert_eq!(address.to_string(), "https://gaslight.example.com/");
    assert!(address.is_encrypted());
    Ok(())
}

#[test]
fn a_page_on_a_port_of_its_own_keeps_the_port() -> Result<(), PageAddressError> {
    let address = control_plane_of("https://gaslight.example.com:8443")?;

    assert_eq!(address.to_string(), "https://gaslight.example.com:8443/");
    Ok(())
}

#[test]
fn a_file_that_someone_opened_has_no_control_plane_and_the_error_says_why() {
    // The browser writes the origin of a page that it loaded from a file as `null`.
    let error = control_plane_of("null").expect_err("a file has no control plane");

    assert!(
        matches!(
            &error,
            PageAddressError::NotAControlPlane {
                error: ControlPlaneAddressError::Malformed { input, .. }
            } if input == "null"
        ),
        "{error}"
    );
    // What is wrong with the text `null` is what the reader of URLs said, so the test holds none of it.
    assert!(
        error
            .to_string()
            .starts_with("the page has no address that a control plane can have: control plane address \"null\": "),
        "{error}"
    );
}

#[test]
fn a_browser_that_names_no_origin_has_no_control_plane() {
    let error = control_plane_of("").expect_err("no origin is no control plane");

    assert!(
        matches!(
            &error,
            PageAddressError::NotAControlPlane {
                error: ControlPlaneAddressError::Malformed { input, .. }
            } if input.is_empty()
        ),
        "{error}"
    );
}

#[test]
fn a_page_of_another_scheme_has_no_control_plane() {
    let error = control_plane_of("moz-extension://4be0643f").expect_err("no control plane serves an extension");

    assert_eq!(
        error,
        PageAddressError::NotAControlPlane {
            error: ControlPlaneAddressError::WrongScheme {
                input: "moz-extension://4be0643f".to_owned()
            }
        }
    );
    assert_eq!(
        error.to_string(),
        "the page has no address that a control plane can have: \
         control plane address \"moz-extension://4be0643f\": the scheme is neither http nor https"
    );
}
