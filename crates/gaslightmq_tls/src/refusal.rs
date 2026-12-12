//! What was wrong with a certificate that a client refused.

use std::any::Any;
use std::error::Error;
use std::io;

/// What was wrong with the certificate of the other side, when that is why a connection failed.
///
/// It reads `failure` and every cause that it holds, also the error inside an error of the system.
/// It returns the words of the library of TLS: no authority that the client trusts signed the certificate, it is not
/// valid now, or it names another host. It returns nothing when the connection failed for another reason.
pub fn certificate_refusal<E: Error + 'static>(failure: &E) -> Option<String> {
    let failure_itself: &dyn Any = failure;
    if let Some(refused) = failure_itself.downcast_ref::<rustls::Error>() {
        return wrong_with_the_certificate(refused);
    }
    let mut causes = Vec::new();
    causes.extend(failure.source());
    if let Some(system) = failure_itself.downcast_ref::<io::Error>()
        && let Some(inside) = system.get_ref()
    {
        causes.push(inside);
    }
    while let Some(cause) = causes.pop() {
        if let Some(refused) = cause.downcast_ref::<rustls::Error>()
            && let Some(wrong) = wrong_with_the_certificate(refused)
        {
            return Some(wrong);
        }
        // An error of the system holds the error of the library inside, and names no cause of its own.
        if let Some(system) = cause.downcast_ref::<io::Error>()
            && let Some(inside) = system.get_ref()
        {
            causes.push(inside);
        }
        causes.extend(cause.source());
    }
    None
}

/// What was wrong with the certificate, when `error` says that the client refused it.
fn wrong_with_the_certificate(error: &rustls::Error) -> Option<String> {
    matches!(error, rustls::Error::InvalidCertificate(_)).then(|| error.to_string())
}
