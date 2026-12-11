//! `gmq health` against an address that it does not reach.

use tokio::process::Command;

/// The binary under test.
const GMQ: &str = env!("CARGO_BIN_EXE_gmq");

#[tokio::test]
async fn a_health_check_of_an_https_address_says_that_the_command_speaks_http_alone() -> anyhow::Result<()> {
    let health = Command::new(GMQ)
        .args(["health", "--control", "https://gaslight.example.com"])
        .output()
        .await?;

    assert!(!health.status.success());
    assert_eq!(String::from_utf8(health.stdout)?, "");
    let said = String::from_utf8(health.stderr)?;
    assert!(
        said.contains(
            "the control plane is unreachable: https://gaslight.example.com/ is an https address, and this client \
             speaks https in a browser alone: name the http address that the control plane listens on"
        ),
        "{said}"
    );
    Ok(())
}
