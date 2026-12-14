//! The images that the programs of a test run from.

use std::fmt;
use std::str::FromStr;

/// The image of a program that a test runs, as `repository:tag`, with the digest of its content after it when it is
/// pinned: `apache/kafka:4.4.0@sha256:833b…`.
///
/// The crate has an image for each program it runs, at a version that it pins by its digest, so a tag that someone
/// moves does not change what a test runs.
///
/// ```
/// use gaslightmq_test_clients::ContainerImage;
///
/// let kcat = ContainerImage::kcat();
/// assert_eq!(kcat.repository(), "confluentinc/cp-kcat");
/// assert_eq!(kcat.tag(), "8.2.5");
/// assert!(kcat.digest().is_some());
///
/// let built: ContainerImage = "ghcr.io/cruxy-eu/gaslightmq:latest".parse()?;
/// assert_eq!(built.to_string(), "ghcr.io/cruxy-eu/gaslightmq:latest");
/// assert_eq!(built.digest(), None);
/// # Ok::<(), gaslightmq_test_clients::ContainerImageError>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ContainerImage {
    repository: String,
    tag: String,
    digest: Option<String>,
}

impl ContainerImage {
    /// The environment variable that names the image of GaslightMQ for a whole test run, as
    /// `gaslightmq_testcontainers` reads it: `just test-clients` names the image that `just image` builds.
    pub const GASLIGHTMQ_VARIABLE: &'static str = "GASLIGHTMQ_IMAGE";

    /// The repository that the releases of GaslightMQ are published to.
    const GASLIGHTMQ_REPOSITORY: &'static str = "ghcr.io/cruxy-eu/gaslightmq";

    /// kcat 1.7.1, built with Avro and JSON, on librdkafka 1.8.2, with a shell and `curl` next to it, for both
    /// processors that the tests run on: its repository, its tag and its digest.
    const KCAT: [&'static str; 3] = [
        "confluentinc/cp-kcat",
        "8.2.5",
        "sha256:b2529688d209dcd7f18cff27c5352020b4f3338c3d20924f108e7da3365db07d",
    ];

    /// Apache Kafka on the JVM, with the tools of its `bin/`, at the version that the workspace tests against: its
    /// repository, its tag and its digest.
    const KAFKA: [&'static str; 3] = [
        "apache/kafka",
        "4.4.0",
        "sha256:833b867a9585a141da455dc2b57431c65cbccb27f11c91f694444cca9f777e0f",
    ];

    /// The image of kcat, which holds what the reader of an example types besides `gmq`: `kcat`, `curl` and a shell.
    pub fn kcat() -> Self {
        Self::pinned(Self::KCAT)
    }

    /// The image of Apache Kafka, whose tools are the verifiable consumer and the verifiable producer. Its version is
    /// the one of the brokers of `gaslightmq_test_kafka`, so the tools are the clients of the Kafka that the broker
    /// imitates.
    pub fn kafka() -> Self {
        Self::pinned(Self::KAFKA)
    }

    /// The image of a repository, a tag and the digest that pins it.
    fn pinned([repository, tag, digest]: [&str; 3]) -> Self {
        Self {
            repository: repository.to_owned(),
            tag: tag.to_owned(),
            digest: Some(digest.to_owned()),
        }
    }

    /// The image of the release of GaslightMQ that this crate belongs to.
    pub fn gaslightmq() -> Self {
        Self {
            repository: Self::GASLIGHTMQ_REPOSITORY.to_owned(),
            tag: env!("CARGO_PKG_VERSION").to_owned(),
            digest: None,
        }
    }

    /// The name without the tag, with the registry in front when the image names one.
    pub fn repository(&self) -> &str {
        &self.repository
    }

    pub fn tag(&self) -> &str {
        &self.tag
    }

    /// The digest of the content that the image is pinned to, such as `sha256:833b…`, or `None` for an image that
    /// its tag alone names.
    pub fn digest(&self) -> Option<&str> {
        self.digest.as_deref()
    }
}

/// The characters of a registry, a repository, a tag and a digest.
fn is_allowed(character: char) -> bool {
    character.is_ascii_alphanumeric() || matches!(character, '.' | '_' | '-' | '/' | ':')
}

impl FromStr for ContainerImage {
    type Err = ContainerImageError;

    /// Reads `repository:tag`, or `repository:tag@digest`. The tag stands after the last `:` of the part before the
    /// digest, so a registry may name its port.
    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let input = || text.to_owned();
        let (named, digest) = match text.split_once('@') {
            Some((named, digest)) => (named, Some(digest)),
            None => (text, None),
        };
        let (repository, tag) = match named.rsplit_once(':') {
            // A `/` after the last `:` belongs to a repository behind a registry with a port, and no tag follows.
            Some((repository, tag)) if !tag.contains('/') => (repository, tag),
            _ => return Err(ContainerImageError::MissingTag { input: input() }),
        };
        if repository.is_empty() {
            return Err(ContainerImageError::MissingRepository { input: input() });
        }
        if tag.is_empty() {
            return Err(ContainerImageError::MissingTag { input: input() });
        }
        if digest.is_some_and(str::is_empty) {
            return Err(ContainerImageError::MissingDigest { input: input() });
        }
        let characters = repository
            .chars()
            .chain(tag.chars())
            .chain(digest.unwrap_or_default().chars());
        if let Some(character) = characters.into_iter().find(|character| !is_allowed(*character)) {
            return Err(ContainerImageError::InvalidCharacter {
                input: input(),
                character,
            });
        }
        Ok(Self {
            repository: repository.to_owned(),
            tag: tag.to_owned(),
            digest: digest.map(str::to_owned),
        })
    }
}

impl fmt::Display for ContainerImage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.repository, self.tag)?;
        match &self.digest {
            Some(digest) => write!(f, "@{digest}"),
            None => Ok(()),
        }
    }
}

/// Why a text is not a [`ContainerImage`].
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ContainerImageError {
    /// Nothing stands before the tag.
    #[error("invalid image `{input}`: missing repository, expected repository:tag")]
    MissingRepository { input: String },
    /// The text names no tag, so it does not say which version to run.
    #[error("invalid image `{input}`: missing tag, expected repository:tag")]
    MissingTag { input: String },
    /// Nothing stands after the `@`.
    #[error("invalid image `{input}`: missing digest after `@`, expected repository:tag@digest")]
    MissingDigest { input: String },
    /// The text holds a character that no image name holds.
    #[error("invalid image `{input}`: an image name cannot hold {character:?}")]
    InvalidCharacter { input: String, character: char },
}

#[cfg(test)]
mod tests {
    use gaslightmq_test_kafka::KafkaImage;

    use super::*;

    #[test]
    fn the_tools_of_kafka_are_those_of_the_version_that_the_workspace_tests_against() {
        assert_eq!(ContainerImage::kafka().tag(), KafkaImage::TAG);
    }

    #[test]
    fn every_image_of_a_third_party_is_pinned_to_its_content_and_reads_back_from_its_text_form() {
        for image in [ContainerImage::kcat(), ContainerImage::kafka()] {
            let digest = image.digest().unwrap_or_else(|| panic!("{image} names no digest"));

            assert!(digest.starts_with("sha256:"), "{image}");
            assert_eq!(image.to_string().parse(), Ok(image));
        }
    }

    #[test]
    fn the_image_of_gaslightmq_is_the_release_of_this_crate() {
        assert_eq!(
            ContainerImage::gaslightmq().to_string(),
            format!("ghcr.io/cruxy-eu/gaslightmq:{}", env!("CARGO_PKG_VERSION"))
        );
    }

    #[test]
    fn an_image_reads_back_from_its_text_form() {
        for text in [
            "ghcr.io/cruxy-eu/gaslightmq:latest",
            "localhost:5000/gaslightmq:latest",
            "apache/kafka:4.4.0@sha256:833b867a",
        ] {
            let image: ContainerImage = text.parse().unwrap();

            assert_eq!(image.to_string(), text);
        }
    }

    #[test]
    fn a_registry_may_name_its_port() {
        let image: ContainerImage = "localhost:5000/gaslightmq:latest".parse().unwrap();

        assert_eq!(image.repository(), "localhost:5000/gaslightmq");
        assert_eq!(image.tag(), "latest");
    }

    #[test]
    fn a_text_that_is_no_image_says_what_is_missing() {
        let missing_tag = |input: &str| ContainerImageError::MissingTag {
            input: input.to_owned(),
        };

        assert_eq!(
            "apache/kafka".parse::<ContainerImage>(),
            Err(missing_tag("apache/kafka"))
        );
        assert_eq!(
            "localhost:5000/kafka".parse::<ContainerImage>(),
            Err(missing_tag("localhost:5000/kafka"))
        );
        assert_eq!(
            ":latest".parse::<ContainerImage>().unwrap_err().to_string(),
            "invalid image `:latest`: missing repository, expected repository:tag"
        );
        assert_eq!(
            "apache/kafka:4.4.0@".parse::<ContainerImage>().unwrap_err().to_string(),
            "invalid image `apache/kafka:4.4.0@`: missing digest after `@`, expected repository:tag@digest"
        );
        assert_eq!(
            "apache kafka:4.4.0".parse::<ContainerImage>().unwrap_err().to_string(),
            "invalid image `apache kafka:4.4.0`: an image name cannot hold ' '"
        );
    }
}
