//! A property of a broker of Kafka, as the table of [`crate::kafka_properties`] holds every one of them.

use crate::kafka_properties::KAFKA_PROPERTIES;

/// A property of a broker of Kafka 4.4, as a broker that sets nothing describes it.
///
/// A broker of Kafka tells the value of a property, where the value comes from and what the property falls back to.
/// All of that follows from what its `server.properties` sets and from the defaults, so the table holds the default
/// and nothing that differs from one cluster to the next.
#[derive(Debug)]
pub(crate) struct KafkaProperty {
    pub(crate) name: &'static str,
    /// The type of the value, as `DescribeConfigs` numbers it.
    pub(crate) config_type: i8,
    /// The default as Kafka writes it. `None` for a property that Kafka gives none.
    pub(crate) default: Option<&'static str>,
    /// Whether Kafka keeps the value to itself, as it does with a password.
    pub(crate) sensitive: bool,
    /// Whether nobody can change the property while the cluster runs.
    pub(crate) read_only: bool,
    /// What Kafka says about the property.
    pub(crate) documentation: &'static str,
}

/// The property that Kafka writes as `name`, if a broker of Kafka has one.
pub(crate) fn kafka_property(name: &str) -> Option<&'static KafkaProperty> {
    // The table is in the order of the names.
    let found = KAFKA_PROPERTIES
        .binary_search_by(|property| property.name.cmp(name))
        .ok()?;
    KAFKA_PROPERTIES.get(found)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_table_holds_each_property_once_in_the_order_of_the_names() {
        let names: Vec<&str> = KAFKA_PROPERTIES.iter().map(|property| property.name).collect();
        let mut in_order = names.clone();
        in_order.sort_unstable();
        in_order.dedup();

        assert_eq!(names, in_order);
    }

    #[test]
    fn a_property_is_found_by_its_name() {
        for property in KAFKA_PROPERTIES {
            assert_eq!(
                kafka_property(property.name).map(|found| found.name),
                Some(property.name)
            );
        }
        assert!(kafka_property("no.such.property").is_none());
    }

    #[test]
    fn kafka_keeps_a_password_to_itself_and_gives_it_no_default() {
        let password = kafka_property("ssl.keystore.password").expect("a property of a broker of Kafka");

        assert!(password.sensitive);
        assert_eq!(password.default, None);
    }
}
