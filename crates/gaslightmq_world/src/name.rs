//! The name and the title of a world.

gaslightmq_resource::name!(WorldName, WorldNameError, "world name");

gaslightmq_resource::title! {
    /// It says what a world is, such as `The order cluster, with a hundred million orders`.
    /// A [`WorldDefinition`](crate::WorldDefinition) has it as an optional part, next to its [`WorldName`].
    WorldTitle, WorldTitleError, "world title"
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_name_keeps_its_text() {
        let name = WorldName::new("orders-world").unwrap();

        assert_eq!(name.as_str(), "orders-world");
        assert_eq!("orders-world".parse::<WorldName>(), Ok(name));
    }

    #[test]
    fn a_name_follows_the_rule_for_names() {
        assert_eq!(WorldName::new(""), Err(WorldNameError::Empty));
        assert_eq!(
            WorldName::new("Orders").unwrap_err().to_string(),
            "world name \"Orders\" holds 'O' at position 0, which is no lowercase letter, digit or hyphen"
        );
    }

    #[test]
    fn a_title_follows_the_rule_for_titles() {
        let title = WorldTitle::new("The order cluster, with a hundred million orders").unwrap();

        assert_eq!(title.as_str(), "The order cluster, with a hundred million orders");
        assert_eq!(
            WorldTitle::new(" Orders").unwrap_err().to_string(),
            "world title \" Orders\" starts or ends with white space"
        );
    }
}
