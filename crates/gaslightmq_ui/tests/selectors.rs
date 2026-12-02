//! The selectors that someone saves from a filter: the name a new one starts with, the check of the name someone
//! types.

use gaslightmq_control_api::field::FieldValue;
use gaslightmq_control_api::kernel::{ApiKey, ClientId, TopicName};
use gaslightmq_control_api::prelude::*;
use gaslightmq_control_api::selector::{Conditions, Selector};
use gaslightmq_ui::TrafficFilter;
use gaslightmq_ui::names::NameCheck;
use gaslightmq_ui::selectors::SelectorNames;

#[test]
fn a_filter_saves_as_a_selector_named_after_what_it_tests_and_a_taken_name_takes_the_next_number() {
    let mut filter = TrafficFilter::default();
    filter.toggle(FieldValue::from(ClientId::new("order-ingest").unwrap()));
    filter.toggle(FieldValue::from(ApiKey::PRODUCE));
    filter.toggle(FieldValue::from(TopicName::new("orders.eu").unwrap()));

    let none_yet = SelectorNames::new(&[]);
    let first = none_yet.name_for(filter.conditions());
    assert_eq!(first, "produce-orders-eu-for-order-ingest");

    // Someone saved the filter before under that name.
    let saved = [Selector::new(first.clone(), filter.conditions().clone())];
    let names = SelectorNames::new(&saved);
    assert_eq!(
        names.name_for(filter.conditions()),
        "produce-orders-eu-for-order-ingest-2"
    );
    assert_eq!(
        names.check(first.as_str()),
        NameCheck::Taken(DefinitionRef::from(first.clone()))
    );
}

#[test]
fn a_filter_without_a_value_a_name_can_say_starts_as_a_selector() {
    let every_call = Conditions::new();

    assert_eq!(SelectorNames::new(&[]).name_for(&every_call), "selector");
}
