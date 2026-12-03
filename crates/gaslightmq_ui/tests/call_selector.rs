//! A selector built from one call: the fields that start ticked, the conditions of what someone ticks, and a value
//! generalised into a pattern.

use gaslightmq_control_api::call::{Call, CallId, CallTiming, Delivered, Explanation, RuleExplanation};
use gaslightmq_control_api::clock::Instant;
use gaslightmq_control_api::field::{ConnectionNumber, Field, FieldValue, Fields};
use gaslightmq_control_api::kernel::{ApiKey, ClientId, TopicName};
use gaslightmq_control_api::selector::{Condition, Conditions, Glob};
use gaslightmq_ui::UiConfiguration;
use gaslightmq_ui::call_selector::{CallField, SelectorFromCall};

#[test]
fn a_call_starts_a_selector_of_its_api_client_and_topic_and_its_topic_generalises_into_the_pattern_of_its_region() {
    let ingest = ClientId::new("order-ingest").unwrap();
    let orders_eu = TopicName::new("orders.eu").unwrap();
    let picked = Call::new(
        CallId::new(1).unwrap(),
        Fields::new()
            .with(ConnectionNumber::new(7))
            .with(ingest.clone())
            .with(ApiKey::PRODUCE)
            .with_part(orders_eu.clone())
            .without_truth(),
        Delivered::Nothing,
        Explanation::new(Vec::<RuleExplanation>::new()).unwrap(),
        CallTiming::arrived(Instant::ZERO),
    )
    .unwrap();
    let configuration = UiConfiguration::default();
    let mut building = SelectorFromCall::new(
        picked,
        &configuration.selector_ticked_first,
        &configuration.pattern_separators,
    );

    // As configured by default, the API, the client ID and the topic start ticked; the connection does not.
    let ticked: Vec<Field> = building
        .fields()
        .iter()
        .filter(|field| field.is_ticked())
        .map(CallField::field)
        .collect();
    assert_eq!(ticked, [Field::ClientId, Field::Api, Field::Topic]);
    assert_eq!(
        building.conditions(),
        Conditions::new()
            .with(Condition::is(ingest.clone()))
            .with(Condition::is(ApiKey::PRODUCE))
            .with(Condition::is(orders_eu.clone()))
    );

    // The topic generalises into the pattern of its region.
    building.generalise(&FieldValue::from(orders_eu));
    let topics = Glob::new("orders.*").unwrap();
    assert_eq!(
        building.conditions().get(Field::Topic),
        Some(&Condition::matches(Field::Topic, topics))
    );
}

#[test]
fn two_ticked_topics_are_any_of_them_and_a_ticked_value_takes_the_place_of_the_pattern_of_its_field() {
    let orders_eu = TopicName::new("orders.eu").unwrap();
    let audit = TopicName::new("audit.log").unwrap();
    let call = Call::new(
        CallId::new(1).unwrap(),
        Fields::new()
            .with(ConnectionNumber::new(7))
            .with(ApiKey::PRODUCE)
            .with_part(orders_eu.clone())
            .with_part(audit.clone())
            .without_truth(),
        Delivered::Nothing,
        Explanation::new(Vec::<RuleExplanation>::new()).unwrap(),
        CallTiming::arrived(Instant::ZERO),
    )
    .unwrap();
    let configuration = UiConfiguration::default();
    let mut building = SelectorFromCall::new(
        call,
        &configuration.selector_ticked_first,
        &configuration.pattern_separators,
    );

    // One topic starts ticked; ticking the other makes the condition any of the two.
    let unticked: Vec<FieldValue> = building
        .fields()
        .iter()
        .filter(|field| field.field() == Field::Topic && !field.is_ticked())
        .map(|field| field.value().clone())
        .collect();
    let [other] = unticked.as_slice() else {
        panic!("one of the two topics starts ticked, and the other does not: {unticked:?}");
    };
    building.tick(other);
    assert_eq!(
        building.conditions().get(Field::Topic),
        Some(&Condition::is_any_of([orders_eu.clone(), audit.clone()]).unwrap())
    );

    // A pattern stands for the field alone, and a value ticked beside it takes its place.
    building.generalise(&FieldValue::from(orders_eu.clone()));
    assert_eq!(
        building.conditions().get(Field::Topic),
        Some(&Condition::matches(Field::Topic, Glob::new("orders.*").unwrap()))
    );
    building.tick(&FieldValue::from(audit.clone()));
    assert_eq!(building.conditions().get(Field::Topic), Some(&Condition::is(audit)));
}
