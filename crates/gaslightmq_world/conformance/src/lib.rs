//! What a store of worlds does, as a check that the tests of any store of worlds run.
//!
//! [`WorldStore`] says what a store of worlds is asked: the contract of every store, and the bytes of a file that a
//! world names. This crate holds that behaviour once: [`assert_world_store`] takes a way to make a store that holds
//! no world and the files it is handed, and fails when the store does not do what its trait asks.
//! It runs the check of every store, [`assert_store_contract`], with worlds of its own, and then asks for files.
//!
//! ```
//! use futures::executor::block_on;
//! use gaslightmq_world::MemoryWorldStore;
//! use gaslightmq_world_conformance::assert_world_store;
//!
//! // The test of a store hands the check a way to make one with those files, and drives it with the executor it has.
//! block_on(assert_world_store(MemoryWorldStore::holding));
//! ```
//!
//! # Test support
//!
//! The crate is test support: only the tests of a crate depend on it, as a dev-dependency.
//! `cargo xtask test-support` holds every crate to that.
//!
//! # No IO
//!
//! The crate depends on the worlds, on the check of every store, and on what its worlds are made of:
//! `gaslightmq_virtual_log` and `gaslightmq_kernel`.
//! It awaits the store it is handed, and nothing else: it has no executor, no IO, no clock and no randomness.

use bytes::Bytes;
use gaslightmq_definition_conformance::{Samples, assert_store_contract};
use gaslightmq_kernel::TopicName;
use gaslightmq_virtual_log::{FilePath, Records, Source, Template, TemplateSource, VirtualRecords};
use gaslightmq_world::{TopicDefinition, WorldDefinition, WorldFiles, WorldName, WorldStore};

/// The template of the worlds of the check.
const ORDER_TEMPLATE: &str = "templates/order.json";

/// The data file of the worlds of the check.
const PAYMENTS: &str = "data/payments.jsonl";

/// Fails when a store of worlds does not do what a [`WorldStore`] does.
///
/// `holding` makes a store that holds no world and the files that it is handed, and the check asks for a new one
/// for each behaviour. A store of files writes them into a new directory each time.
///
/// | Behaviour | The check |
/// |---|---|
/// | The store keeps the contract of every store. | [`assert_store_contract`], with worlds, and no file. |
/// | It hands out the bytes of a file that it holds. | By the path that a world names it with, as they were handed. |
/// | It hands out no file that it does not hold. | `None`, and for the directory of a file too. |
/// | It hands out the files of a world. | Those that the world names and the store holds, and no other. |
/// | A change of a world leaves the files as they are. | A create, an update and a delete change no file. |
///
/// # Panics
///
/// When the store does not do one of them. The message says which behaviour it broke.
pub async fn assert_world_store<S: WorldStore>(holding: impl Fn(WorldFiles) -> S) {
    assert_store_contract(|| holding(WorldFiles::new()), &worlds()).await;
    it_hands_out_the_bytes_of_a_file_that_it_holds(&holding(files())).await;
    it_hands_out_no_file_that_it_does_not_hold(&holding(files())).await;
    it_hands_out_the_files_of_a_world(&holding(files())).await;
    a_change_of_a_world_leaves_the_files_as_they_are(&holding(files())).await;
}

async fn it_hands_out_the_bytes_of_a_file_that_it_holds<S: WorldStore>(store: &S) {
    for (path, bytes) in files().iter() {
        assert_eq!(
            store.file(path).await,
            Ok(Some(bytes.clone())),
            "a store hands out the bytes of a file that it holds, as they were handed"
        );
    }
}

async fn it_hands_out_no_file_that_it_does_not_hold<S: WorldStore>(store: &S) {
    assert_eq!(
        store.file(&FilePath::new("templates/payment.json")).await,
        Ok(None),
        "a store hands out no file that it does not hold"
    );
    assert_eq!(
        store.file(&FilePath::new("templates")).await,
        Ok(None),
        "the directory of a file is no file"
    );
}

async fn it_hands_out_the_files_of_a_world<S: WorldStore>(store: &S) {
    let world = orders_world().with_topic(topic(
        "orders.us",
        virtual_records(TemplateSource::File(FilePath::new("templates/missing.json"))),
    ));

    assert_eq!(
        store.files_of(&world).await,
        Ok(WorldFiles::new().with(FilePath::new(ORDER_TEMPLATE), order_template())),
        "a store hands out the files that a world names and it holds, and no other"
    );
    assert_eq!(
        store.files_of(&inline_world()).await,
        Ok(WorldFiles::new()),
        "a world that holds its template names no file"
    );
}

async fn a_change_of_a_world_leaves_the_files_as_they_are<S: WorldStore>(store: &S) {
    assert_eq!(
        store.create(orders_world()).await,
        Ok(()),
        "create takes a world whose name is free"
    );
    let changed = orders_world().with_topic(topic(
        "payments",
        Records::new(Source::File(FilePath::new(PAYMENTS))).expect("records of a data file"),
    ));
    assert_eq!(
        store.update(changed).await,
        Ok(()),
        "update takes a world whose name the store holds"
    );
    assert_eq!(
        store.delete(orders_world().name()).await,
        Ok(()),
        "delete takes a name that the store holds"
    );
    for (path, bytes) in files().iter() {
        assert_eq!(
            store.file(path).await,
            Ok(Some(bytes.clone())),
            "a create, an update and a delete of a world change no file"
        );
    }
}

/// The files that a store of the check holds: a template and a data file.
fn files() -> WorldFiles {
    WorldFiles::new()
        .with(FilePath::new(ORDER_TEMPLATE), order_template())
        .with(
            FilePath::new(PAYMENTS),
            Bytes::from_static(b"{\"key\": \"pay-1001\", \"value\": 129.5}\n"),
        )
}

fn order_template() -> Bytes {
    Bytes::from_static(br#"{"id": "order-{{seq}}"}"#)
}

/// The worlds that the contract of every store is checked with:
/// the world of the orders as someone wrote it, the same with a title, and a world that holds its template.
fn worlds() -> Samples<WorldDefinition> {
    let titled = orders_world().with_title("The order cluster".parse().expect("a world title"));
    Samples::new(orders_world(), titled, inline_world())
}

/// The world `orders-world`: a topic whose records come from the template of a file.
fn orders_world() -> WorldDefinition {
    WorldDefinition::new(name("orders-world")).with_topic(topic(
        "orders",
        virtual_records(TemplateSource::File(FilePath::new(ORDER_TEMPLATE))),
    ))
}

/// The world `inline-world`: a topic whose records come from a template that the world holds.
fn inline_world() -> WorldDefinition {
    let template = Template::from_json(r#"{"id": "order-{{seq}}"}"#).expect("a template");
    WorldDefinition::new(name("inline-world"))
        .with_topic(topic("orders", virtual_records(TemplateSource::Inline(template))))
}

fn name(name: &str) -> WorldName {
    name.parse().expect("a world name")
}

fn topic(name: &str, records: Records) -> TopicDefinition {
    TopicDefinition::new(TopicName::new(name).expect("a topic name")).with_records(records)
}

/// A thousand existing records from that template.
fn virtual_records(template: TemplateSource) -> Records {
    let records = VirtualRecords::new(1000, None)
        .expect("existing records")
        .with_template(template);
    Records::new(Source::Virtual(records)).expect("virtual records with a template")
}
