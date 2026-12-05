//! A store of worlds in memory does what its store trait asks.

use futures::executor::block_on;
use gaslightmq_world::MemoryWorldStore;
use gaslightmq_world_conformance::assert_world_store;

#[test]
fn a_store_of_worlds_in_memory_keeps_the_contract_and_hands_out_the_files_it_was_handed() {
    block_on(assert_world_store(MemoryWorldStore::holding));
}
