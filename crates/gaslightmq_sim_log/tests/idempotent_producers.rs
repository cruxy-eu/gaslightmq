//! Idempotent producers: their IDs, and the sequence numbers that tell a retry from a new batch and a gap from both.

use gaslightmq_kernel::prelude::*;
use gaslightmq_sim_log::ClusterLog;
use gaslightmq_wire::messages::InitProducerIdRequest;
use gaslightmq_wire::protocol::StrBytes;
use gaslightmq_world::World;

const UNSUPPORTED_VERSION: i16 = ErrorCode::UNSUPPORTED_VERSION.value();
const NO_PRODUCER_ID: i64 = -1;

#[test]
fn each_idempotent_producer_gets_the_next_id_and_a_transactional_one_gets_none() -> anyhow::Result<()> {
    let mut world = World::empty(ClusterId::from_bytes([7; 16]));
    let log = ClusterLog::new();

    let idempotent = InitProducerIdRequest::default().with_transactional_id(None);
    let first = log.init_producer_id(&mut world, &idempotent);
    let second = log.init_producer_id(&mut world, &idempotent);
    assert_eq!((first.error_code, first.producer_id.0, first.producer_epoch), (0, 0, 0));
    assert_eq!(
        (second.error_code, second.producer_id.0, second.producer_epoch),
        (0, 1, 0)
    );

    let transactional =
        InitProducerIdRequest::default().with_transactional_id(Some(StrBytes::from_static_str("payments-tx-1").into()));
    let refused = log.init_producer_id(&mut world, &transactional);
    assert_eq!(
        (refused.error_code, refused.producer_id.0),
        (UNSUPPORTED_VERSION, NO_PRODUCER_ID)
    );
    assert_eq!(world.producers().iter().count(), 2);
    Ok(())
}
