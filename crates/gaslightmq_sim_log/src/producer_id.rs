//! `InitProducerId`: an idempotent producer gets its ID.

use gaslightmq_kernel::prelude::*;
use gaslightmq_wire::messages::{InitProducerIdRequest, InitProducerIdResponse};
use gaslightmq_world::World;

use crate::partition::code;

pub(crate) fn init_producer_id(world: &mut World, request: &InitProducerIdRequest) -> InitProducerIdResponse {
    match request.transactional_id.as_deref() {
        None => {}
        // Kafka's coordinator of transactions refuses an empty transactional ID before it looks for its transaction.
        Some(id) if id.is_empty() => return refused(ErrorCode::INVALID_REQUEST),
        Some(_) => return refused(ErrorCode::UNSUPPORTED_VERSION),
    }
    // A producer that has an ID names it with its epoch, and one without names neither.
    if (request.producer_id.0 == -1) != (request.producer_epoch == -1) {
        return refused(ErrorCode::INVALID_REQUEST);
    }
    // Kafka gives an idempotent producer a new ID every time, also one that names the ID that it had.
    match world.producers_mut().init() {
        Some(id) => InitProducerIdResponse::default()
            .with_producer_id(i64::from(id).into())
            .with_producer_epoch(0),
        None => refused(ErrorCode::UNKNOWN_SERVER_ERROR),
    }
}

fn refused(error: ErrorCode) -> InitProducerIdResponse {
    InitProducerIdResponse::default()
        .with_error_code(code(error))
        .with_producer_id((-1).into())
        .with_producer_epoch(-1)
}
