//! `DeleteGroups`: groups without members go, with their committed offsets.

use gaslightmq_kernel::prelude::*;
use gaslightmq_wire::messages::delete_groups_response::DeletableGroupResult;
use gaslightmq_wire::messages::{DeleteGroupsRequest, DeleteGroupsResponse};
use gaslightmq_world::World;

use crate::answer::{Answered, Settled};
use crate::arrived::Arrived;
use crate::coordinator::GroupCoordinator;
use crate::offsets::Owner;
use crate::response::code;

impl GroupCoordinator {
    /// `DeleteGroups`: each group that the request names goes, with its committed offsets, whichever protocol it
    /// speaks.
    ///
    /// As a broker of Kafka does, a group with members is `NON_EMPTY_GROUP`, a group that is not there
    /// `GROUP_ID_NOT_FOUND`, and a group that the node does not coordinate `NOT_COORDINATOR`.
    /// The empty group ID names the group of the offsets that clients keep under it, which goes as any other.
    pub fn delete_groups(
        &mut self,
        world: &mut World,
        arrived: &Arrived,
        request: &DeleteGroupsRequest,
    ) -> Answered<DeleteGroupsResponse> {
        let mut settled = Settled::nothing();
        let results = request
            .groups_names
            .iter()
            .map(|asked| {
                let error = self.delete_group(world, arrived, asked, &mut settled).err();
                DeletableGroupResult::default()
                    .with_group_id(asked.clone())
                    .with_error_code(code(error))
            })
            .collect();
        Answered {
            response: DeleteGroupsResponse::default().with_results(results),
            settled,
        }
    }

    fn delete_group(
        &mut self,
        world: &mut World,
        arrived: &Arrived,
        asked: &str,
        settled: &mut Settled,
    ) -> Result<(), ErrorCode> {
        let owner = Owner::named(world, arrived.node, asked)?;
        if let Owner::Group(id) = &owner {
            self.reconcile(world, id, arrived.at, settled);
        }
        let group = Some(owner.group(world))
            .filter(|group| group.exists())
            .ok_or(ErrorCode::GROUP_ID_NOT_FOUND)?;
        if group.has_members() {
            return Err(ErrorCode::NON_EMPTY_GROUP);
        }
        group.delete();
        if let Owner::Group(id) = &owner {
            self.groups.remove(id);
            self.consumers.remove(id);
        }
        settled.groups_changed = true;
        Ok(())
    }
}
