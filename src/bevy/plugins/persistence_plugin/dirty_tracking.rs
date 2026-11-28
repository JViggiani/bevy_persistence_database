use crate::core::session::PersistenceSession;
use bevy::prelude::*;
use std::any::TypeId;

/// Automatically marks entities with added/changed components as dirty.
///
/// Bevy treats `Added` as a subset of `Changed`, so one `Changed` query is enough.
/// The `Added` query is only used to tell hydration suppression whether the change
/// is an insert-in-the-same-frame (see [`PersistenceSession::track_component_changed`]).
pub fn auto_dirty_tracking_entity_system<T: Component + 'static>(
    mut session: ResMut<PersistenceSession>,
    changed: Query<Entity, Changed<T>>,
    added: Query<Entity, Added<T>>,
) {
    let type_id = TypeId::of::<T>();
    for entity in &changed {
        let also_added = added.contains(entity);
        bevy::log::debug!(
            "Marking entity {:?} as dirty due to {} component {}",
            entity,
            if also_added { "added" } else { "changed" },
            std::any::type_name::<T>()
        );
        session.track_component_changed(entity, type_id, also_added);
    }
}

/// Marks a persisted resource dirty; registered with
/// `run_if(resource_exists_and_changed::<T>)`, so it runs only on a change.
pub(crate) fn auto_dirty_tracking_resource_system<T: Resource>(mut session: ResMut<PersistenceSession>) {
    session.track_resource_changed(TypeId::of::<T>());
}

/// Automatically marks entities whose built-in Bevy relationship component changed as dirty.
/// Used when the `bevy_many_relationship_edges` feature is disabled.
#[cfg(not(feature = "bevy_many_relationship_edges"))]
pub fn auto_dirty_tracking_bevy_relationship_system<
    R: Component + bevy::ecs::relationship::Relationship,
>(
    mut session: ResMut<PersistenceSession>,
    changed_query: Query<Entity, Changed<R>>,
    mut removed: RemovedComponents<R>,
) {
    for entity in changed_query.iter() {
        bevy::log::debug!(
            "Marking entity {:?} as relationship-dirty due to Relationship<{}>",
            entity,
            std::any::type_name::<R>()
        );
        session.track_relationship_entity_changed(entity);
    }
    for entity in removed.read() {
        bevy::log::debug!(
            "Marking entity {:?} as relationship-dirty due to removal of Relationship<{}>",
            entity,
            std::any::type_name::<R>()
        );
        session.track_relationship_entity_changed(entity);
    }
}

/// Automatically marks entities with changed outgoing many-relationships as dirty.
#[cfg(feature = "bevy_many_relationship_edges")]
pub fn auto_dirty_tracking_relationship_system<R: Send + Sync + 'static>(
    mut session: ResMut<PersistenceSession>,
    query: Query<Entity, Changed<bevy_many_relationships::OutgoingRelationships<R>>>,
    mut removed: RemovedComponents<bevy_many_relationships::OutgoingRelationships<R>>,
) {
    for entity in query.iter() {
        bevy::log::debug!(
            "Marking entity {:?} as relationship-dirty due to OutgoingRelationships<{}>",
            entity,
            std::any::type_name::<R>()
        );
        session.track_relationship_entity_changed(entity);
    }
    for entity in removed.read() {
        bevy::log::debug!(
            "Marking entity {:?} as relationship-dirty due to removal of OutgoingRelationships<{}>",
            entity,
            std::any::type_name::<R>()
        );
        session.track_relationship_entity_changed(entity);
    }
}
