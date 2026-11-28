use bevy::prelude::*;
use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::core::{persist::Persist, session::PersistenceSession};

use super::super::{
    dirty_tracking::auto_dirty_tracking_entity_system, ecs_plumbing::finish_hydration,
    plugin::PersistenceSystemSet,
};

#[derive(Component, Debug, Clone, PartialEq, Serialize, Deserialize)]
struct TestHealth {
    value: i32,
}

impl Persist for TestHealth {
    fn name() -> &'static str {
        "TestHealth"
    }
}

fn entity_component_dirty(session: &mut PersistenceSession, entity: Entity) -> bool {
    let state = session.take_dirty_state();
    let dirty = state.dirty_entity_components.contains_key(&entity);
    session.restore_dirty_state(state);
    dirty
}

fn clear_entity_component_dirty(session: &mut PersistenceSession) {
    let mut state = session.take_dirty_state();
    state.dirty_entity_components.clear();
    session.restore_dirty_state(state);
}

#[test]
fn read_only_access_does_not_mark_dirty() {
    let mut app = App::new();

    let session = PersistenceSession::new();
    app.insert_resource(session);

    app.add_systems(Update, auto_dirty_tracking_entity_system::<TestHealth>);

    let entity = app.world_mut().spawn(TestHealth { value: 100 }).id();

    app.update();

    {
        let mut session = app.world_mut().resource_mut::<PersistenceSession>();
        clear_entity_component_dirty(&mut session);
    }

    {
        let health = app.world().get::<TestHealth>(entity).unwrap();
        assert_eq!(health.value, 100);
    }

    app.update();

    {
        let mut session = app.world_mut().resource_mut::<PersistenceSession>();
        assert!(
            !entity_component_dirty(&mut session, entity),
            "Entity was incorrectly marked dirty after read-only access"
        );
    }

    {
        let mut health = app.world_mut().get_mut::<TestHealth>(entity).unwrap();
        health.value = 200;
    }

    app.update();

    {
        let mut session = app.world_mut().resource_mut::<PersistenceSession>();
        assert!(
            entity_component_dirty(&mut session, entity),
            "Entity should be marked dirty after modification"
        );
    }
}

#[test]
fn hydration_scope_suppresses_added_dirt() {
    let mut app = App::new();
    app.add_plugins(bevy::prelude::MinimalPlugins);
    app.configure_sets(
        PostUpdate,
        (
            PersistenceSystemSet::TrackChanges,
            PersistenceSystemSet::FinishHydration,
        )
            .chain(),
    );

    let mut session = PersistenceSession::new();
    session.register_component_named::<TestHealth>("TestHealth");
    app.insert_resource(session);

    app.add_systems(
        PostUpdate,
        auto_dirty_tracking_entity_system::<TestHealth>
            .in_set(PersistenceSystemSet::TrackChanges),
    );
    app.add_systems(
        PostUpdate,
        finish_hydration.in_set(PersistenceSystemSet::FinishHydration),
    );

    let entity = app.world_mut().spawn_empty().id();
    app.world_mut()
        .resource_scope(|world, mut session: Mut<PersistenceSession>| {
            session
                .hydrate_entity_component(world, entity, "TestHealth", json!({ "value": 1 }))
                .expect("hydrate should succeed");
        });

    app.update();

    {
        let mut session = app.world_mut().resource_mut::<PersistenceSession>();
        assert!(
            !entity_component_dirty(&mut session, entity),
            "components inserted under hydration scope must not mark dirty"
        );
    }
    assert!(
        !app.world().resource::<PersistenceSession>().is_hydrating(),
        "hydration scope should end after finish_hydration"
    );
}

#[test]
fn post_load_mutation_marks_dirty() {
    let mut app = App::new();
    app.add_plugins(bevy::prelude::MinimalPlugins);

    let mut session = PersistenceSession::new();
    session.register_component_named::<TestHealth>("TestHealth");
    app.insert_resource(session);

    app.add_systems(Update, auto_dirty_tracking_entity_system::<TestHealth>);

    let entity = app.world_mut().spawn_empty().id();
    app.world_mut()
        .entity_mut(entity)
        .insert(TestHealth { value: 100 });

    {
        let mut health = app.world_mut().get_mut::<TestHealth>(entity).unwrap();
        health.value = 200;
    }

    app.update();

    {
        let mut session = app.world_mut().resource_mut::<PersistenceSession>();
        assert!(
            entity_component_dirty(&mut session, entity),
            "post-load user mutation must mark dirty"
        );
    }
}
