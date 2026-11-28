use std::sync::Arc;

use bevy::MinimalPlugins;
use bevy::prelude::App;
use bevy_persistence_database_derive::persist;
use futures::executor::block_on;
use serde_json::json;

use crate::bevy::plugins::persistence_plugin::PersistencePluginCore;
use crate::core::db::{
    DatabaseConnection,
    connection::{
        BEVY_PERSISTENCE_DATABASE_BEVY_TYPE_FIELD, BEVY_PERSISTENCE_DATABASE_METADATA_FIELD,
        BEVY_PERSISTENCE_DATABASE_VERSION_FIELD, DocumentKind, PersistenceError,
    },
    test_support::MockDatabaseConnection,
};
use crate::core::persist::Persist;
use crate::core::session::PersistenceSession;

use super::persistence_query::PersistenceQuery;

const TEST_STORE: &str = "test_store";

#[persist(component)]
struct A {
    value: i32,
}

#[persist(component)]
struct B {
    name: String,
}

#[test]
fn build_spec_with_dsl() {
    let db = Arc::new(MockDatabaseConnection::new());
    let query = PersistenceQuery::new()
        .with_db(db)
        .store(TEST_STORE)
        .with::<A>()
        .filter(A::value().gt(10).and(B::name().eq("test")));

    let spec = query.build_spec();
    assert!(spec.presence_with.contains(&<A as Persist>::name()));
    assert!(spec.presence_with.contains(&<B as Persist>::name()));
    assert!(spec.value_filters.is_some());
    assert!(!spec.return_full_docs);
}

#[test]
fn build_spec_with_or_combiner() {
    let db = Arc::new(MockDatabaseConnection::new());
    let query = PersistenceQuery::new()
        .with_db(db)
        .store(TEST_STORE)
        .filter(A::value().gt(10))
        .or(B::name().eq("foo"));
    let spec = query.build_spec();

    assert!(spec.value_filters.is_some());
    assert!(!spec.return_full_docs);
}

#[persist(component)]
struct Health {
    value: i32,
}

#[persist(component)]
struct Position {
    x: f32,
    y: f32,
}

#[tokio::test]
async fn fetch_into_loads_new_entities() {
    let mut mock_db = MockDatabaseConnection::new();
    mock_db.expect_document_key_field().return_const("_key");
    mock_db.expect_execute_documents().returning(|spec| {
        assert!(
            !spec.return_full_docs,
            "narrow query should use partial projection"
        );
        assert!(spec.fetch_only.contains(&"Health"));
        assert!(spec.fetch_only.contains(&"Position"));
        Box::pin(async {
            Ok(vec![
                json!({
                    "_key":"k1",
                    BEVY_PERSISTENCE_DATABASE_METADATA_FIELD: {
                        BEVY_PERSISTENCE_DATABASE_VERSION_FIELD: 1,
                        BEVY_PERSISTENCE_DATABASE_BEVY_TYPE_FIELD: DocumentKind::Entity.as_ref(),
                    },
                    "Health": {"value": 1},
                    "Position": {"x": 1.0, "y": 2.0},
                }),
                json!({
                    "_key":"k2",
                    BEVY_PERSISTENCE_DATABASE_METADATA_FIELD: {
                        BEVY_PERSISTENCE_DATABASE_VERSION_FIELD: 1,
                        BEVY_PERSISTENCE_DATABASE_BEVY_TYPE_FIELD: DocumentKind::Entity.as_ref(),
                    },
                    "Health": {"value": 3},
                    "Position": {"x": 4.0, "y": 5.0},
                }),
            ])
        })
    });
    mock_db
        .expect_fetch_resource()
        .returning(|_, _| Box::pin(async { Ok(None) }));

    let db = Arc::new(mock_db) as Arc<dyn DatabaseConnection>;

    let mut app = App::new();
    app.add_plugins(MinimalPlugins);
    app.add_plugins(PersistencePluginCore::new(db.clone()));

    {
        let mut session = app.world_mut().resource_mut::<PersistenceSession>();
        session.register_component::<Health>();
        session.register_component::<Position>();
    }

    let query = PersistenceQuery::new()
        .with_db(db)
        .store(TEST_STORE)
        .with::<Health>()
        .with::<Position>();
    let loaded = query.fetch_into(app.world_mut()).await;

    assert_eq!(loaded.expect("fetch").len(), 2);
}

#[tokio::test]
async fn fetch_into_unconstrained_uses_full_docs() {
    let mut mock_db = MockDatabaseConnection::new();
    mock_db.expect_document_key_field().return_const("_key");
    mock_db.expect_execute_documents().returning(|spec| {
        assert!(
            spec.return_full_docs,
            "unconstrained query should fetch full documents"
        );
        Box::pin(async { Ok(vec![]) })
    });
    mock_db
        .expect_fetch_resource()
        .returning(|_, _| Box::pin(async { Ok(None) }));

    let db = Arc::new(mock_db) as Arc<dyn DatabaseConnection>;
    let mut app = App::new();
    app.add_plugins(MinimalPlugins);
    app.add_plugins(PersistencePluginCore::new(db.clone()));

    let query = PersistenceQuery::new().with_db(db).store(TEST_STORE);
    query.fetch_into(app.world_mut()).await.expect("fetch");
}

#[test]
fn build_spec_empty_filters() {
    #[persist(component)]
    struct Comp1;

    let db = Arc::new(MockDatabaseConnection::new());
    let query = PersistenceQuery::new()
        .with_db(db)
        .store(TEST_STORE)
        .with::<Comp1>();
    let spec = query.build_spec();

    assert!(!spec.presence_with.is_empty());
    assert!(spec.presence_without.is_empty());
    assert!(!spec.return_full_docs);
    assert_eq!(spec.fetch_only, vec!["Comp1"]);
}

// GIVEN a key query whose database call fails
// WHEN fetch_ids runs
// THEN the database error is returned
#[test]
fn fetch_ids_returns_database_errors() {
    let mut mock_db = MockDatabaseConnection::new();
    mock_db.expect_execute_keys().returning(|_spec| {
        Box::pin(async { Err(PersistenceError::General("db error".into())) })
    });
    let db = Arc::new(mock_db);
    let query = PersistenceQuery::new().with_db(db).store(TEST_STORE);
    let error = block_on(query.fetch_ids()).unwrap_err();
    assert!(error.to_string().contains("db error"), "{error}");
}
