use std::collections::BTreeMap;

use bevy::prelude::Component;
use serde::{Deserialize, Serialize};

use crate::core::{schema::history::SchemaHistory, session::PersistenceSession};

use super::super::{
    file::{
        LockStatus, SchemaLockFile, SchemaLockVersion, compiled_lock_version, release_current,
        update_open, verify_lock,
    },
    trace::SchemaFormat,
};

fn section(version: u32, status: LockStatus, component: &str) -> SchemaLockVersion {
    let mut components = BTreeMap::new();
    components.insert(
        component.to_string(),
        SchemaFormat::Struct {
            name: component.to_string(),
            fields: vec![("value".to_string(), SchemaFormat::I32)],
        },
    );
    SchemaLockVersion {
        version,
        status,
        components,
        resources: BTreeMap::new(),
        relationships: BTreeMap::new(),
    }
}

// GIVEN a released lock section whose component set differs from the compiled schema
// WHEN the lock is verified
// THEN the error tells the caller to add a step from that version
#[test]
fn released_drift_asks_for_a_step() {
    let history = SchemaHistory::starting_at(1);
    let file = SchemaLockFile {
        versions: vec![section(1, LockStatus::Released, "Speed")],
    };
    let compiled = section(1, LockStatus::Open, "WalkSpeed");
    let error = verify_lock(&file, &compiled, &history).unwrap_err();
    let message = error.to_string();
    assert!(message.contains("add a step from 1"), "{message}");
    assert!(message.contains("Speed"), "{message}");
    assert!(message.contains("WalkSpeed"), "{message}");
}

#[derive(Component, Serialize, Deserialize)]
struct Health {
    value: i32,
}

// GIVEN a history at version 1 and no lock section yet
// WHEN the open section is written and then released
// THEN a later shape change is refused until a step is added
#[test]
fn update_then_release_then_refuse_a_shipped_change() {
    let mut session = PersistenceSession::new();
    session.register_component_named::<Health>("Health");
    let history = SchemaHistory::starting_at(1);
    let compiled = compiled_lock_version(&session, history.current_version(), LockStatus::Open)
        .expect("trace");
    let mut file = SchemaLockFile { versions: Vec::new() };

    update_open(&mut file, &compiled, &history).expect("update");
    assert_eq!(file.versions[0].status, LockStatus::Open);
    assert!(file.versions[0].components.contains_key("Health"));

    release_current(&mut file, &compiled, &history).expect("release");
    assert_eq!(file.versions[0].status, LockStatus::Released);
    verify_lock(&file, &compiled, &history).expect("matches");

    let drifted = section(1, LockStatus::Open, "Other");
    let error = update_open(&mut file, &drifted, &history).expect_err("shipped");
    assert!(error.to_string().contains("add a step from 1"), "{error}");
}
