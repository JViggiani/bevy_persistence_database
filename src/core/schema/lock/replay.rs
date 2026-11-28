//! Replay released lock sections through the real migration steps.

use serde_json::Map;

use crate::core::{
    db::connection::EdgeDocument,
    schema::{
        error::MigrationError,
        history::{SchemaHistory, apply_pending},
        snapshot::StoreSnapshot,
        validate::validate_snapshot,
    },
    session::PersistenceSession,
};

use super::{
    file::{LockStatus, SchemaLockFile, SchemaLockVersion},
    sample::{synthesize, variant_span},
};

pub(crate) fn replay(
    history: &SchemaHistory,
    session: &PersistenceSession,
    file: &SchemaLockFile,
) -> Result<(), MigrationError> {
    for section in file
        .versions
        .iter()
        .filter(|section| section.status == LockStatus::Released)
    {
        let mut snapshot = snapshot_from_section(section);
        apply_pending(history, &mut snapshot, section.version)?;
        validate_snapshot(&snapshot, session).map_err(|error| {
            MigrationError::Lock(format!(
                "replaying released version {} failed: {error}",
                section.version
            ))
        })?;
    }
    Ok(())
}

fn snapshot_from_section(section: &SchemaLockVersion) -> StoreSnapshot {
    let mut span = 1usize;
    for format in section.components.values().chain(section.resources.values()) {
        span = span.max(variant_span(format));
    }
    for relationship in section.relationships.values() {
        if let Some(payload) = &relationship.payload {
            span = span.max(variant_span(payload));
        }
    }
    let mut entities = Vec::new();
    for index in 0..span {
        let mut fields = Map::new();
        for (name, format) in &section.components {
            fields.insert(name.clone(), synthesize(format, index));
        }
        entities.push((format!("replay-{index}"), fields));
    }
    let resources = section
        .resources
        .iter()
        .map(|(name, format)| (name.clone(), synthesize(format, 0)))
        .collect();
    let source = "replay-0".to_string();
    let edges = section
        .relationships
        .iter()
        .map(|(name, relationship)| EdgeDocument {
            key: EdgeDocument::make_key(name, &source, &source),
            relationship_type: name.clone(),
            from_guid: source.clone(),
            to_guid: source.clone(),
            payload: relationship
                .payload
                .as_ref()
                .map(|format| synthesize(format, 0)),
        })
        .collect();
    StoreSnapshot::from_synthesized(entities, resources, edges)
}
