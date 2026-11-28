use std::collections::HashMap;

use serde_json::Value;

use crate::core::query::{FilterExpression, PersistenceQuerySpecification};

use super::super::arango_connection::{
    ArangoConnectionConfig, ArangoDbConnection, DEFAULT_MAX_TRANSACTION_SIZE_BYTES,
    insert_store_bind,
};

/// Build AQL + bind vars for a spec without connecting to Arango.
fn build(spec: PersistenceQuerySpecification) -> (String, HashMap<String, Value>) {
    let key_field = "_key";
    let mut bind_vars = HashMap::new();
    insert_store_bind(&mut bind_vars, &spec.store);
    let filter = ArangoDbConnection::build_filter_static(&spec, &mut bind_vars, key_field);
    let aql = ArangoDbConnection::build_documents_aql(&spec, &filter, key_field);
    (aql, bind_vars)
}

#[test]
fn presence_only_filters_and_keys() {
    let mut spec = PersistenceQuerySpecification::default();
    spec.presence_with = vec!["Health"];
    spec.fetch_only = vec!["Health"];
    spec.return_full_docs = false;
    let (aql, binds) = build(spec);

    assert!(aql.contains("FOR doc IN @@store"));
    assert!(aql.contains("bevy_persistence_database_metadata"));
    assert!(aql.contains("doc.`Health`"));
    assert!(aql.contains("RETURN MERGE("));
    assert_eq!(binds.len(), 2, "expect store and kind binds only");
}

#[test]
fn presence_and_value_filter_pushes_bind_and_expr() {
    let mut spec = PersistenceQuerySpecification::default();
    spec.presence_with = vec!["Position"];
    // example value filter: Position.x < 3.5
    let expr = FilterExpression::field("Position", "x").lt(3.5);
    spec.value_filters = Some(expr.clone());
    spec.return_full_docs = false;

    let (aql, binds) = build(spec);
    // ensure presence, kind, and value predicate appear
    assert!(aql.contains("(doc.`Position` != null)"));
    assert!(aql.contains("bevy_persistence_database_metadata"));
    assert!(aql.contains("@kind"));
    assert!(aql.contains("<"));
    // binds: store, kind, value
    assert_eq!(binds.len(), 3);
}

#[test]
fn or_value_filter_generates_or_clause() {
    let mut spec = PersistenceQuerySpecification::default();
    // OR filter: key == "a" OR key == "b"
    let f1 = FilterExpression::DocumentKey.eq("a");
    let f2 = FilterExpression::DocumentKey.eq("b");
    spec.value_filters = Some(f1.or(f2));
    spec.return_full_docs = false;

    let (aql, binds) = build(spec);
    assert!(aql.contains("OR"));
    // binds: store, kind, "a", "b"
    assert_eq!(binds.len(), 4);
}

#[test]
fn return_full_docs_merges_doc_and_key() {
    let mut spec = PersistenceQuerySpecification::default();
    spec.return_full_docs = true;
    let (aql, binds) = build(spec);

    assert!(aql.contains("bevy_persistence_database_metadata"));
    assert!(aql.contains("RETURN MERGE(doc,"));
    assert!(aql.contains("\"_key\": doc.`_key`"));
    assert_eq!(binds.len(), 2, "store and kind");
}

#[test]
fn partial_projection_includes_only_fetch_only_fields() {
    let mut spec = PersistenceQuerySpecification::default();
    spec.fetch_only = vec!["Health", "Position"];
    spec.return_full_docs = false;
    let (aql, _) = build(spec);

    assert!(aql.contains("doc.`Health`"));
    assert!(aql.contains("doc.`Position`"));
    assert!(!aql.contains("RETURN MERGE(doc,"));
}

// GIVEN ArangoConnectionConfig::new with only endpoint/creds/database
// WHEN the config is inspected
// THEN max_transaction_size defaults to DEFAULT_MAX_TRANSACTION_SIZE_BYTES (512 MiB)
#[test]
fn connection_config_defaults_max_transaction_size() {
    let config = ArangoConnectionConfig::new(
        "http://localhost:8529",
        "root",
        "password",
        "world_engine",
    );
    assert_eq!(
        config.max_transaction_size,
        DEFAULT_MAX_TRANSACTION_SIZE_BYTES
    );
    assert_eq!(config.max_transaction_size, 512 * 1024 * 1024);
}
