use crate::core::query::{FilterExpression, PersistenceQuerySpecification};

use super::super::{
    connection::BEVY_PERSISTENCE_DATABASE_BEVY_TYPE_FIELD, postgres_connection::PostgresDbConnection,
};

/// Helper: run the private build_where and count params
fn build_where(spec: PersistenceQuerySpecification) -> (String, usize) {
    let (sql, params) = PostgresDbConnection::build_where(&spec);
    (sql, params.len())
}

#[test]
fn presence_only() {
    let mut spec = PersistenceQuerySpecification::default();
    spec.presence_with = vec!["Health"];
    let (sql, p) = build_where(spec);
    assert!(sql.contains("doc ? 'Health'"));
    assert_eq!(p, 1);
}

#[test]
fn presence_without_only() {
    let mut spec = PersistenceQuerySpecification::default();
    spec.presence_without = vec!["Creature"];
    let (sql, p) = build_where(spec);
    assert!(sql.contains("NOT (doc ? 'Creature')"));
    assert_eq!(p, 1);
}

#[test]
fn value_filter_generates_param_and_expr() {
    let mut spec = PersistenceQuerySpecification::default();
    spec.value_filters = Some(FilterExpression::field("Position", "x").lt(3.5));
    let (sql, p) = build_where(spec);
    assert!(sql.contains("<"));
    assert!(sql.contains("$1"));
    assert_eq!(p, 2);
}

#[test]
fn or_value_filter_generates_two_params() {
    let mut spec = PersistenceQuerySpecification::default();
    let f1 = FilterExpression::DocumentKey.eq("a");
    let f2 = FilterExpression::DocumentKey.eq("b");
    spec.value_filters = Some(f1.or(f2));
    let (sql, p) = build_where(spec);
    assert!(sql.contains("OR"));
    assert_eq!(p, 3);
}

#[test]
fn empty_spec_maps_to_true() {
    let spec = PersistenceQuerySpecification::default();
    let (sql, p) = build_where(spec);
    assert!(sql.contains(BEVY_PERSISTENCE_DATABASE_BEVY_TYPE_FIELD));
    assert_eq!(p, 1);
}

#[test]
fn in_operator_generates_array_param_any_clause() {
    let mut spec = PersistenceQuerySpecification::default();
    // key IN ('a','b','c')
    spec.value_filters = Some(FilterExpression::DocumentKey.in_(vec!["a", "b", "c"]));
    let (sql, pcount) = build_where(spec);
    assert!(sql.contains("ANY("), "SQL should use ANY(...) for IN");
    assert_eq!(pcount, 2, "one bevy_type param plus array param expected");
}
