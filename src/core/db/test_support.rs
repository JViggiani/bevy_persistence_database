//! Test doubles for [`DatabaseConnection`]: `MockDatabaseConnection`, a
//! `mockall` mock of the trait, for unit tests and (feature `mock`) the
//! integration tests. A trait method added or changed without its line here
//! fails to compile.

use std::fmt;

use futures::future::BoxFuture;
use mockall::mock;
use serde_json::Value;

use crate::core::query::{EdgeQuerySpecification, PersistenceQuerySpecification};

use super::connection::{
    DatabaseConnection, DocumentKind, EdgeDocument, PersistenceError, StoreContents,
    TransactionOperation,
};

mock! {
    pub DatabaseConnection {}

    impl DatabaseConnection for DatabaseConnection {
        fn document_key_field(&self) -> &'static str;

        fn execute_keys(
            &self,
            spec: &PersistenceQuerySpecification,
        ) -> BoxFuture<'static, Result<Vec<String>, PersistenceError>>;

        fn execute_documents(
            &self,
            spec: &PersistenceQuerySpecification,
        ) -> BoxFuture<'static, Result<Vec<Value>, PersistenceError>>;

        fn execute_transaction(
            &self,
            operations: Vec<TransactionOperation>,
        ) -> BoxFuture<'static, Result<Vec<String>, PersistenceError>>;

        fn fetch_document(
            &self,
            store: &str,
            entity_key: &str,
        ) -> BoxFuture<'static, Result<Option<(Value, u64)>, PersistenceError>>;

        fn fetch_component(
            &self,
            store: &str,
            entity_key: &str,
            comp_name: &str,
        ) -> BoxFuture<'static, Result<Option<Value>, PersistenceError>>;

        fn fetch_resource(
            &self,
            store: &str,
            resource_name: &str,
        ) -> BoxFuture<'static, Result<Option<(Value, u64)>, PersistenceError>>;

        fn clear_store(
            &self,
            store: &str,
            kind: DocumentKind,
        ) -> BoxFuture<'static, Result<(), PersistenceError>>;

        fn read_store(
            &self,
            store: &str,
        ) -> BoxFuture<'static, Result<StoreContents, PersistenceError>>;

        fn count_documents(
            &self,
            spec: &PersistenceQuerySpecification,
        ) -> BoxFuture<'static, Result<usize, PersistenceError>>;

        fn query_edges(
            &self,
            spec: &EdgeQuerySpecification,
        ) -> BoxFuture<'static, Result<Vec<EdgeDocument>, PersistenceError>>;
    }
}

/// The trait's `Debug` bound: the mock prints its name only.
impl fmt::Debug for MockDatabaseConnection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("MockDatabaseConnection")
    }
}
