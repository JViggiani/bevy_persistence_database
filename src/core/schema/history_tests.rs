use super::{
    error::MigrationError,
    history::{MigrationStep, SchemaHistory},
    snapshot::StoreSnapshot,
};

struct Rename;

impl MigrationStep for Rename {
    fn from_version(&self) -> u32 {
        1
    }
    fn id(&self) -> &'static str {
        "rename-speed"
    }
    fn apply(&self, _store: &mut StoreSnapshot) -> Result<(), MigrationError> {
        Ok(())
    }
}

struct AlsoFromOne;

impl MigrationStep for AlsoFromOne {
    fn from_version(&self) -> u32 {
        1
    }
    fn id(&self) -> &'static str {
        "again"
    }
    fn apply(&self, _store: &mut StoreSnapshot) -> Result<(), MigrationError> {
        Ok(())
    }
}

// GIVEN a history whose second step does not continue from the previous version
// WHEN the chain is validated
// THEN the gap is rejected
#[test]
fn rejects_a_gap_in_the_chain() {
    let history = SchemaHistory::starting_at(1).step(Rename).step(AlsoFromOne);
    let error = history.validate_chain().unwrap_err();
    assert!(error.to_string().contains("version 2 is required"), "{error}");
}

// GIVEN two steps with the same id
// WHEN the chain is validated
// THEN the duplicate id is rejected
#[test]
fn rejects_a_duplicate_step_id() {
    struct SameId;
    impl MigrationStep for SameId {
        fn from_version(&self) -> u32 {
            2
        }
        fn id(&self) -> &'static str {
            "rename-speed"
        }
        fn apply(&self, _store: &mut StoreSnapshot) -> Result<(), MigrationError> {
            Ok(())
        }
    }
    let history = SchemaHistory::starting_at(1).step(Rename).step(SameId);
    let error = history.validate_chain().unwrap_err();
    assert!(error.to_string().contains("duplicate migration id"), "{error}");
}
