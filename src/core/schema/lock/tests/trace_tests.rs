use serde::{Deserialize, Serialize};

use super::super::trace::{SchemaFormat, trace_type};

#[derive(Debug, Serialize, Deserialize, PartialEq)]
struct Health {
    value: i32,
}

#[derive(Debug, Serialize, Deserialize, PartialEq)]
enum Stance {
    Idle,
    Moving { speed: f32 },
}

// GIVEN a struct with one integer field
// WHEN it is traced
// THEN the schema names the struct and the field
#[test]
fn traces_struct_fields() {
    let format = trace_type::<Health>().unwrap();
    assert_eq!(
        format,
        SchemaFormat::Struct {
            name: "Health".into(),
            fields: vec![("value".into(), SchemaFormat::I32)],
        }
    );
}

// GIVEN an enum with a unit variant and a struct variant
// WHEN it is traced
// THEN both variants are present
#[test]
fn traces_every_enum_variant() {
    let format = trace_type::<Stance>().unwrap();
    let SchemaFormat::Enum { name, variants } = format else {
        panic!("expected enum");
    };
    assert_eq!(name, "Stance");
    let names: Vec<_> = variants.iter().map(|(name, _)| name.as_str()).collect();
    assert!(names.contains(&"Idle"), "{names:?}");
    assert!(names.contains(&"Moving"), "{names:?}");
}

// GIVEN serde_json::Value, which deserializes with deserialize_any
// WHEN it is traced
// THEN the error names deserialize_any
#[test]
fn rejects_deserialize_any() {
    let error = trace_type::<serde_json::Value>().unwrap_err();
    assert!(
        error.contains("deserialize_any"),
        "unexpected error: {error}"
    );
}
