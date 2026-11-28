use serde::{Deserialize, Serialize};

use super::super::compact::{
    CompactJson, DEFAULT_COMPACT_THRESHOLD_BYTES, ENCODING, decode, encode, expand_envelope,
    from_persist_value, is_compact_envelope, serialize, to_persist_value,
};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Sample {
    name: String,
    values: Vec<f32>,
}

// GIVEN an arbitrary serde value with a large array
// WHEN compact-encoded and decoded
// THEN the value round-trips exactly
#[test]
fn encode_decode_round_trips_arbitrary_struct() {
    let original = Sample {
        name: "grid".into(),
        values: (0..1000).map(|i| i as f32 * 0.01).collect(),
    };
    let payload = encode(&original).expect("encode");
    let restored: Sample = decode(&payload).expect("decode");
    assert_eq!(restored, original);
}

// GIVEN an arbitrary serde value
// WHEN serialized through the JSON envelope
// THEN the document carries the versioned encoding tag and is smaller than naive JSON
#[test]
fn serde_envelope_is_versioned_and_smaller_than_naive_json() {
    let original = Sample {
        name: "big".into(),
        values: vec![0.25; 2000],
    };
    let mut compact = Vec::new();
    let mut ser = serde_json::Serializer::new(&mut compact);
    serialize(&original, &mut ser).expect("compact serialize");
    let naive = serde_json::to_vec(&original).expect("naive json");
    let value: serde_json::Value = serde_json::from_slice(&compact).expect("parse envelope");
    assert_eq!(value["encoding"], ENCODING);
    assert!(
        compact.len() * 4 < naive.len(),
        "compact {} should be much smaller than naive {}",
        compact.len(),
        naive.len()
    );

    let wrapped = CompactJson(original.clone());
    let back: CompactJson<Sample> =
        serde_json::from_value(serde_json::to_value(&wrapped).unwrap()).unwrap();
    assert_eq!(*back, original);
}

// GIVEN an envelope with an unknown encoding tag
// WHEN deserialized
// THEN an error is returned
#[test]
fn rejects_unknown_encoding_tag() {
    let bad = serde_json::json!({
        "encoding": "postcard+zstd-v1",
        "payload": "AAAA",
    });
    let err = serde_json::from_value::<CompactJson<Sample>>(bad).unwrap_err();
    assert!(
        err.to_string()
            .contains("unsupported compact persist encoding"),
        "unexpected error: {err}"
    );
}

// GIVEN a small value and a high threshold
// WHEN to_persist_value runs
// THEN the result is plain JSON (not a compact envelope)
#[test]
fn to_persist_value_keeps_small_values_as_json() {
    let original = Sample {
        name: "tiny".into(),
        values: vec![1.0],
    };
    let value = to_persist_value(&original, DEFAULT_COMPACT_THRESHOLD_BYTES).unwrap();
    assert!(!is_compact_envelope(&value));
    assert_eq!(from_persist_value::<Sample>(value).unwrap(), original);
}

// GIVEN a large value and a low threshold
// WHEN to_persist_value runs and the envelope is expanded
// THEN the JSON matches serde_json::to_value
#[test]
fn expanded_envelope_matches_naive_json() {
    let original = Sample {
        name: "big".into(),
        values: vec![0.5; 5000],
    };
    let value = to_persist_value(&original, 64).unwrap();
    assert!(is_compact_envelope(&value));
    let expanded = expand_envelope(value).unwrap();
    let naive = serde_json::to_value(&original).unwrap();
    assert_eq!(expanded, naive);
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Row {
    label: String,
    #[serde(default)]
    extra: i32,
}

// GIVEN a sequence element whose compact payload omits a defaulted field
// WHEN it is decoded
// THEN serde fills the default
#[test]
fn default_field_inside_sequence_fills() {
    let stored = vec![Row {
        label: "a".into(),
        extra: 0,
    }];
    let payload = encode(&stored).unwrap();
    let restored: Vec<Row> = decode(&payload).unwrap();
    assert_eq!(restored[0].extra, 0);
    assert_eq!(restored[0].label, "a");
}

// GIVEN a compact payload whose field type no longer matches
// WHEN decode fails
// THEN the error names the field
#[test]
fn decode_error_names_the_field() {
    #[derive(Serialize)]
    struct Outer {
        name: String,
    }
    #[derive(Deserialize)]
    struct ExpectNumber {
        name: i32,
    }
    let payload = encode(&Outer {
        name: "world".into(),
    })
    .unwrap();
    let err = match decode::<ExpectNumber>(&payload) {
        Ok(decoded) => panic!("expected a type mismatch, decoded name {}", decoded.name),
        Err(err) => err,
    };
    assert!(
        err.0.contains("name"),
        "expected the error to name the field, got: {}",
        err.0
    );
}
