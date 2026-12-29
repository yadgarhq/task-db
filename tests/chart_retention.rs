//! `retention.claimDays` (stage B1, ADR-1841) and `retention.tombstoneDays`
//! (stage B4, ADR-1721) in the chart, pinned against the binary's bounds.
//!
//! R-b in the ADR-0705 list (docs#290) and in actions `required-knobs.json`
//! (actions#244): an integer, `minimum` 2, `maximum` 3650, in its block's
//! schema `required` list, and NO key in `chart/values.yaml`. The tombstone
//! window is R-b in the same rows: an integer, `minimum` 1, `maximum` 3650 (as
//! block-db B8), required, no key. This file reads the files;
//! `scripts/tests/test_claim_retention.py` and
//! `scripts/tests/test_tombstone_retention.py` render them, because CI's
//! `cargo test` job carries no helm.

use std::path::PathBuf;

use yadgar_task_db::boot::{
    CLAIM_DAYS_CHART_KEY, CLAIM_DAYS_KEY, CLAIM_DAYS_MAX, CLAIM_DAYS_MIN, TOMBSTONE_DAYS_CHART_KEY,
    TOMBSTONE_DAYS_KEY, TOMBSTONE_DAYS_MAX, TOMBSTONE_DAYS_MIN,
};

fn read(relative: &str) -> String {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(relative);
    std::fs::read_to_string(&path)
        .unwrap_or_else(|why| panic!("{} must be readable: {why}", path.display()))
}

fn schema() -> serde_json::Value {
    serde_json::from_str(&read("chart/values.schema.json")).expect("schema is JSON")
}

#[test]
fn the_binary_names_the_chart_key_and_the_variable() {
    assert_eq!(CLAIM_DAYS_KEY, "RETENTION_CLAIM_DAYS");
    assert_eq!(CLAIM_DAYS_CHART_KEY, "retention.claimDays");
    assert_eq!((CLAIM_DAYS_MIN, CLAIM_DAYS_MAX), (2, 3650));
}

#[test]
fn the_schema_requires_an_integer_from_2_to_3650() {
    let s = schema();
    let block = &s["properties"]["retention"];
    let leaf = &block["properties"]["claimDays"];
    assert_eq!(leaf["type"], "integer");
    assert_eq!(leaf["minimum"], 2);
    assert_eq!(leaf["maximum"], 3650);
    assert_eq!(leaf["minimum"].as_u64(), Some(u64::from(CLAIM_DAYS_MIN)));
    assert_eq!(leaf["maximum"].as_u64(), Some(u64::from(CLAIM_DAYS_MAX)));
    let required: Vec<&str> = block["required"]
        .as_array()
        .expect("retention.required")
        .iter()
        .filter_map(|v| v.as_str())
        .collect();
    assert!(required.contains(&"claimDays"), "{required:?}");
    assert_eq!(block["additionalProperties"], false);
}

/// No key in `values.yaml`, neither `retention:` nor `claimDays:` nor
/// `tombstoneDays:` as YAML: a default would be the one compiled-in-like value
/// these knobs have.
#[test]
fn values_yaml_ships_no_claim_window() {
    let values = read("chart/values.yaml");
    for line in values.lines() {
        let code = line.split('#').next().unwrap_or("");
        assert!(
            !code.trim_start().starts_with("retention:")
                && !code.trim_start().starts_with("claimDays:")
                && !code.trim_start().starts_with("tombstoneDays:"),
            "chart/values.yaml sets a retention window: {line}"
        );
    }
}

#[test]
fn the_ci_values_state_30() {
    let ci = read("chart/ci/values.yaml");
    let lines: Vec<&str> = ci
        .lines()
        .filter(|l| !l.trim_start().starts_with('#'))
        .collect();
    let at = lines
        .iter()
        .position(|l| *l == "retention:")
        .expect("chart/ci/values.yaml has a retention block");
    assert_eq!(lines[at + 1], "  claimDays: 30");
    assert_eq!(lines[at + 2], "  tombstoneDays: 30");
}

#[test]
fn the_deployment_renders_the_variable_from_the_key() {
    let deployment = read("chart/templates/deployment.yaml");
    let at = deployment
        .find("- name: RETENTION_CLAIM_DAYS")
        .expect("the Deployment renders RETENTION_CLAIM_DAYS");
    let value = deployment[at..].lines().nth(1).expect("its value line");
    assert!(value.contains("required"), "{value}");
    assert!(value.contains("claimDays"), "{value}");
}

#[test]
fn the_binary_names_the_tombstone_chart_key_and_the_variable() {
    assert_eq!(TOMBSTONE_DAYS_KEY, "RETENTION_TOMBSTONE_DAYS");
    assert_eq!(TOMBSTONE_DAYS_CHART_KEY, "retention.tombstoneDays");
    assert_eq!((TOMBSTONE_DAYS_MIN, TOMBSTONE_DAYS_MAX), (1, 3650));
}

#[test]
fn the_schema_requires_a_tombstone_integer_from_1_to_3650() {
    let s = schema();
    let block = &s["properties"]["retention"];
    let leaf = &block["properties"]["tombstoneDays"];
    assert_eq!(leaf["type"], "integer");
    assert_eq!(leaf["minimum"], 1);
    assert_eq!(leaf["maximum"], 3650);
    assert_eq!(
        leaf["minimum"].as_u64(),
        Some(u64::from(TOMBSTONE_DAYS_MIN))
    );
    assert_eq!(
        leaf["maximum"].as_u64(),
        Some(u64::from(TOMBSTONE_DAYS_MAX))
    );
    let required: Vec<&str> = block["required"]
        .as_array()
        .expect("retention.required")
        .iter()
        .filter_map(|v| v.as_str())
        .collect();
    assert!(required.contains(&"tombstoneDays"), "{required:?}");
}

#[test]
fn the_deployment_renders_the_tombstone_variable_from_the_key() {
    let deployment = read("chart/templates/deployment.yaml");
    let at = deployment
        .find("- name: RETENTION_TOMBSTONE_DAYS")
        .expect("the Deployment renders RETENTION_TOMBSTONE_DAYS");
    let value = deployment[at..].lines().nth(1).expect("its value line");
    assert!(value.contains("required"), "{value}");
    assert!(value.contains("tombstoneDays"), "{value}");
}
