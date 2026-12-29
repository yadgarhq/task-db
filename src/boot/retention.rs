//! `retention.claimDays` (stage B1, ADR-1841) and `retention.tombstoneDays`
//! (stage B4, ADR-1721): the two sweep windows.
//!
//! Both are schema-required in the chart with no default, R-b in the ADR-0705
//! list (docs#290): the estate sets them. No compiled-in default either
//! (ADR-0569). The bounds are the chart schema's, and
//! `tests/chart_retention.rs` pins the two copies together.
//!
//! - `retention.claimDays`: 2 to 3650.
//! - `retention.tombstoneDays`: 1 to 3650. The plan states `minimum` 1; the
//!   `maximum` 3650 (ten years) is block-db B8's, so the binary and the schema
//!   bound the same range, as the claim window does.

use super::{env_parsed, BootError};

pub const CLAIM_DAYS_KEY: &str = "RETENTION_CLAIM_DAYS";
pub const CLAIM_DAYS_CHART_KEY: &str = "retention.claimDays";
/// The shortest window: a same-day retry still replays.
pub const CLAIM_DAYS_MIN: u32 = 2;
/// The longest window, ten years. No value means forever (ADR-1841 (b)).
pub const CLAIM_DAYS_MAX: u32 = 3650;

pub const TOMBSTONE_DAYS_KEY: &str = "RETENTION_TOMBSTONE_DAYS";
pub const TOMBSTONE_DAYS_CHART_KEY: &str = "retention.tombstoneDays";
/// The shortest tombstone window: a deleted task survives at least one day.
pub const TOMBSTONE_DAYS_MIN: u32 = 1;
/// The longest tombstone window, ten years.
pub const TOMBSTONE_DAYS_MAX: u32 = 3650;

/// Read the claim window, refusing an absent, empty, unparsable or
/// out-of-range value with the variable and the chart key named.
pub fn claim_retention_days(env: impl Fn(&str) -> Option<String>) -> Result<u32, BootError> {
    bounded(
        &env,
        CLAIM_DAYS_KEY,
        CLAIM_DAYS_CHART_KEY,
        CLAIM_DAYS_MIN,
        CLAIM_DAYS_MAX,
        "below 2 a same-day retry stops replaying, and 3650 is ten years.",
    )
}

/// Read the tombstone window, refusing as [`claim_retention_days`] does.
pub fn tombstone_retention_days(env: impl Fn(&str) -> Option<String>) -> Result<u32, BootError> {
    bounded(
        &env,
        TOMBSTONE_DAYS_KEY,
        TOMBSTONE_DAYS_CHART_KEY,
        TOMBSTONE_DAYS_MIN,
        TOMBSTONE_DAYS_MAX,
        "0 would erase a task at the first pass after its delete, and 3650 is ten years.",
    )
}

fn bounded(
    env: &impl Fn(&str) -> Option<String>,
    key: &'static str,
    chart_key: &'static str,
    min: u32,
    max: u32,
    why: &'static str,
) -> Result<u32, BootError> {
    let days: u32 = env_parsed(env, key, chart_key)?;
    if (min..=max).contains(&days) {
        Ok(days)
    } else {
        Err(BootError::OutOfRange {
            key,
            chart_key,
            value: days,
            min,
            max,
            why,
        })
    }
}
