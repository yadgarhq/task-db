//! `retention.claimDays`: the D9 claim replay window (stage B1, ADR-1841).
//!
//! Schema-required in the chart with no default, R-b in the ADR-0705 list
//! (docs#290): the estate sets it. No compiled-in default either (ADR-0569).
//! The bounds are the chart schema's, `minimum` 2 and `maximum` 3650, and
//! `tests/chart_retention.rs` pins the two copies together.

use super::{env_parsed, BootError};

pub const CLAIM_DAYS_KEY: &str = "RETENTION_CLAIM_DAYS";
pub const CLAIM_DAYS_CHART_KEY: &str = "retention.claimDays";
/// The shortest window: a same-day retry still replays.
pub const CLAIM_DAYS_MIN: u32 = 2;
/// The longest window, ten years. No value means forever (ADR-1841 (b)).
pub const CLAIM_DAYS_MAX: u32 = 3650;

/// Read the window, refusing an absent, empty, unparsable or out-of-range
/// value with the variable and the chart key named.
pub fn claim_retention_days(env: impl Fn(&str) -> Option<String>) -> Result<u32, BootError> {
    let days: u32 = env_parsed(&env, CLAIM_DAYS_KEY, CLAIM_DAYS_CHART_KEY)?;
    if (CLAIM_DAYS_MIN..=CLAIM_DAYS_MAX).contains(&days) {
        Ok(days)
    } else {
        Err(BootError::OutOfRange {
            key: CLAIM_DAYS_KEY,
            chart_key: CLAIM_DAYS_CHART_KEY,
            value: days,
            min: CLAIM_DAYS_MIN,
            max: CLAIM_DAYS_MAX,
        })
    }
}
