use super::{env_required, parse_listen_addr};

/// MUTATION: reverting to a bare `.parse()?` turns this red — the
/// message becomes the standard library's "invalid socket address
/// syntax", naming neither `LISTEN` nor the value.
#[test]
fn an_unusable_address_names_the_key_and_the_value() {
    let err = parse_listen_addr("LISTEN", "notanaddr").unwrap_err();
    assert!(err.contains("LISTEN"), "must name the variable: {err}");
    assert!(err.contains("notanaddr"), "must show the value: {err}");
}

#[test]
fn a_usable_address_is_returned_verbatim() {
    let addr = parse_listen_addr("LISTEN", "0.0.0.0:50051").unwrap();
    assert_eq!(addr.to_string(), "0.0.0.0:50051");
}

// Each test owns a UNIQUE key. `std::env` is process-global and `cargo test`
// runs these on threads of one process, so tests sharing a variable name
// would pass or fail depending on scheduling.

/// The case a naive test omits, and the only one that proves the value is
/// USED. A test that merely asserts "boot succeeds" passes just as happily
/// with a compiled-in default still in place behind the read.
#[test]
fn a_set_value_is_returned_verbatim() {
    std::env::set_var("YADGAR_TEST_TASK_DB_PRESENT", "0.0.0.0:50051");
    assert_eq!(
        env_required("YADGAR_TEST_TASK_DB_PRESENT").as_deref(),
        Ok("0.0.0.0:50051")
    );
}

#[test]
fn an_absent_knob_refuses_and_names_itself() {
    std::env::remove_var("YADGAR_TEST_TASK_DB_ABSENT");
    let err = env_required("YADGAR_TEST_TASK_DB_ABSENT").unwrap_err();
    assert!(
        err.contains("YADGAR_TEST_TASK_DB_ABSENT"),
        "the refusal must name the knob, got: {err}"
    );
    assert!(err.contains("NOT SET"), "got: {err}");
}

/// **THE CASE THAT DISCRIMINATES.** Helm renders an unset value as `""`, so
/// a nulled chart value arrives here as set-but-empty rather than as absent.
/// An implementation that collapses the two into one branch is the defect
/// this estate found three separate times in one week, so the messages are
/// asserted to DIFFER rather than merely to exist.
#[test]
fn an_empty_knob_refuses_with_its_own_message() {
    std::env::set_var("YADGAR_TEST_TASK_DB_EMPTY", "");
    std::env::remove_var("YADGAR_TEST_TASK_DB_EMPTY_ABSENT");
    let empty = env_required("YADGAR_TEST_TASK_DB_EMPTY").unwrap_err();
    let absent = env_required("YADGAR_TEST_TASK_DB_EMPTY_ABSENT").unwrap_err();
    assert!(empty.contains("set but EMPTY"), "got: {empty}");
    assert!(
        empty.replace("YADGAR_TEST_TASK_DB_EMPTY", "K")
            != absent.replace("YADGAR_TEST_TASK_DB_EMPTY_ABSENT", "K"),
        "empty and absent must not share one message"
    );
}
