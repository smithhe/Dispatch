//! Unit tests for Linear action matching and transient PostgreSQL errors.

use super::retry::is_transient_pg_sqlstate;
use super::timestamps::{is_create_action, is_delete_action};

#[test]
fn action_helpers_match_trimmed_case_insensitive_create_and_delete_variants() {
    for action in ["create", "CREATE", "created", " Created ", "\tCREATED\n"] {
        assert!(
            is_create_action(action),
            "expected `{action}` to match create action"
        );
        assert!(
            !is_delete_action(action),
            "expected `{action}` not to match delete action"
        );
    }

    for action in [
        "delete",
        "DELETE",
        "deleted",
        " Deleted ",
        "remove",
        "REMOVE",
        "removed",
        " Removed ",
    ] {
        assert!(
            is_delete_action(action),
            "expected `{action}` to match delete action"
        );
        assert!(
            !is_create_action(action),
            "expected `{action}` not to match create action"
        );
    }

    for action in ["", " ", "update", "updated", "restore", "archive"] {
        assert!(!is_create_action(action));
        assert!(!is_delete_action(action));
    }
}

#[test]
fn transient_pg_sqlstate_classifies_connection_resource_lock_and_operator_codes() {
    for code in [
        "08000", "08003", "08006", "40001", "40P01", "53300", "55P03", "57014", "57P01", "57P02",
        "57P03",
    ] {
        assert!(
            is_transient_pg_sqlstate(code),
            "expected {code} to be classified as transient"
        );
    }
    for code in ["22P02", "23505", "23503", "23514", "42601"] {
        assert!(
            !is_transient_pg_sqlstate(code),
            "expected {code} NOT to be classified as transient"
        );
    }
}
