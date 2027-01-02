//! Unit tests for secret retention, thread cache cleanup, and status precedence.

use std::collections::{HashMap, HashSet};

use dispatch_core::{AgentId, ExecutionId, RuntimeKind};
use serde_json::json;
use zeroize::Zeroizing;

use crate::runtime::types::{RuntimeSessionHandle, RuntimeSessionStatus};

use super::super::cache::{CodexCacheState, CodexProgressWatermark};
use super::super::protocol::{
    CodexThreadStatusWire, CodexThreadWire, CodexTurnWire, map_codex_thread_status,
    verify_thread_already_stopped,
};
use super::super::secrets::{MAX_RETAINED_SESSION_SECRETS, SessionSecretCache};

#[test]
fn active_session_secrets_stay_pinned_while_retired_sessions_are_bounded() {
    let mut cache = SessionSecretCache::default();
    let active_exec = ExecutionId::new("exec-active-pinned").unwrap();
    cache.insert(
        active_exec.clone(),
        "thread-active".to_string(),
        vec![Zeroizing::new("tok-active".to_string())],
        false,
    );

    // Insert and retire more than `MAX_RETAINED_SESSION_SECRETS` standalone runs without
    // invoking `remove_by_execution`.
    let total_retired = MAX_RETAINED_SESSION_SECRETS + 64;
    for i in 0..total_retired {
        let eid = ExecutionId::new(format!("exec-retired-{i}")).unwrap();
        let sid = format!("thread-retired-{i}");
        cache.insert(
            eid.clone(),
            sid.clone(),
            vec![Zeroizing::new(format!("tok-retired-{i}"))],
            false,
        );
        cache.retire(&eid, &sid);
    }

    // Active session MUST still be pinned and return its secret.
    let active_secrets: Vec<String> = cache
        .get("thread-active")
        .into_iter()
        .map(|z| z.to_string())
        .collect();
    assert_eq!(active_secrets, vec!["tok-active".to_string()]);

    // Retired storage MUST remain strictly bounded at `MAX_RETAINED_SESSION_SECRETS`.
    let retired_entry_count: usize = cache.retired_by_session.values().map(HashMap::len).sum();
    assert_eq!(cache.retired_order.len(), MAX_RETAINED_SESSION_SECRETS);
    assert_eq!(retired_entry_count, MAX_RETAINED_SESSION_SECRETS);
    assert!(cache.get("thread-retired-0").is_empty());
    assert_eq!(
        cache
            .get(&format!("thread-retired-{}", total_retired - 1))
            .len(),
        1
    );

    // Removing the active execution cleans it up cleanly.
    assert_eq!(
        cache.remove_by_execution(&active_exec),
        vec!["thread-active".to_string()]
    );
    assert!(cache.get("thread-active").is_empty());
}

#[test]
fn retired_fifo_on_shared_session_preserves_recency_and_bounds_entries() {
    let mut cache = SessionSecretCache::default();
    let exec_early = ExecutionId::new("exec-shared-early").unwrap();
    let exec_late = ExecutionId::new("exec-shared-late").unwrap();

    // 1) `exec_early` retires first on `"shared"`.
    cache.insert(
        exec_early.clone(),
        "shared".to_string(),
        vec![Zeroizing::new("tok-early".to_string())],
        true,
    );
    // 2) Fill remaining slots up to `MAX_RETAINED_SESSION_SECRETS - 1` with distinct sessions.
    for i in 0..(MAX_RETAINED_SESSION_SECRETS - 2) {
        let eid = ExecutionId::new(format!("exec-mid-{i}")).unwrap();
        cache.insert(
            eid,
            format!("mid-{i}"),
            vec![Zeroizing::new(format!("tok-mid-{i}"))],
            true,
        );
    }
    // 3) `exec_late` retires freshly on the same `"shared"` session, filling the 1024th slot.
    cache.insert(
        exec_late.clone(),
        "shared".to_string(),
        vec![Zeroizing::new("tok-late".to_string())],
        true,
    );
    assert_eq!(cache.retired_order.len(), MAX_RETAINED_SESSION_SECRETS);

    // 4) One more unrelated retirement MUST evict ONLY `exec_early`, keeping `exec_late`!
    cache.insert(
        ExecutionId::new("exec-overflow-1").unwrap(),
        "overflow-1".to_string(),
        vec![Zeroizing::new("tok-overflow-1".to_string())],
        true,
    );
    let remaining_shared: Vec<String> = cache
        .get("shared")
        .into_iter()
        .map(|z| z.to_string())
        .collect();
    assert_eq!(remaining_shared, vec!["tok-late".to_string()]);

    // 5) Retiring > MAX entries all on the SAME `"shared"` session stays strictly bounded.
    for i in 0..(MAX_RETAINED_SESSION_SECRETS + 32) {
        cache.insert(
            ExecutionId::new(format!("exec-same-{i}")).unwrap(),
            "shared".to_string(),
            vec![Zeroizing::new(format!("tok-same-{i}"))],
            true,
        );
    }
    assert_eq!(cache.retired_order.len(), MAX_RETAINED_SESSION_SECRETS);
    assert_eq!(
        cache.retired_by_session.get("shared").map(HashMap::len),
        Some(MAX_RETAINED_SESSION_SECRETS)
    );
}

#[test]
fn duplicate_execution_distinct_sessions_do_not_clobber_or_mis_retire() {
    let mut cache = SessionSecretCache::default();
    let dup_exec = ExecutionId::new("exec-dup-launch").unwrap();

    cache.insert(
        dup_exec.clone(),
        "thread-1".to_string(),
        vec![Zeroizing::new("tok-1".to_string())],
        false,
    );
    cache.insert(
        dup_exec.clone(),
        "thread-2".to_string(),
        vec![Zeroizing::new("tok-2".to_string())],
        false,
    );

    // Both threads keep their active secrets.
    assert_eq!(cache.get("thread-1").len(), 1);
    assert_eq!(cache.get("thread-2").len(), 1);

    // Retiring `(dup_exec, "thread-1")` MUST leave `(dup_exec, "thread-2")` pinned active!
    cache.retire(&dup_exec, "thread-1");
    assert!(!cache.has_active_session("thread-1"));
    assert!(cache.has_active_session("thread-2"));
    assert_eq!(cache.get("thread-1").len(), 1);
    assert_eq!(cache.get("thread-2").len(), 1);

    // Releasing `dup_exec` cleans up both threads.
    let touched: HashSet<String> = cache.remove_by_execution(&dup_exec).into_iter().collect();
    assert_eq!(
        touched,
        HashSet::from(["thread-1".to_string(), "thread-2".to_string()])
    );
    assert!(cache.get("thread-1").is_empty());
    assert!(cache.get("thread-2").is_empty());
}

#[test]
fn shared_session_release_clears_thread_caches_when_only_retired_sibling_remains() {
    let mut state = CodexCacheState::default();
    let exec_a = ExecutionId::new("exec-shared-a").unwrap();
    let exec_b = ExecutionId::new("exec-shared-b").unwrap();

    // `exec_a` is retired (terminal) on `"thread-shared"`; `exec_b` is active on `"thread-shared"`.
    state.session_secrets.insert(
        exec_a.clone(),
        "thread-shared".to_string(),
        vec![Zeroizing::new("tok-a".to_string())],
        true,
    );
    state.session_secrets.insert(
        exec_b.clone(),
        "thread-shared".to_string(),
        vec![Zeroizing::new("tok-b".to_string())],
        false,
    );
    state
        .active_turns
        .insert("thread-shared".to_string(), "turn-b".to_string());
    state.progress_watermarks.insert(
        "thread-shared".to_string(),
        CodexProgressWatermark {
            turn_count: 1,
            latest_turn_id: Some("turn-b".to_string()),
            latest_turn_items: 0,
        },
    );
    state.notified_threads.insert("thread-shared".to_string());

    let both: HashSet<String> = state
        .session_secrets
        .get("thread-shared")
        .into_iter()
        .map(|z| z.to_string())
        .collect();
    assert!(both.contains("tok-a"));
    assert!(both.contains("tok-b"));

    // Releasing active `exec_b` while retired `exec_a` remains MUST clear active thread caches
    // (`active_turns`, `progress_watermarks`, `notified_threads`) while keeping `exec_a`'s
    // retired secret intact for repeat redaction!
    state.release_reconciled_slot(&exec_b);
    assert!(!state.active_turns.contains_key("thread-shared"));
    assert!(!state.progress_watermarks.contains_key("thread-shared"));
    assert!(!state.notified_threads.contains("thread-shared"));
    let remaining: Vec<String> = state
        .session_secrets
        .get("thread-shared")
        .into_iter()
        .map(|z| z.to_string())
        .collect();
    assert_eq!(remaining, vec!["tok-a".to_string()]);

    // Releasing `exec_a` drops the final retired secret.
    state.release_reconciled_slot(&exec_a);
    assert!(state.session_secrets.get("thread-shared").is_empty());
}

#[test]
fn clear_thread_caches_guards_idempotency_removal_and_thread_status_precedence() {
    let mut state = CodexCacheState::default();
    let make_handle = |exec: &str, sid: &str| RuntimeSessionHandle {
        session_id: sid.to_string(),
        execution_id: ExecutionId::new(exec).unwrap(),
        ticket_id: dispatch_core::TicketId::new("ticket-guard").unwrap(),
        agent_id: AgentId::new("agent-guard").unwrap(),
        host_id: None,
        runtime_kind: RuntimeKind::Codex,
        idempotency_key: "shared-idem-key".to_string(),
        profile: None,
    };
    let h1 = make_handle("exec-dup", "thread-1");
    let h2 = make_handle("exec-dup", "thread-2");
    state
        .idempotency
        .insert("shared-idem-key".to_string(), h2.clone());

    // Clearing stale `h1` must NOT evict `h2`'s idempotency entry.
    state.clear_thread_caches(&h1);
    assert_eq!(
        state
            .idempotency
            .get("shared-idem-key")
            .map(|h| h.session_id.as_str()),
        Some("thread-2")
    );

    // Clearing matching `h2` removes it cleanly.
    state.clear_thread_caches(&h2);
    assert!(!state.idempotency.contains_key("shared-idem-key"));

    // `systemError` takes precedence over a stale `inProgress` turn.
    let sys_err_thread = CodexThreadWire {
        id: "t-sys".to_string(),
        status: Some(CodexThreadStatusWire {
            kind: "systemError".to_string(),
            error: Some(json!({ "message": "worker crashed" })),
        }),
        turns: vec![CodexTurnWire {
            id: "turn-1".to_string(),
            status: "inProgress".to_string(),
            items: vec![],
            error: None,
        }],
    };
    assert!(matches!(
        map_codex_thread_status(&sys_err_thread, &[]),
        RuntimeSessionStatus::Failed { .. }
    ));

    // `notLoaded` with a stale `inProgress` turn reports `Disconnected` (triggers reattach).
    let unloaded_thread = CodexThreadWire {
        id: "t-unloaded".to_string(),
        status: Some(CodexThreadStatusWire {
            kind: "notLoaded".to_string(),
            error: None,
        }),
        turns: vec![CodexTurnWire {
            id: "turn-1".to_string(),
            status: "inProgress".to_string(),
            items: vec![],
            error: None,
        }],
    };
    assert!(matches!(
        map_codex_thread_status(&unloaded_thread, &[]),
        RuntimeSessionStatus::Disconnected { .. }
    ));

    // Both `map_codex_thread_status` and `verify_thread_already_stopped` fail closed on
    // unknown/missing thread status even when `turns` contains a prior `completed` turn.
    let unknown_status_thread = CodexThreadWire {
        id: "t-unknown".to_string(),
        status: Some(CodexThreadStatusWire {
            kind: "mysteryState".to_string(),
            error: None,
        }),
        turns: vec![CodexTurnWire {
            id: "turn-1".to_string(),
            status: "completed".to_string(),
            items: vec![],
            error: None,
        }],
    };
    assert!(matches!(
        map_codex_thread_status(&unknown_status_thread, &[]),
        RuntimeSessionStatus::Unknown { .. }
    ));
    assert!(verify_thread_already_stopped(&unknown_status_thread, &[]).is_none());
}
