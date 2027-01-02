use crate::runtime::codex_compact::{
    CodexCompactMachine, CompactErrorId, CompactErrorKind, CompactEvent, CompactExitResolution,
    CompactState, CompactTokenUsage, CompactTransportResolution, CompactTurnOutcome, TurnKey,
};

fn any_turn_key_two() -> TurnKey {
    if kani::any::<bool>() {
        TurnKey(1)
    } else {
        TurnKey(2)
    }
}

fn any_opt_turn_key_two() -> Option<TurnKey> {
    match kani::any::<u8>() % 3 {
        0 => None,
        1 => Some(TurnKey(1)),
        _ => Some(TurnKey(2)),
    }
}

fn any_outcome(err_tag: u32) -> CompactTurnOutcome {
    if kani::any::<bool>() {
        CompactTurnOutcome::Ok
    } else {
        CompactTurnOutcome::Err(CompactErrorId(err_tag))
    }
}

fn any_event_for_turn(key: TurnKey, err_tag: u32) -> CompactEvent {
    match kani::any::<u8>() % 5 {
        0 => CompactEvent::TurnStarted(key),
        1 => CompactEvent::CompactionItem {
            turn_id: Some(key),
            completed: kani::any(),
        },
        2 => CompactEvent::ThreadCompacted(Some(key)),
        3 => CompactEvent::TokenUsage {
            turn_id: Some(key),
            usage: CompactTokenUsage {
                used_tokens: 1000,
                max_tokens: Some(10_000),
            },
        },
        _ => CompactEvent::TurnOutcome {
            turn_id: Some(key),
            outcome: any_outcome(err_tag),
        },
    }
}

fn any_untagged_event(err_tag: u32) -> CompactEvent {
    match kani::any::<u8>() % 4 {
        0 => CompactEvent::CompactionItem {
            turn_id: None,
            completed: kani::any(),
        },
        1 => CompactEvent::ThreadCompacted(None),
        2 => CompactEvent::TokenUsage {
            turn_id: None,
            usage: CompactTokenUsage {
                used_tokens: 500,
                max_tokens: None,
            },
        },
        _ => CompactEvent::TurnOutcome {
            turn_id: None,
            outcome: any_outcome(err_tag),
        },
    }
}

fn any_compact_event_two(err_tag: u32) -> CompactEvent {
    match kani::any::<u8>() % 5 {
        0 => CompactEvent::TurnStarted(any_turn_key_two()),
        1 => CompactEvent::CompactionItem {
            turn_id: any_opt_turn_key_two(),
            completed: kani::any(),
        },
        2 => CompactEvent::ThreadCompacted(any_opt_turn_key_two()),
        3 => CompactEvent::TokenUsage {
            turn_id: any_opt_turn_key_two(),
            usage: CompactTokenUsage {
                used_tokens: 1200,
                max_tokens: if kani::any::<bool>() {
                    Some(20_000)
                } else {
                    None
                },
            },
        },
        _ => CompactEvent::TurnOutcome {
            turn_id: any_opt_turn_key_two(),
            outcome: any_outcome(err_tag),
        },
    }
}

/// Direct production proof over `CodexCompactMachine`: a pinned turn can NEVER be completed,
/// marked, or failed by another turn's events, and a terminal result is emitted at most once.
#[kani::proof]
#[kani::unwind(4)]
fn verify_codex_compact_pinned_isolation_and_terminal_once() {
    let pinned_id = any_turn_key_two();
    let other_id = if pinned_id == TurnKey(1) {
        TurnKey(2)
    } else {
        TurnKey(1)
    };

    let mut m = CodexCompactMachine::<2, 2>::new();
    assert!(m.on_compact_ack(Some(pinned_id)).is_none());
    assert!(
        m.state()
            == CompactState::Pinned {
                turn_id: pinned_id,
                saw_marker: false,
            }
    );
    assert!(!m.should_arm_grace());

    // Two arbitrary events belonging to `other_id` can NEVER complete, fail, or mark `pinned_id`.
    let e0 = any_event_for_turn(other_id, 10);
    let e1 = any_event_for_turn(other_id, 11);
    assert!(m.on_event(e0).is_none());
    assert!(m.on_event(e1).is_none());
    assert!(
        m.state()
            == CompactState::Pinned {
                turn_id: pinned_id,
                saw_marker: false,
            }
    );
    assert!(m.terminal().is_none());
    assert!(m.resolve_on_exit(true) == CompactExitResolution::Fallback);
    assert!(m.resolve_on_exit(false) == CompactExitResolution::Fallback);
    assert!(m.resolved_usage().is_none());

    // Matching outcome for `pinned_id` emits the exact terminal result once.
    let target_outcome = any_outcome(99);
    let term = m.on_event(CompactEvent::TurnOutcome {
        turn_id: Some(pinned_id),
        outcome: target_outcome,
    });
    match target_outcome {
        CompactTurnOutcome::Ok => {
            assert!(term == Some(Ok(())));
        }
        CompactTurnOutcome::Err(id) => {
            assert!(term == Some(Err(CompactErrorKind::ProviderFailure(id))));
        }
    }

    // Terminal result is emitted at most once: subsequent events and duplicate acks return `None`.
    assert!(m.on_event(any_compact_event_two(100)).is_none());
    assert!(m.on_compact_ack(Some(pinned_id)).is_none());
    assert!(m.on_compact_ack(None).is_none());
    assert!(!m.should_arm_grace());

    if let CompactTurnOutcome::Err(id) = target_outcome {
        assert!(
            m.resolve_on_exit(kani::any())
                == CompactExitResolution::Failed(CompactErrorKind::ProviderFailure(id))
        );
        assert!(
            m.resolve_on_transport_error()
                == CompactTransportResolution::Failed(CompactErrorKind::ProviderFailure(id))
        );
    }
}

/// Direct production proof over `CodexCompactMachine`: when `ack_turn_id = Some(pinned)`,
/// pre-ack replay ignores ALL untagged pre-ack events, preserves trailing `TokenUsage` after
/// a terminal outcome, and treats duplicate acks as no-ops.
#[kani::proof]
#[kani::unwind(4)]
fn verify_codex_compact_pre_ack_pinned_untagged_filtering_and_usage() {
    let pinned = TurnKey(1);

    // 1. Explicit `ack_turn_id = Some(pinned)` ignores arbitrary pre-ack untagged events.
    let mut m = CodexCompactMachine::<2, 2>::new();
    assert!(m.on_event(any_untagged_event(1)).is_none());
    assert!(m.on_event(any_untagged_event(2)).is_none());
    assert!(m.pre_ack_len() == 2);
    assert!(m.resolve_on_exit(kani::any()) == CompactExitResolution::Fallback);

    assert!(m.on_compact_ack(Some(pinned)).is_none());
    assert!(
        m.state()
            == CompactState::Pinned {
                turn_id: pinned,
                saw_marker: false,
            }
    );
    assert!(m.resolve_on_exit(true) == CompactExitResolution::Fallback);
    assert!(m.resolve_on_exit(false) == CompactExitResolution::Fallback);
    assert!(m.on_compact_ack(None).is_none());
    assert!(m.on_compact_ack(Some(TurnKey(2))).is_none());

    // 2. Trailing `TokenUsage` after a pre-ack terminal outcome is preserved on replay.
    let mut trailing = CodexCompactMachine::<2, 2>::new();
    let outcome = any_outcome(7);
    let has_max: bool = kani::any();
    let usage = CompactTokenUsage {
        used_tokens: 11_500,
        max_tokens: if has_max { Some(200_000) } else { None },
    };
    assert!(
        trailing
            .on_event(CompactEvent::TurnOutcome {
                turn_id: Some(pinned),
                outcome,
            })
            .is_none()
    );
    assert!(
        trailing
            .on_event(CompactEvent::TokenUsage {
                turn_id: Some(pinned),
                usage,
            })
            .is_none()
    );
    let ack_res = trailing.on_compact_ack(Some(pinned));
    match outcome {
        CompactTurnOutcome::Ok => {
            assert!(ack_res == Some(Ok(())));
        }
        CompactTurnOutcome::Err(id) => {
            assert!(ack_res == Some(Err(CompactErrorKind::ProviderFailure(id))));
        }
    }
    assert!(trailing.resolved_usage() == Some(usage));
    assert!(trailing.on_event(any_compact_event_two(8)).is_none());
}

/// Direct production proof over `CodexCompactMachine`: pre-ack replay preserves exact arrival
/// order (stale marker cleared by later turn vs attributed to current turn).
#[kani::proof]
#[kani::unwind(5)]
fn verify_codex_compact_pre_ack_replay_preserves_arrival_order() {
    let mut order_a = CodexCompactMachine::<3, 2>::new();
    assert!(
        order_a
            .on_event(CompactEvent::TurnStarted(TurnKey(1)))
            .is_none()
    );
    assert!(
        order_a
            .on_event(CompactEvent::ThreadCompacted(None))
            .is_none()
    );
    assert!(
        order_a
            .on_event(CompactEvent::TurnStarted(TurnKey(2)))
            .is_none()
    );
    assert!(order_a.on_compact_ack(None).is_none());
    assert!(!order_a.should_arm_grace());
    assert!(order_a.resolve_on_exit(kani::any()) == CompactExitResolution::Fallback);

    let mut order_b = CodexCompactMachine::<3, 2>::new();
    assert!(
        order_b
            .on_event(CompactEvent::TurnStarted(TurnKey(1)))
            .is_none()
    );
    assert!(
        order_b
            .on_event(CompactEvent::TurnStarted(TurnKey(2)))
            .is_none()
    );
    assert!(
        order_b
            .on_event(CompactEvent::ThreadCompacted(None))
            .is_none()
    );
    assert!(order_b.on_compact_ack(None).is_none());
    assert!(order_b.should_arm_grace());
    assert!(order_b.resolve_on_exit(kani::any()) == CompactExitResolution::Ok);
}

fn assert_zero_fail_open_invariants<const Q: usize, const T: usize>(
    m: &CodexCompactMachine<Q, T>,
    ever_emitted_err: bool,
) {
    let is_close: bool = kani::any();
    let exit_res = m.resolve_on_exit(is_close);
    let transport_res = m.resolve_on_transport_error();

    if ever_emitted_err {
        assert!(matches!(exit_res, CompactExitResolution::Failed(_)));
        assert!(matches!(
            transport_res,
            CompactTransportResolution::Failed(_)
        ));
        assert!(!m.should_arm_grace());
    }

    match m.state() {
        CompactState::AwaitingAck => {
            assert!(exit_res == CompactExitResolution::Fallback);
            assert!(!m.should_arm_grace());
        }
        CompactState::Overflowed(err) => {
            assert!(m.terminal() == Some(Err(err)));
            assert!(exit_res == CompactExitResolution::Failed(err));
            assert!(transport_res == CompactTransportResolution::Failed(err));
            assert!(!m.should_arm_grace());
        }
        CompactState::Pinned { saw_marker, .. } => {
            if m.terminal().is_none() && (!is_close || !saw_marker) {
                assert!(exit_res != CompactExitResolution::Ok);
            }
        }
        CompactState::Unpinned {
            active_turn,
            untagged_active,
            legacy_completed,
            idle_post_ack_err,
            pre_ack_untagged_err,
            ..
        } => {
            if active_turn.is_some() {
                assert!(!matches!(idle_post_ack_err, Some((true, _))));
            }
            if m.terminal().is_none() {
                if active_turn.is_none() && untagged_active {
                    assert!(exit_res == CompactExitResolution::Fallback);
                }
                if active_turn.is_none() && !untagged_active && idle_post_ack_err.is_some() {
                    assert!(matches!(exit_res, CompactExitResolution::Failed(_)));
                    assert!(matches!(
                        transport_res,
                        CompactTransportResolution::Failed(_)
                    ));
                }
                if active_turn.is_none()
                    && !untagged_active
                    && legacy_completed
                    && pre_ack_untagged_err.is_some()
                {
                    assert!(matches!(exit_res, CompactExitResolution::Failed(_)));
                    assert!(matches!(
                        transport_res,
                        CompactTransportResolution::Failed(_)
                    ));
                }
            }
        }
    }
}

/// Direct production proof over `CodexCompactMachine`: across arbitrary symbolic pre-ack ->
/// ack -> post-ack transitions, terminal results are emitted at most once, `AwaitingAck`
/// never confirms `Ok`, pending failures NEVER resolve as `Ok`, and `Overflowed` permanently
/// fails closed.
#[kani::proof]
#[kani::unwind(4)]
fn verify_codex_compact_zero_fail_open_pre_ack_to_post_ack() {
    let mut m = CodexCompactMachine::<2, 2>::new();
    let mut emitted_count: u8 = 0;
    let mut ever_emitted_err = false;

    if kani::any::<bool>() {
        assert!(m.on_event(any_compact_event_two(1)).is_none());
    }
    if kani::any::<bool>() {
        assert!(m.on_event(any_compact_event_two(2)).is_none());
    }
    assert!(m.resolve_on_exit(kani::any()) == CompactExitResolution::Fallback);
    assert!(!m.should_arm_grace());

    let ack_id = if kani::any::<bool>() {
        Some(TurnKey(1))
    } else {
        None
    };
    if let Some(term) = m.on_compact_ack(ack_id) {
        emitted_count += 1;
        if term.is_err() {
            ever_emitted_err = true;
        }
    }
    assert!(m.on_compact_ack(None).is_none());

    if let Some(term) = m.on_event(any_compact_event_two(10)) {
        emitted_count += 1;
        if term.is_err() {
            ever_emitted_err = true;
        }
    }

    assert!(emitted_count <= 1);
    assert!(m.tracked_turn_count() <= 2);
    assert!(m.pre_ack_len() <= 2);
    assert_zero_fail_open_invariants(&m, ever_emitted_err);
}

/// Direct production proof over `CodexCompactMachine`: across arbitrary 3-step post-ack
/// symbolic traces (both `Pinned` and `Unpinned`), terminal results are emitted at most once
/// and pending failures on active/idle/untagged candidates NEVER resolve as `Ok`.
#[kani::proof]
#[kani::unwind(4)]
fn verify_codex_compact_zero_fail_open_post_ack_multi_step() {
    let mut m = CodexCompactMachine::<1, 2>::new();
    let mut emitted_count: u8 = 0;
    let mut ever_emitted_err = false;

    let ack_id = if kani::any::<bool>() {
        Some(TurnKey(1))
    } else {
        None
    };
    assert!(m.on_compact_ack(ack_id).is_none());

    if let Some(term) = m.on_event(any_compact_event_two(10)) {
        emitted_count += 1;
        if term.is_err() {
            ever_emitted_err = true;
        }
    }
    if let Some(term) = m.on_event(any_compact_event_two(11)) {
        emitted_count += 1;
        if term.is_err() {
            ever_emitted_err = true;
        }
    }
    if let Some(term) = m.on_event(any_compact_event_two(12)) {
        emitted_count += 1;
        if term.is_err() {
            ever_emitted_err = true;
        }
    }

    assert!(emitted_count <= 1);
    assert!(m.tracked_turn_count() <= 2);
    assert_zero_fail_open_invariants(&m, ever_emitted_err);
}

/// Direct production proof over `CodexCompactMachine`: sticky per-turn failure, pending
/// post-ack untagged failure vs cached `Ok`, pre-ack untagged failure + untagged marker,
/// and duplicate `ThreadCompacted` NEVER fail open as `Ok`.
#[kani::proof]
#[kani::unwind(4)]
fn verify_codex_compact_sticky_turn_error_and_pending_untagged_err() {
    let err1 = CompactErrorId(1);
    let err2 = CompactErrorId(2);
    let is_close: bool = kani::any();

    match kani::any::<u8>() % 4 {
        0 => {
            // Sticky per-turn error: cached `Err` on `t1` can never be masked by a later `Ok`.
            let mut m = CodexCompactMachine::<2, 2>::new();
            assert!(m.on_compact_ack(None).is_none());
            assert!(
                m.on_event(CompactEvent::TurnOutcome {
                    turn_id: Some(TurnKey(1)),
                    outcome: CompactTurnOutcome::Err(err1),
                })
                .is_none()
            );
            assert!(
                m.on_event(CompactEvent::ThreadCompacted(Some(TurnKey(1))))
                    .is_none()
            );
            assert!(m.on_event(CompactEvent::TurnStarted(TurnKey(1))).is_none());
            assert!(
                m.on_event(CompactEvent::TurnOutcome {
                    turn_id: Some(TurnKey(1)),
                    outcome: CompactTurnOutcome::Ok,
                }) == Some(Err(CompactErrorKind::ProviderFailure(err1)))
            );
            assert!(
                m.resolve_on_exit(is_close)
                    == CompactExitResolution::Failed(CompactErrorKind::ProviderFailure(err1))
            );
        }
        1 => {
            // Pending post-ack untagged failure + cached `TurnOutcome(t1, Ok)` +
            // `CompactionItem(t1, completed: true)` MUST fail closed with `err1`.
            let mut m = CodexCompactMachine::<2, 2>::new();
            assert!(m.on_compact_ack(None).is_none());
            assert!(
                m.on_event(CompactEvent::TurnOutcome {
                    turn_id: None,
                    outcome: CompactTurnOutcome::Err(err1),
                })
                .is_none()
            );
            assert!(
                m.on_event(CompactEvent::TurnOutcome {
                    turn_id: Some(TurnKey(1)),
                    outcome: CompactTurnOutcome::Ok,
                })
                .is_none()
            );
            assert!(
                m.on_event(CompactEvent::CompactionItem {
                    turn_id: Some(TurnKey(1)),
                    completed: true,
                }) == Some(Err(CompactErrorKind::ProviderFailure(err1)))
            );
        }
        2 => {
            // Pre-ack untagged failure + untagged completion marker MUST fail closed.
            let mut m = CodexCompactMachine::<2, 2>::new();
            assert!(
                m.on_event(CompactEvent::TurnOutcome {
                    turn_id: None,
                    outcome: CompactTurnOutcome::Err(err2),
                })
                .is_none()
            );
            if kani::any::<bool>() {
                assert!(
                    m.on_event(CompactEvent::CompactionItem {
                        turn_id: None,
                        completed: true,
                    })
                    .is_none()
                );
            } else {
                assert!(m.on_event(CompactEvent::ThreadCompacted(None)).is_none());
            }
            let ack_res = m.on_compact_ack(None);
            assert!(!matches!(ack_res, Some(Ok(()))));
            assert!(
                m.resolve_on_exit(is_close)
                    == CompactExitResolution::Failed(CompactErrorKind::ProviderFailure(err2))
            );
            assert!(
                m.resolve_on_transport_error()
                    == CompactTransportResolution::Failed(CompactErrorKind::ProviderFailure(err2))
            );
        }
        _ => {
            // Duplicate `ThreadCompacted(Some(t2))` cannot erase pending failure on `legacy_turn_id = t1`.
            let mut m = CodexCompactMachine::<2, 2>::new();
            assert!(m.on_compact_ack(None).is_none());
            assert!(
                m.on_event(CompactEvent::TurnOutcome {
                    turn_id: Some(TurnKey(1)),
                    outcome: CompactTurnOutcome::Err(err1),
                })
                .is_none()
            );
            assert!(
                m.on_event(CompactEvent::ThreadCompacted(Some(TurnKey(1))))
                    .is_none()
            );
            assert!(
                m.on_event(CompactEvent::ThreadCompacted(Some(TurnKey(2))))
                    .is_none()
            );
            assert!(
                m.resolve_on_exit(is_close)
                    == CompactExitResolution::Failed(CompactErrorKind::ProviderFailure(err1))
            );
        }
    }
}

/// Direct production proof over `CodexCompactMachine`: bounded pre-ack queue overflow fails
/// closed explicitly on lifecycle/terminal events (emitting terminal error at most once and
/// NEVER resolving as `Ok`), while excess `TokenUsage` telemetry drops cleanly.
#[kani::proof]
#[kani::unwind(4)]
fn verify_codex_compact_pre_ack_overflow_never_fails_open() {
    let is_close: bool = kani::any();
    let mut pre = CodexCompactMachine::<2, 2>::new();
    assert!(pre.on_event(any_compact_event_two(1)).is_none());
    assert!(pre.on_event(any_compact_event_two(2)).is_none());
    assert!(pre.is_pre_ack_queue_full());

    let third = any_compact_event_two(3);
    let res = pre.on_event(third);
    if matches!(third, CompactEvent::TokenUsage { .. }) {
        assert!(res.is_none());
        assert!(pre.is_awaiting_ack());
        assert!(pre.pre_ack_len() == 2);
    } else {
        assert!(res == Some(Err(CompactErrorKind::PreAckQueueOverflow)));
        assert!(pre.state() == CompactState::Overflowed(CompactErrorKind::PreAckQueueOverflow));
        assert!(pre.terminal() == Some(Err(CompactErrorKind::PreAckQueueOverflow)));
        assert!(!pre.should_arm_grace());
        assert!(pre.on_event(any_compact_event_two(4)).is_none());
        assert!(pre.on_compact_ack(any_opt_turn_key_two()).is_none());
        assert!(
            pre.resolve_on_exit(is_close)
                == CompactExitResolution::Failed(CompactErrorKind::PreAckQueueOverflow)
        );
        assert!(
            pre.resolve_on_transport_error()
                == CompactTransportResolution::Failed(CompactErrorKind::PreAckQueueOverflow)
        );
    }
}

/// Direct production proof over `CodexCompactMachine`: bounded tracked-turn table overflow
/// fails closed explicitly (never silently dropping lifecycle state or resolving as `Ok`).
#[kani::proof]
#[kani::unwind(4)]
fn verify_codex_compact_turn_table_overflow_fails_closed() {
    let is_close: bool = kani::any();
    let mut table = CodexCompactMachine::<1, 2>::new();
    assert!(table.on_compact_ack(None).is_none());
    assert!(
        table
            .on_event(CompactEvent::TurnOutcome {
                turn_id: Some(TurnKey(1)),
                outcome: CompactTurnOutcome::Ok,
            })
            .is_none()
    );
    assert!(
        table
            .on_event(CompactEvent::TurnOutcome {
                turn_id: Some(TurnKey(2)),
                outcome: CompactTurnOutcome::Ok,
            })
            .is_none()
    );
    assert!(table.tracked_turn_count() == 2);

    let overflow_ev = if kani::any::<bool>() {
        CompactEvent::TurnOutcome {
            turn_id: Some(TurnKey(3)),
            outcome: any_outcome(5),
        }
    } else {
        CompactEvent::ThreadCompacted(Some(TurnKey(3)))
    };
    assert!(table.on_event(overflow_ev) == Some(Err(CompactErrorKind::TurnTableOverflow)));
    assert!(table.state() == CompactState::Overflowed(CompactErrorKind::TurnTableOverflow));
    assert!(table.on_event(any_compact_event_two(6)).is_none());
    assert!(!table.should_arm_grace());
    assert!(
        table.resolve_on_exit(is_close)
            == CompactExitResolution::Failed(CompactErrorKind::TurnTableOverflow)
    );
    assert!(
        table.resolve_on_transport_error()
            == CompactTransportResolution::Failed(CompactErrorKind::TurnTableOverflow)
    );
}

/// Direct production proof over `CodexCompactMachine`: unreferenced telemetry-only entries
/// in the bounded tracked-turn table can be safely evicted so real compaction succeeds.
#[kani::proof]
#[kani::unwind(4)]
fn verify_codex_compact_telemetry_eviction_preserves_compaction() {
    let mut evict = CodexCompactMachine::<1, 2>::new();
    assert!(evict.on_compact_ack(None).is_none());
    assert!(
        evict
            .on_event(CompactEvent::TokenUsage {
                turn_id: Some(TurnKey(1)),
                usage: CompactTokenUsage {
                    used_tokens: 100,
                    max_tokens: None,
                },
            })
            .is_none()
    );
    assert!(
        evict
            .on_event(CompactEvent::TokenUsage {
                turn_id: Some(TurnKey(2)),
                usage: CompactTokenUsage {
                    used_tokens: 200,
                    max_tokens: None,
                },
            })
            .is_none()
    );
    assert!(
        evict
            .on_event(CompactEvent::TurnStarted(TurnKey(3)))
            .is_none()
    );
    assert!(
        evict
            .on_event(CompactEvent::ThreadCompacted(None))
            .is_none()
    );
    assert!(evict.tracked_turn_count() == 2);
    assert!(
        evict.on_event(CompactEvent::TurnOutcome {
            turn_id: Some(TurnKey(3)),
            outcome: CompactTurnOutcome::Ok,
        }) == Some(Ok(()))
    );
}
