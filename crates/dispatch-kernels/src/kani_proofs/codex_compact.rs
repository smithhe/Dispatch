use crate::runtime::codex_compact::{
    CodexCompactMachine, CompactErrorId, CompactErrorKind, CompactEvent, CompactExitResolution,
    CompactState, CompactTokenUsage, CompactTransportResolution, CompactTurnOutcome, TurnKey,
};

const fn turn_bit(key: TurnKey) -> u8 {
    if key.0 == 1 { 1 } else { 2 }
}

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
                max_tokens: Some(20_000),
            },
        },
        _ => CompactEvent::TurnOutcome {
            turn_id: any_opt_turn_key_two(),
            outcome: any_outcome(err_tag),
        },
    }
}

/// Independent ghost-state oracle for explicit `ack(Some(TurnKey(1)))` (`Pinned`) traces.
#[derive(Clone, Copy)]
struct PinnedGhost {
    pinned: TurnKey,
    saw_completion_marker: bool,
    pinned_had_err: bool,
    post_ack_untagged_err: bool,
    terminated: bool,
    emitted_count: u8,
    ever_emitted_err: bool,
    ever_emitted_ok: bool,
}

impl PinnedGhost {
    const fn new(pinned: TurnKey) -> Self {
        Self {
            pinned,
            saw_completion_marker: false,
            pinned_had_err: false,
            post_ack_untagged_err: false,
            terminated: false,
            emitted_count: 0,
            ever_emitted_err: false,
            ever_emitted_ok: false,
        }
    }

    fn apply_step(&mut self, ev: CompactEvent, is_pre_ack: bool) {
        if self.terminated {
            return;
        }
        match ev {
            CompactEvent::CompactionItem {
                turn_id: Some(k),
                completed: true,
            } if k == self.pinned => {
                self.saw_completion_marker = true;
            }
            CompactEvent::CompactionItem {
                turn_id: None,
                completed: true,
            } if !is_pre_ack => {
                self.saw_completion_marker = true;
            }
            CompactEvent::ThreadCompacted(Some(k)) if k == self.pinned => {
                self.saw_completion_marker = true;
            }
            CompactEvent::ThreadCompacted(None) if !is_pre_ack => {
                self.saw_completion_marker = true;
            }
            CompactEvent::TurnOutcome {
                turn_id: Some(k),
                outcome,
            } if k == self.pinned => {
                if matches!(outcome, CompactTurnOutcome::Err(_)) {
                    self.pinned_had_err = true;
                }
                self.terminated = true;
            }
            CompactEvent::TurnOutcome {
                turn_id: None,
                outcome: CompactTurnOutcome::Err(_),
            } if !is_pre_ack => {
                self.post_ack_untagged_err = true;
                self.terminated = true;
            }
            _ => {}
        }
    }

    fn observe_result(&mut self, res: Option<Result<(), CompactErrorKind>>) {
        if let Some(term) = res {
            self.emitted_count += 1;
            self.terminated = true;
            match term {
                Ok(()) => {
                    assert!(!self.ever_emitted_err);
                    assert!(!self.pinned_had_err);
                    assert!(!self.post_ack_untagged_err);
                    self.ever_emitted_ok = true;
                }
                Err(_) => {
                    self.ever_emitted_err = true;
                }
            }
        }
    }

    fn assert_exit_invariants<const Q: usize, const T: usize>(
        &self,
        m: &CodexCompactMachine<Q, T>,
    ) {
        let is_close: bool = kani::any();
        let exit_res = m.resolve_on_exit(is_close);
        let transport_res = m.resolve_on_transport_error();

        assert!(self.emitted_count <= 1);
        assert!(!m.should_arm_grace());

        if self.ever_emitted_err {
            assert!(matches!(exit_res, CompactExitResolution::Failed(_)));
            assert!(matches!(
                transport_res,
                CompactTransportResolution::Failed(_)
            ));
        }
        if exit_res == CompactExitResolution::Ok && !self.ever_emitted_ok {
            assert!(!self.ever_emitted_err);
            assert!(!self.pinned_had_err);
            assert!(!self.post_ack_untagged_err);
            assert!(is_close);
            assert!(self.saw_completion_marker);
        }
    }
}

/// Independent lightweight bitmask ghost-state oracle for `ack(None)` (`Unpinned`) traces
/// over `{TurnKey(1), TurnKey(2)}`. Independently tracks `marker_seen`,
/// `completion_marker_seen`, `stale_completion_cleared`, `untagged_err_pending`, sticky
/// `turn_has_err` bits, `active_turn_has_err`, and `legacy_turn_has_err` on EVERY emitted
/// `Some(Ok(()))` and EVERY `resolve_on_exit` / grace-expiry `Ok`.
#[derive(Clone, Copy)]
struct UnpinnedGhost {
    turn_has_err: u8,
    turn_has_ok: u8,
    turn_has_marker: u8,
    pinned_mask: u8,
    active_mask: u8,
    pre_ack_mask: u8,
    untagged_active: bool,
    marker_seen: bool,
    completion_marker_seen: bool,
    stale_completion_cleared: bool,
    untagged_err_pending: bool,
    legacy_turn_has_err: bool,
    emitted_count: u8,
    ever_emitted_err: bool,
    ever_emitted_ok: bool,
}

impl UnpinnedGhost {
    const fn new() -> Self {
        Self {
            turn_has_err: 0,
            turn_has_ok: 0,
            turn_has_marker: 0,
            pinned_mask: 0,
            active_mask: 0,
            pre_ack_mask: 0,
            untagged_active: false,
            marker_seen: false,
            completion_marker_seen: false,
            stale_completion_cleared: false,
            untagged_err_pending: false,
            legacy_turn_has_err: false,
            emitted_count: 0,
            ever_emitted_err: false,
            ever_emitted_ok: false,
        }
    }

    fn apply_event(&mut self, ev: CompactEvent, replaying_pre_ack: bool) {
        if self.emitted_count > 0 {
            return;
        }
        match ev {
            CompactEvent::TokenUsage { .. } => {}
            CompactEvent::TurnStarted(k) => {
                if self.pinned_mask == 0
                    && !self.untagged_active
                    && (replaying_pre_ack || self.active_mask == 0)
                {
                    let kb = turn_bit(k);
                    let marked = (self.turn_has_marker & kb) != 0;
                    if replaying_pre_ack {
                        self.pre_ack_mask = kb;
                    } else {
                        self.active_mask = kb;
                        self.pre_ack_mask = 0;
                    }
                    if self.completion_marker_seen && !marked {
                        self.stale_completion_cleared = true;
                    } else if marked {
                        self.stale_completion_cleared = false;
                    }
                    self.marker_seen = marked;
                    self.completion_marker_seen = marked;
                    self.untagged_err_pending = false;
                    self.legacy_turn_has_err = false;
                }
            }
            CompactEvent::CompactionItem {
                turn_id: Some(k),
                completed,
            } => {
                let kb = turn_bit(k);
                if self.pinned_mask != 0 {
                    if self.pinned_mask == kb && completed {
                        self.marker_seen = true;
                        self.completion_marker_seen = true;
                        self.stale_completion_cleared = false;
                        self.turn_has_marker |= kb;
                    }
                } else if !(self.active_mask != 0
                    && self.active_mask != kb
                    && (self.turn_has_marker & self.active_mask) != 0)
                {
                    if completed {
                        self.turn_has_marker |= kb;
                    }
                    let saw_m = completed || (self.turn_has_marker & kb) != 0;
                    let has_cached_outcome = ((self.turn_has_err | self.turn_has_ok) & kb) != 0;
                    if !saw_m && !has_cached_outcome {
                        self.untagged_err_pending = false;
                        self.legacy_turn_has_err = false;
                    }
                    if !((saw_m || has_cached_outcome) && self.legacy_turn_has_err) {
                        self.pinned_mask = kb;
                        self.active_mask = 0;
                    }
                    self.pre_ack_mask = 0;
                    self.untagged_active = false;
                    self.marker_seen = true;
                    if saw_m {
                        self.completion_marker_seen = true;
                        self.stale_completion_cleared = false;
                    }
                }
            }
            CompactEvent::CompactionItem {
                turn_id: None,
                completed,
            } => {
                if self.pinned_mask != 0 || self.active_mask != 0 {
                    if self.active_mask != 0 {
                        self.pinned_mask = self.active_mask;
                        self.active_mask = 0;
                    }
                    self.marker_seen = true;
                    if completed || (self.turn_has_marker & self.pinned_mask) != 0 {
                        self.completion_marker_seen = true;
                        self.stale_completion_cleared = false;
                        self.turn_has_marker |= self.pinned_mask;
                    }
                } else {
                    let clean_pre_ack = self.pre_ack_mask != 0
                        && ((self.turn_has_err | self.turn_has_ok) & self.pre_ack_mask) == 0;
                    if !completed {
                        if clean_pre_ack {
                            let pb = self.pre_ack_mask;
                            let saw_m = (self.turn_has_marker & pb) != 0;
                            if !(saw_m && self.legacy_turn_has_err) {
                                self.pinned_mask = pb;
                                self.marker_seen = true;
                                if saw_m {
                                    self.completion_marker_seen = true;
                                    self.stale_completion_cleared = false;
                                } else {
                                    self.untagged_err_pending = false;
                                    self.legacy_turn_has_err = false;
                                }
                            }
                        } else {
                            self.pre_ack_mask = 0;
                            self.untagged_active = true;
                            if self.completion_marker_seen {
                                self.stale_completion_cleared = true;
                            }
                            self.marker_seen = false;
                            self.completion_marker_seen = false;
                            self.untagged_err_pending = false;
                            self.legacy_turn_has_err = false;
                        }
                    } else {
                        if clean_pre_ack && !self.legacy_turn_has_err {
                            self.pinned_mask = self.pre_ack_mask;
                            self.turn_has_marker |= self.pre_ack_mask;
                        }
                        self.pre_ack_mask = 0;
                        self.untagged_active = false;
                        self.marker_seen = true;
                        self.completion_marker_seen = true;
                        self.stale_completion_cleared = false;
                    }
                }
            }
            CompactEvent::ThreadCompacted(turn_id) => {
                if let Some(k) = turn_id {
                    self.turn_has_marker |= turn_bit(k);
                }
                if self.pinned_mask != 0 {
                    if turn_id.is_none_or(|k| turn_bit(k) == self.pinned_mask) {
                        self.marker_seen = true;
                        self.completion_marker_seen = true;
                        self.stale_completion_cleared = false;
                        self.turn_has_marker |= self.pinned_mask;
                    }
                } else if self.active_mask != 0 {
                    if turn_id.is_none_or(|k| turn_bit(k) == self.active_mask) {
                        self.turn_has_marker |= self.active_mask;
                        self.marker_seen = true;
                        self.completion_marker_seen = true;
                        self.stale_completion_cleared = false;
                    }
                } else if !self.untagged_active {
                    self.marker_seen = true;
                    self.completion_marker_seen = true;
                    self.stale_completion_cleared = false;
                    if let Some(k) = turn_id {
                        if (self.turn_has_err & turn_bit(k)) != 0 {
                            self.legacy_turn_has_err = true;
                        }
                    } else if self.pre_ack_mask != 0 && (self.turn_has_err & self.pre_ack_mask) != 0
                    {
                        self.legacy_turn_has_err = true;
                    }
                }
            }
            CompactEvent::TurnOutcome {
                turn_id: Some(k),
                outcome,
            } => {
                let kb = turn_bit(k);
                match outcome {
                    CompactTurnOutcome::Err(_) => self.turn_has_err |= kb,
                    CompactTurnOutcome::Ok => {
                        if (self.turn_has_err & kb) == 0 {
                            self.turn_has_ok |= kb;
                        }
                    }
                }
                if self.pinned_mask == 0
                    && self.active_mask == kb
                    && matches!(outcome, CompactTurnOutcome::Ok)
                    && (self.turn_has_err & kb) == 0
                    && (self.turn_has_marker & kb) == 0
                {
                    self.active_mask = 0;
                }
            }
            CompactEvent::TurnOutcome {
                turn_id: None,
                outcome: CompactTurnOutcome::Err(_),
            } => {
                self.untagged_err_pending = true;
            }
            CompactEvent::TurnOutcome {
                turn_id: None,
                outcome: CompactTurnOutcome::Ok,
            } => {}
        }
    }

    fn assert_state_turn_error_free(&self, state: CompactState) {
        match state {
            CompactState::AwaitingAck | CompactState::Overflowed(_) => {
                unreachable!("AwaitingAck and Overflowed must never resolve Ok");
            }
            CompactState::Pinned { turn_id, .. } => {
                assert!((self.turn_has_err & turn_bit(turn_id)) == 0);
            }
            CompactState::Unpinned {
                active_turn,
                legacy_turn_id,
                ..
            } => {
                if let Some(a) = active_turn {
                    assert!((self.turn_has_err & turn_bit(a)) == 0);
                }
                if let Some(l) = legacy_turn_id {
                    assert!((self.turn_has_err & turn_bit(l)) == 0);
                }
            }
        }
    }

    fn observe_result<const Q: usize, const T: usize>(
        &mut self,
        m: &CodexCompactMachine<Q, T>,
        res: Option<Result<(), CompactErrorKind>>,
    ) {
        if let Some(term) = res {
            self.emitted_count += 1;
            match term {
                Ok(()) => {
                    assert!(!self.ever_emitted_err);
                    assert!(self.marker_seen);
                    assert!(!self.untagged_err_pending);
                    assert!(!self.legacy_turn_has_err);
                    assert!((self.active_mask & self.turn_has_err) == 0);
                    assert!((self.pinned_mask & self.turn_has_err) == 0);
                    if self.pinned_mask == 0 {
                        assert!(self.completion_marker_seen);
                        assert!(!self.stale_completion_cleared);
                    }
                    self.assert_state_turn_error_free(m.state());
                    self.ever_emitted_ok = true;
                }
                Err(_) => {
                    self.ever_emitted_err = true;
                }
            }
        }
    }

    fn assert_exit_invariants<const Q: usize, const T: usize>(
        &self,
        m: &CodexCompactMachine<Q, T>,
    ) {
        let is_close: bool = kani::any();
        let exit_res = m.resolve_on_exit(is_close);
        let transport_res = m.resolve_on_transport_error();

        assert!(self.emitted_count <= 1);

        if self.ever_emitted_err {
            assert!(matches!(exit_res, CompactExitResolution::Failed(_)));
            assert!(matches!(
                transport_res,
                CompactTransportResolution::Failed(_)
            ));
            assert!(!m.should_arm_grace());
        }

        if exit_res == CompactExitResolution::Ok && !self.ever_emitted_ok {
            assert!(!self.ever_emitted_err);
            assert!(self.marker_seen);
            assert!(self.completion_marker_seen);
            assert!(!self.stale_completion_cleared);
            assert!(!self.untagged_err_pending);
            assert!(!self.legacy_turn_has_err);
            assert!(!self.untagged_active);
            assert!((self.active_mask & self.turn_has_err) == 0);
            assert!((self.pinned_mask & self.turn_has_err) == 0);
            if self.pinned_mask != 0 {
                assert!(is_close);
            }
            self.assert_state_turn_error_free(m.state());
        }
    }
}

/// Direct production proof over `CodexCompactMachine`: a pinned turn can NEVER be completed,
/// marked, or failed by another turn's events, and a terminal result is emitted at most once.
#[kani::proof]
#[kani::unwind(3)]
fn verify_codex_compact_pinned_isolation_and_terminal_once() {
    let pinned_id = any_turn_key_two();
    let other_id = if pinned_id == TurnKey(1) {
        TurnKey(2)
    } else {
        TurnKey(1)
    };

    let mut m = CodexCompactMachine::<0, 2>::new();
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
        assert!(m.is_error_id_live(id));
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
#[kani::unwind(3)]
fn verify_codex_compact_pre_ack_pinned_untagged_filtering_and_usage() {
    let pinned = TurnKey(1);

    // 1. Explicit `ack_turn_id = Some(pinned)` ignores arbitrary pre-ack untagged events,
    //    and `TokenUsage { turn_id: None, .. }` never consumes pre-ack queue capacity.
    let mut m = CodexCompactMachine::<2, 1>::new();
    let e0 = any_untagged_event(1);
    let e1 = any_untagged_event(2);
    assert!(m.on_event(e0).is_none());
    assert!(m.on_event(e1).is_none());
    let expected_len = usize::from(!matches!(
        e0,
        CompactEvent::TokenUsage { turn_id: None, .. }
    )) + usize::from(!matches!(
        e1,
        CompactEvent::TokenUsage { turn_id: None, .. }
    ));
    assert!(m.pre_ack_len() == expected_len);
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
    let mut trailing = CodexCompactMachine::<2, 1>::new();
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
#[kani::unwind(4)]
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

/// Direct production proof over `CodexCompactMachine` with independent ghost oracle:
/// arbitrary pre-ack -> `ack(Some(t1))` -> post-ack transitions satisfy all zero-fail-open
/// and at-most-once invariants.
#[kani::proof]
#[kani::unwind(3)]
fn verify_codex_compact_zero_fail_open_pre_ack_to_pinned() {
    let mut m = CodexCompactMachine::<2, 2>::new();
    let mut ghost = PinnedGhost::new(TurnKey(1));

    let e0 = any_compact_event_two(1);
    let e1 = any_compact_event_two(2);
    assert!(m.on_event(e0).is_none());
    assert!(m.on_event(e1).is_none());
    assert!(m.resolve_on_exit(kani::any()) == CompactExitResolution::Fallback);
    assert!(!m.should_arm_grace());

    let ack_res = m.on_compact_ack(Some(TurnKey(1)));
    ghost.apply_step(e0, true);
    ghost.apply_step(e1, true);
    ghost.observe_result(ack_res);
    assert!(m.on_compact_ack(None).is_none());

    let post_ev = any_compact_event_two(10);
    let post_res = m.on_event(post_ev);
    ghost.apply_step(post_ev, false);
    ghost.observe_result(post_res);

    assert!(m.tracked_turn_count() <= 2);
    assert!(m.pre_ack_len() <= 2);
    ghost.assert_exit_invariants(&m);
}

/// Direct production proof over `CodexCompactMachine` with independent ghost oracle:
/// arbitrary pre-ack -> `ack(None)` -> post-ack transitions satisfy all zero-fail-open
/// invariants on EVERY emitted `Some(Ok(()))` and EVERY `resolve_on_exit` / grace expiry `Ok`.
#[kani::proof]
#[kani::unwind(3)]
fn verify_codex_compact_zero_fail_open_pre_ack_to_unpinned() {
    let mut m = CodexCompactMachine::<2, 2>::new();
    let mut ghost = UnpinnedGhost::new();

    let e0 = any_compact_event_two(1);
    let e1 = any_compact_event_two(2);
    assert!(m.on_event(e0).is_none());
    assert!(m.on_event(e1).is_none());
    assert!(m.resolve_on_exit(kani::any()) == CompactExitResolution::Fallback);
    assert!(!m.should_arm_grace());

    let ack_res = m.on_compact_ack(None);
    ghost.apply_event(e0, true);
    ghost.apply_event(e1, true);
    ghost.observe_result(&m, ack_res);
    assert!(m.on_compact_ack(None).is_none());

    let post_ev = any_compact_event_two(10);
    let post_res = m.on_event(post_ev);
    ghost.apply_event(post_ev, false);
    ghost.observe_result(&m, post_res);

    assert!(m.tracked_turn_count() <= 2);
    assert!(m.pre_ack_len() <= 2);
    ghost.assert_exit_invariants(&m);
}

/// Direct production proof over `CodexCompactMachine` with independent ghost oracle:
/// arbitrary 3-step post-ack `Pinned` traces satisfy all zero-fail-open invariants.
#[kani::proof]
#[kani::unwind(3)]
fn verify_codex_compact_zero_fail_open_post_ack_pinned() {
    let mut m = CodexCompactMachine::<0, 2>::new();
    let mut ghost = PinnedGhost::new(TurnKey(1));

    assert!(m.on_compact_ack(Some(TurnKey(1))).is_none());

    let e0 = any_compact_event_two(10);
    let r0 = m.on_event(e0);
    ghost.apply_step(e0, false);
    ghost.observe_result(r0);

    let e1 = any_compact_event_two(11);
    let r1 = m.on_event(e1);
    ghost.apply_step(e1, false);
    ghost.observe_result(r1);

    let e2 = any_compact_event_two(12);
    let r2 = m.on_event(e2);
    ghost.apply_step(e2, false);
    ghost.observe_result(r2);

    assert!(m.tracked_turn_count() <= 2);
    ghost.assert_exit_invariants(&m);
}

/// Direct production proof over `CodexCompactMachine` with independent ghost oracle:
/// arbitrary 3-step post-ack `Unpinned` traces satisfy all zero-fail-open invariants on
/// EVERY emitted `Some(Ok(()))` and EVERY `resolve_on_exit` / grace expiry `Ok`.
#[kani::proof]
#[kani::unwind(3)]
fn verify_codex_compact_zero_fail_open_post_ack_unpinned() {
    let mut m = CodexCompactMachine::<0, 2>::new();
    let mut ghost = UnpinnedGhost::new();

    assert!(m.on_compact_ack(None).is_none());

    let e0 = any_compact_event_two(10);
    let r0 = m.on_event(e0);
    ghost.apply_event(e0, false);
    ghost.observe_result(&m, r0);

    let e1 = any_compact_event_two(11);
    let r1 = m.on_event(e1);
    ghost.apply_event(e1, false);
    ghost.observe_result(&m, r1);

    let e2 = any_compact_event_two(12);
    let r2 = m.on_event(e2);
    ghost.apply_event(e2, false);
    ghost.observe_result(&m, r2);

    assert!(m.tracked_turn_count() <= 2);
    ghost.assert_exit_invariants(&m);
}

/// Direct production proof over `CodexCompactMachine`: sticky per-turn `Err(t1)` NEVER
/// downgrades to `Ok` — both directly (`Err(t1) -> Ok(t1) -> CompactionItem(t1, true)` without
/// restarting `t1`) and across `TurnStarted(t1) -> Ok(t1)`.
#[kani::proof]
#[kani::unwind(2)]
fn verify_codex_compact_sticky_turn_error() {
    let t1 = TurnKey(1);
    let err1 = CompactErrorId(1);
    let is_close: bool = kani::any();

    // 1. Direct sticky-error guard in `record_turn_outcome` (no TurnStarted(t1)).
    let mut direct = CodexCompactMachine::<0, 1>::new();
    assert!(direct.on_compact_ack(None).is_none());
    assert!(
        direct
            .on_event(CompactEvent::TurnOutcome {
                turn_id: Some(t1),
                outcome: CompactTurnOutcome::Err(err1),
            })
            .is_none()
    );
    assert!(
        direct
            .on_event(CompactEvent::TurnOutcome {
                turn_id: Some(t1),
                outcome: CompactTurnOutcome::Ok,
            })
            .is_none()
    );
    assert!(
        direct.on_event(CompactEvent::CompactionItem {
            turn_id: Some(t1),
            completed: true,
        }) == Some(Err(CompactErrorKind::ProviderFailure(err1)))
    );
    assert!(
        direct.resolve_on_exit(is_close)
            == CompactExitResolution::Failed(CompactErrorKind::ProviderFailure(err1))
    );

    // 2. Sticky error across `TurnStarted(t1) -> Ok(t1)`.
    let mut restarted = CodexCompactMachine::<0, 1>::new();
    assert!(restarted.on_compact_ack(None).is_none());
    assert!(
        restarted
            .on_event(CompactEvent::TurnOutcome {
                turn_id: Some(t1),
                outcome: CompactTurnOutcome::Err(err1),
            })
            .is_none()
    );
    assert!(
        restarted
            .on_event(CompactEvent::ThreadCompacted(Some(t1)))
            .is_none()
    );
    assert!(restarted.on_event(CompactEvent::TurnStarted(t1)).is_none());
    assert!(
        restarted.on_event(CompactEvent::TurnOutcome {
            turn_id: Some(t1),
            outcome: CompactTurnOutcome::Ok,
        }) == Some(Err(CompactErrorKind::ProviderFailure(err1)))
    );
}

/// Direct production proof over `CodexCompactMachine`: explicit stale-completion reset
/// `Item(None, completed: true) -> TurnStarted(t1) -> Ok(t1)` MUST NOT resolve `Ok` (either
/// post-ack or pre-ack).
#[kani::proof]
#[kani::unwind(4)]
fn verify_codex_compact_stale_completion_reset_never_resolves_ok() {
    let t1 = TurnKey(1);
    let is_close: bool = kani::any();

    let mut post = CodexCompactMachine::<3, 1>::new();
    assert!(post.on_compact_ack(None).is_none());
    assert!(
        post.on_event(CompactEvent::CompactionItem {
            turn_id: None,
            completed: true,
        })
        .is_none()
    );
    assert!(post.on_event(CompactEvent::TurnStarted(t1)).is_none());
    assert!(
        post.on_event(CompactEvent::TurnOutcome {
            turn_id: Some(t1),
            outcome: CompactTurnOutcome::Ok,
        })
        .is_none()
    );
    assert!(!post.should_arm_grace());
    assert!(post.resolve_on_exit(is_close) == CompactExitResolution::Fallback);

    let mut pre = CodexCompactMachine::<3, 1>::new();
    assert!(
        pre.on_event(CompactEvent::CompactionItem {
            turn_id: None,
            completed: true,
        })
        .is_none()
    );
    assert!(pre.on_event(CompactEvent::TurnStarted(t1)).is_none());
    assert!(
        pre.on_event(CompactEvent::TurnOutcome {
            turn_id: Some(t1),
            outcome: CompactTurnOutcome::Ok,
        })
        .is_none()
    );
    assert!(pre.on_compact_ack(None).is_none());
    assert!(!pre.should_arm_grace());
    assert!(pre.resolve_on_exit(is_close) == CompactExitResolution::Fallback);
}

/// Direct production proof over `CodexCompactMachine`:
/// - Pending post-ack untagged failure + cached `Ok(t1)` + `CompactionItem(t1, completed: true | false)`
///   MUST fail closed with the untagged error (never clearing it on `item/started(t1)`).
/// - Cached `Ok(t1)` + `item/started(t1)` (`completed: false`) NEVER emits or exits `Ok`
///   without a completion marker, whether the item is tagged or is untagged while `t1` is active.
/// - Pre-ack untagged failure + untagged completion marker MUST fail closed.
/// - Pre-ack `TurnStarted(t1)` + post-ack untagged failure + untagged completion marker MUST fail
///   closed with the untagged error.
#[kani::proof]
#[kani::unwind(3)]
fn verify_codex_compact_pending_untagged_err_and_item_started_guard() {
    let t1 = TurnKey(1);
    let err1 = CompactErrorId(1);
    let err2 = CompactErrorId(2);
    let is_close: bool = kani::any();

    // 1. Pending post-ack untagged Err + cached Ok(t1) + CompactionItem(t1, completed: any).
    let mut m = CodexCompactMachine::<2, 1>::new();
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
            turn_id: Some(t1),
            outcome: CompactTurnOutcome::Ok,
        })
        .is_none()
    );
    let completed: bool = kani::any();
    assert!(
        m.on_event(CompactEvent::CompactionItem {
            turn_id: Some(t1),
            completed,
        }) == Some(Err(CompactErrorKind::ProviderFailure(err1)))
    );
    assert!(
        m.resolve_on_exit(is_close)
            == CompactExitResolution::Failed(CompactErrorKind::ProviderFailure(err1))
    );

    // 2. Cached Ok(t1) + item/started(t1) without completion marker never fails open.
    let mut no_marker = CodexCompactMachine::<2, 1>::new();
    assert!(no_marker.on_compact_ack(None).is_none());
    assert!(
        no_marker
            .on_event(CompactEvent::TurnOutcome {
                turn_id: Some(t1),
                outcome: CompactTurnOutcome::Ok,
            })
            .is_none()
    );
    assert!(
        no_marker
            .on_event(CompactEvent::CompactionItem {
                turn_id: Some(t1),
                completed: false,
            })
            .is_none()
    );
    assert!(no_marker.resolve_on_exit(is_close) == CompactExitResolution::Fallback);

    // Same guard for an untagged item/started while `t1` is the active turn.
    let mut active_no_marker = CodexCompactMachine::<2, 1>::new();
    assert!(active_no_marker.on_compact_ack(None).is_none());
    assert!(
        active_no_marker
            .on_event(CompactEvent::TurnOutcome {
                turn_id: Some(t1),
                outcome: CompactTurnOutcome::Ok,
            })
            .is_none()
    );
    assert!(
        active_no_marker
            .on_event(CompactEvent::TurnStarted(t1))
            .is_none()
    );
    assert!(
        active_no_marker
            .on_event(CompactEvent::CompactionItem {
                turn_id: None,
                completed: false,
            })
            .is_none()
    );
    assert!(active_no_marker.resolve_on_exit(is_close) == CompactExitResolution::Fallback);

    // 3. Pre-ack untagged failure + untagged completion marker MUST fail closed.
    let mut pre = CodexCompactMachine::<2, 1>::new();
    assert!(
        pre.on_event(CompactEvent::TurnOutcome {
            turn_id: None,
            outcome: CompactTurnOutcome::Err(err2),
        })
        .is_none()
    );
    let marker = if kani::any::<bool>() {
        CompactEvent::CompactionItem {
            turn_id: None,
            completed: true,
        }
    } else {
        CompactEvent::ThreadCompacted(None)
    };
    assert!(pre.on_event(marker).is_none());
    let ack_res = pre.on_compact_ack(None);
    assert!(!matches!(ack_res, Some(Ok(()))));
    assert!(
        pre.resolve_on_exit(is_close)
            == CompactExitResolution::Failed(CompactErrorKind::ProviderFailure(err2))
    );
    assert!(
        pre.resolve_on_transport_error()
            == CompactTransportResolution::Failed(CompactErrorKind::ProviderFailure(err2))
    );

    // 4. Pre-ack TurnStarted(t1) + post-ack untagged Err + untagged completion marker MUST emit
    //    the untagged error instead of pinning `t1` and dropping it.
    let mut pre_started = CodexCompactMachine::<2, 1>::new();
    assert!(
        pre_started
            .on_event(CompactEvent::TurnStarted(t1))
            .is_none()
    );
    assert!(pre_started.on_compact_ack(None).is_none());
    assert!(
        pre_started
            .on_event(CompactEvent::TurnOutcome {
                turn_id: None,
                outcome: CompactTurnOutcome::Err(err1),
            })
            .is_none()
    );
    assert!(
        pre_started.on_event(CompactEvent::CompactionItem {
            turn_id: None,
            completed: true,
        }) == Some(Err(CompactErrorKind::ProviderFailure(err1)))
    );
    assert!(
        pre_started.resolve_on_exit(is_close)
            == CompactExitResolution::Failed(CompactErrorKind::ProviderFailure(err1))
    );
}

/// Direct production proof over `CodexCompactMachine`: pre-ack `Err(t1)` +
/// `ThreadCompacted(Some(t1))` (with `idle_post_ack_err == None` so nothing masks
/// `legacy_turn_id`) preserves `Err(t1)` across subsequent `ThreadCompacted(Some(t2))`,
/// untagged `ThreadCompacted(None)`, untagged `CompactionItem(None, completed: true)`,
/// and tagged `CompactionItem(Some(t2), completed: true)`.
#[kani::proof]
#[kani::unwind(3)]
fn verify_codex_compact_legacy_turn_id_preservation_direct() {
    let t1 = TurnKey(1);
    let t2 = TurnKey(2);
    let err1 = CompactErrorId(1);
    let is_close: bool = kani::any();

    let mut m = CodexCompactMachine::<2, 2>::new();
    assert!(
        m.on_event(CompactEvent::TurnOutcome {
            turn_id: Some(t1),
            outcome: CompactTurnOutcome::Err(err1),
        })
        .is_none()
    );
    assert!(
        m.on_event(CompactEvent::ThreadCompacted(Some(t1)))
            .is_none()
    );
    assert!(m.on_compact_ack(None).is_none());
    assert!(matches!(
        m.state(),
        CompactState::Unpinned {
            idle_post_ack_err: None,
            legacy_completed: true,
            legacy_turn_id: Some(TurnKey(1)),
            ..
        }
    ));

    let res = match kani::any::<u8>() % 4 {
        0 => m.on_event(CompactEvent::ThreadCompacted(Some(t2))),
        1 => m.on_event(CompactEvent::ThreadCompacted(None)),
        2 => m.on_event(CompactEvent::CompactionItem {
            turn_id: None,
            completed: true,
        }),
        _ => m.on_event(CompactEvent::CompactionItem {
            turn_id: Some(t2),
            completed: true,
        }),
    };
    assert!(!matches!(res, Some(Ok(()))));
    assert!(
        m.resolve_on_exit(is_close)
            == CompactExitResolution::Failed(CompactErrorKind::ProviderFailure(err1))
    );
    assert!(
        m.resolve_on_transport_error()
            == CompactTransportResolution::Failed(CompactErrorKind::ProviderFailure(err1))
    );
}

/// Direct production proof over `CodexCompactMachine`: pre-ack `TurnStarted(t2) -> Err(t1) ->
/// ThreadCompacted(Some(t1)) -> ack({})` preserves failed legacy candidate `t1` across
/// subsequent `ThreadCompacted(Some(t2))`, untagged `ThreadCompacted(None)`, untagged
/// `CompactionItem(None, completed: true)`, and tagged `CompactionItem(Some(t2), completed: true)`.
#[kani::proof]
#[kani::unwind(4)]
fn verify_codex_compact_legacy_turn_id_preservation_with_pre_ack_turn() {
    let t1 = TurnKey(1);
    let t2 = TurnKey(2);
    let err1 = CompactErrorId(1);
    let is_close: bool = kani::any();

    let mut m = CodexCompactMachine::<3, 2>::new();
    assert!(m.on_event(CompactEvent::TurnStarted(t2)).is_none());
    assert!(
        m.on_event(CompactEvent::TurnOutcome {
            turn_id: Some(t1),
            outcome: CompactTurnOutcome::Err(err1),
        })
        .is_none()
    );
    assert!(
        m.on_event(CompactEvent::ThreadCompacted(Some(t1)))
            .is_none()
    );
    assert!(m.on_compact_ack(None).is_none());
    assert!(matches!(
        m.state(),
        CompactState::Unpinned {
            pre_ack_turn: Some(TurnKey(2)),
            idle_post_ack_err: None,
            legacy_completed: true,
            legacy_turn_id: Some(TurnKey(1)),
            ..
        }
    ));
    assert!(m.is_key_live(t1));
    assert!(m.is_key_live(t2));
    assert!(m.is_error_id_live(err1));

    let res = match kani::any::<u8>() % 4 {
        0 => m.on_event(CompactEvent::ThreadCompacted(Some(t2))),
        1 => m.on_event(CompactEvent::ThreadCompacted(None)),
        2 => m.on_event(CompactEvent::CompactionItem {
            turn_id: None,
            completed: true,
        }),
        _ => m.on_event(CompactEvent::CompactionItem {
            turn_id: Some(t2),
            completed: true,
        }),
    };
    assert!(!matches!(res, Some(Ok(()))));
    assert!(
        m.resolve_on_exit(is_close)
            == CompactExitResolution::Failed(CompactErrorKind::ProviderFailure(err1))
    );
    assert!(
        m.resolve_on_transport_error()
            == CompactTransportResolution::Failed(CompactErrorKind::ProviderFailure(err1))
    );
}

/// Direct production proof over `CodexCompactMachine`: `resolve_on_transport_error` preserves
/// a pending active-turn error (when `idle_post_ack_err == None` and `legacy_turn_id == None`)
/// while returning `TransportFallback` when the active turn has no error, and preserves an idle
/// post-ack untagged error when no turn is active.
#[kani::proof]
#[kani::unwind(3)]
fn verify_codex_compact_active_turn_transport_error_preserved() {
    let t1 = TurnKey(1);
    let t2 = TurnKey(2);
    let err1 = CompactErrorId(11);
    let is_close: bool = kani::any();

    let mut m = CodexCompactMachine::<1, 2>::new();
    if kani::any::<bool>() {
        assert!(
            m.on_event(CompactEvent::TurnOutcome {
                turn_id: Some(t1),
                outcome: CompactTurnOutcome::Err(err1),
            })
            .is_none()
        );
        assert!(m.on_compact_ack(None).is_none());
    } else {
        assert!(m.on_compact_ack(None).is_none());
        assert!(
            m.on_event(CompactEvent::TurnOutcome {
                turn_id: Some(t1),
                outcome: CompactTurnOutcome::Err(err1),
            })
            .is_none()
        );
    }

    if kani::any::<bool>() {
        // Active turn `t1` has cached `Err(err1)`; `TurnStarted(t1)` cleared `idle_post_ack_err`.
        assert!(m.on_event(CompactEvent::TurnStarted(t1)).is_none());
        assert!(m.should_arm_grace());
        assert!(m.is_key_live(t1));
        assert!(m.is_error_id_live(err1));
        assert!(
            m.resolve_on_transport_error()
                == CompactTransportResolution::Failed(CompactErrorKind::ProviderFailure(err1))
        );
        assert!(
            m.resolve_on_exit(is_close)
                == CompactExitResolution::Failed(CompactErrorKind::ProviderFailure(err1))
        );
    } else {
        // Active turn `t2` has no error, so transport reset surfaces `TransportFallback`.
        assert!(m.on_event(CompactEvent::TurnStarted(t2)).is_none());
        assert!(!m.should_arm_grace());
        assert!(m.resolve_on_transport_error() == CompactTransportResolution::TransportFallback);
        assert!(m.resolve_on_exit(is_close) == CompactExitResolution::Fallback);
    }

    // Idle post-ack untagged error (no active turn) is never hidden by a transport reset.
    let mut idle = CodexCompactMachine::<1, 2>::new();
    assert!(idle.on_compact_ack(None).is_none());
    assert!(
        idle.on_event(CompactEvent::TurnOutcome {
            turn_id: None,
            outcome: CompactTurnOutcome::Err(err1),
        })
        .is_none()
    );
    assert!(
        idle.resolve_on_transport_error()
            == CompactTransportResolution::Failed(CompactErrorKind::ProviderFailure(err1))
    );
}

/// Direct production proof over `CodexCompactMachine`:
/// - `TokenUsage { turn_id: None, .. }` never consumes pre-ack capacity and is rejected by
///   `should_accept_telemetry_for(None)`.
/// - A queued `TokenUsage` entry is evicted by an incoming lifecycle event instead of
///   overflowing.
/// - Bounded pre-ack queue overflow fails closed explicitly ONLY when all queued entries are
///   non-telemetry lifecycle events (emitting terminal error at most once and NEVER resolving `Ok`).
#[kani::proof]
#[kani::unwind(2)]
fn verify_codex_compact_pre_ack_overflow_never_fails_open() {
    let is_close: bool = kani::any();
    let mut pre = CodexCompactMachine::<1, 1>::new();
    assert!(!pre.should_accept_telemetry_for(None));
    assert!(pre.should_accept_telemetry_for(Some(TurnKey(1))));

    let first = any_compact_event_two(1);
    assert!(pre.on_event(first).is_none());
    let first_dropped = matches!(first, CompactEvent::TokenUsage { turn_id: None, .. });
    if first_dropped {
        assert!(pre.pre_ack_len() == 0);
        assert!(!pre.is_pre_ack_queue_full());
        assert!(pre.should_accept_telemetry_for(Some(TurnKey(1))));
    } else {
        assert!(pre.pre_ack_len() == 1);
        assert!(pre.is_pre_ack_queue_full());
        assert!(!pre.should_accept_telemetry_for(Some(TurnKey(1))));
    }
    assert!(!pre.should_accept_telemetry_for(None));

    let second = any_compact_event_two(2);
    let res = pre.on_event(second);
    if first_dropped {
        assert!(res.is_none());
        assert!(pre.is_awaiting_ack());
        let expected = usize::from(!matches!(
            second,
            CompactEvent::TokenUsage { turn_id: None, .. }
        ));
        assert!(pre.pre_ack_len() == expected);
    } else if matches!(second, CompactEvent::TokenUsage { .. }) {
        assert!(res.is_none());
        assert!(pre.is_awaiting_ack());
        assert!(pre.pre_ack_len() == 1);
    } else if matches!(
        first,
        CompactEvent::TokenUsage {
            turn_id: Some(_),
            ..
        }
    ) {
        // Lifecycle event evicts queued TokenUsage instead of overflowing.
        assert!(res.is_none());
        assert!(pre.is_awaiting_ack());
        assert!(pre.pre_ack_len() == 1);
        // Now the single slot holds a lifecycle event, so a second lifecycle event fails closed.
        let third_res = pre.on_event(CompactEvent::TurnStarted(TurnKey(2)));
        assert!(third_res == Some(Err(CompactErrorKind::PreAckQueueOverflow)));
        assert!(pre.state() == CompactState::Overflowed(CompactErrorKind::PreAckQueueOverflow));
        assert!(pre.terminal() == Some(Err(CompactErrorKind::PreAckQueueOverflow)));
        assert!(!pre.should_arm_grace());
        assert!(
            pre.resolve_on_exit(is_close)
                == CompactExitResolution::Failed(CompactErrorKind::PreAckQueueOverflow)
        );
    } else {
        assert!(res == Some(Err(CompactErrorKind::PreAckQueueOverflow)));
        assert!(pre.state() == CompactState::Overflowed(CompactErrorKind::PreAckQueueOverflow));
        assert!(pre.terminal() == Some(Err(CompactErrorKind::PreAckQueueOverflow)));
        assert!(!pre.should_arm_grace());
        assert!(pre.on_event(any_compact_event_two(3)).is_none());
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

/// Direct production proof over `CodexCompactMachine`: a pre-ack `TokenUsage` burst (both
/// `turn_id: None` and `turn_id: Some(_)`) cannot cause real lifecycle events to hit
/// `PreAckQueueOverflow`; incoming lifecycle events evict the oldest queued `TokenUsage`
/// entry while preserving exact relative arrival order of remaining events.
#[kani::proof]
#[kani::unwind(3)]
fn verify_codex_compact_pre_ack_telemetry_burst_eviction_order() {
    let is_close: bool = kani::any();
    let mut burst = CodexCompactMachine::<2, 2>::new();
    let usage = CompactTokenUsage {
        used_tokens: 700,
        max_tokens: Some(10_000),
    };
    assert!(!burst.should_accept_telemetry_for(None));
    assert!(
        burst
            .on_event(CompactEvent::TokenUsage {
                turn_id: None,
                usage,
            })
            .is_none()
    );
    assert!(burst.pre_ack_len() == 0);
    assert!(
        burst
            .on_event(CompactEvent::TokenUsage {
                turn_id: Some(TurnKey(1)),
                usage,
            })
            .is_none()
    );
    assert!(
        burst
            .on_event(CompactEvent::TokenUsage {
                turn_id: Some(TurnKey(2)),
                usage,
            })
            .is_none()
    );
    assert!(burst.is_pre_ack_queue_full());
    assert!(
        burst
            .on_event(CompactEvent::TokenUsage {
                turn_id: Some(TurnKey(2)),
                usage,
            })
            .is_none()
    );
    assert!(burst.is_awaiting_ack());
    assert!(burst.pre_ack_len() == 2);

    if kani::any::<bool>() {
        // [TurnStarted(2), ThreadCompacted(None)] evicts both TokenUsage entries in order -> Ok.
        assert!(
            burst
                .on_event(CompactEvent::TurnStarted(TurnKey(2)))
                .is_none()
        );
        assert!(!burst.is_key_live(TurnKey(1)));
        assert!(burst.is_key_live(TurnKey(2)));
        assert!(
            burst
                .on_event(CompactEvent::ThreadCompacted(None))
                .is_none()
        );
        assert!(burst.is_awaiting_ack());
        assert!(burst.pre_ack_len() == 2);
        assert!(burst.on_compact_ack(None).is_none());
        assert!(burst.should_arm_grace());
        assert!(burst.resolve_on_exit(is_close) == CompactExitResolution::Ok);
    } else {
        // [ThreadCompacted(None), TurnStarted(2)] evicts both TokenUsage entries in order -> Fallback.
        assert!(
            burst
                .on_event(CompactEvent::ThreadCompacted(None))
                .is_none()
        );
        assert!(!burst.is_key_live(TurnKey(1)));
        assert!(
            burst
                .on_event(CompactEvent::TurnStarted(TurnKey(2)))
                .is_none()
        );
        assert!(burst.is_awaiting_ack());
        assert!(burst.pre_ack_len() == 2);
        assert!(burst.on_compact_ack(None).is_none());
        assert!(!burst.should_arm_grace());
        assert!(burst.resolve_on_exit(is_close) == CompactExitResolution::Fallback);
    }
}

/// Direct production proof over `CodexCompactMachine`: bounded tracked-turn table overflow
/// fails closed explicitly across ALL lifecycle insertion paths (`TurnOutcome`, tagged
/// `ThreadCompacted`, tagged `CompactionItem`, and active-turn untagged `ThreadCompacted`).
#[kani::proof]
#[kani::unwind(2)]
fn verify_codex_compact_turn_table_overflow_fails_closed() {
    let is_close: bool = kani::any();
    let mut table = CodexCompactMachine::<0, 1>::new();
    assert!(table.on_compact_ack(None).is_none());
    assert!(
        table
            .on_event(CompactEvent::TurnOutcome {
                turn_id: Some(TurnKey(1)),
                outcome: CompactTurnOutcome::Ok,
            })
            .is_none()
    );
    assert!(table.tracked_turn_count() == 1);

    let overflow_res = match kani::any::<u8>() % 4 {
        0 => table.on_event(CompactEvent::TurnOutcome {
            turn_id: Some(TurnKey(2)),
            outcome: any_outcome(5),
        }),
        1 => table.on_event(CompactEvent::ThreadCompacted(Some(TurnKey(2)))),
        2 => table.on_event(CompactEvent::CompactionItem {
            turn_id: Some(TurnKey(2)),
            completed: true,
        }),
        _ => {
            assert!(
                table
                    .on_event(CompactEvent::TurnStarted(TurnKey(2)))
                    .is_none()
            );
            table.on_event(CompactEvent::ThreadCompacted(None))
        }
    };
    assert!(overflow_res == Some(Err(CompactErrorKind::TurnTableOverflow)));
    assert!(table.state() == CompactState::Overflowed(CompactErrorKind::TurnTableOverflow));
    assert!(table.on_event(any_compact_event_two(6)).is_none());
    assert!(!table.should_arm_grace());
    assert!(!table.should_accept_telemetry_for(Some(TurnKey(1))));
    assert!(
        table.resolve_on_exit(is_close)
            == CompactExitResolution::Failed(CompactErrorKind::TurnTableOverflow)
    );
    assert!(
        table.resolve_on_transport_error()
            == CompactTransportResolution::Failed(CompactErrorKind::TurnTableOverflow)
    );
}

/// Direct production proof over `CodexCompactMachine`:
/// 1. Unreferenced telemetry-only entries are evicted so real compaction succeeds, but a full
///    table NEVER admits telemetry for an untracked, unreferenced turn.
/// 2. State-referenced telemetry-only entries (`active_turn`) are NEVER evicted by unrelated
///    turns — failing closed with `TurnTableOverflow` instead.
#[kani::proof]
#[kani::unwind(2)]
fn verify_codex_compact_telemetry_eviction_and_referenced_guard() {
    // 1. Unreferenced telemetry-only slot for `TurnKey(1)` is evicted for real turn `TurnKey(2)`.
    let mut evict = CodexCompactMachine::<0, 1>::new();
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
    assert!(evict.is_turn_tracked(TurnKey(1)));
    // The table is full and `TurnKey(2)` is not referenced yet, so its telemetry is refused even
    // though the slot for `TurnKey(1)` is evictable.
    assert!(!evict.should_accept_telemetry_for(Some(TurnKey(2))));
    assert!(
        evict
            .on_event(CompactEvent::TurnStarted(TurnKey(2)))
            .is_none()
    );
    assert!(evict.should_accept_telemetry_for(Some(TurnKey(2))));
    assert!(
        evict
            .on_event(CompactEvent::ThreadCompacted(None))
            .is_none()
    );
    assert!(!evict.is_turn_tracked(TurnKey(1)));
    assert!(evict.is_turn_tracked(TurnKey(2)));
    assert!(evict.tracked_turn_count() == 1);
    assert!(
        evict.on_event(CompactEvent::TurnOutcome {
            turn_id: Some(TurnKey(2)),
            outcome: CompactTurnOutcome::Ok,
        }) == Some(Ok(()))
    );

    // 2. State-referenced telemetry-only slot (`active_turn = TurnKey(1)`) MUST NOT be evicted
    //    when an unrelated lifecycle event for `TurnKey(2)` arrives.
    let mut guarded = CodexCompactMachine::<0, 1>::new();
    assert!(guarded.on_compact_ack(None).is_none());
    assert!(
        guarded
            .on_event(CompactEvent::TurnStarted(TurnKey(1)))
            .is_none()
    );
    let usage1 = CompactTokenUsage {
        used_tokens: 4200,
        max_tokens: Some(128_000),
    };
    assert!(
        guarded
            .on_event(CompactEvent::TokenUsage {
                turn_id: Some(TurnKey(1)),
                usage: usage1,
            })
            .is_none()
    );
    assert!(guarded.resolved_usage() == Some(usage1));
    assert!(!guarded.should_accept_telemetry_for(Some(TurnKey(2))));
    assert!(
        guarded.on_event(CompactEvent::TurnOutcome {
            turn_id: Some(TurnKey(2)),
            outcome: CompactTurnOutcome::Ok,
        }) == Some(Err(CompactErrorKind::TurnTableOverflow))
    );
    assert!(guarded.is_turn_tracked(TurnKey(1)));
    assert!(!guarded.is_turn_tracked(TurnKey(2)));
}

/// Direct production proof over `CodexCompactMachine`: `should_accept_telemetry_for`,
/// `is_key_live`, and `is_error_id_live` accurately track every live reference across
/// `AwaitingAck`, `Pinned`, `Unpinned`, `turns`, and `terminal` so lockstep outer-map pruning
/// never drops live keys or errors and reclaims unreferenced entries.
#[kani::proof]
#[kani::unwind(3)]
fn verify_codex_compact_liveness_and_telemetry_admission_queries() {
    let t1 = TurnKey(1);
    let t2 = TurnKey(2);
    let e1 = CompactErrorId(1);
    let e2 = CompactErrorId(2);

    // 1. AwaitingAck: pre-ack queue events keep keys and errors live; queue capacity gates
    //    telemetry and `turn_id: None` telemetry is never accepted or queued.
    let mut pre = CodexCompactMachine::<1, 2>::new();
    assert!(pre.should_accept_telemetry_for(Some(t1)));
    assert!(!pre.should_accept_telemetry_for(None));
    assert!(!pre.is_key_live(t1));
    assert!(!pre.is_error_id_live(e1));

    let pre_ev = any_compact_event_two(1);
    assert!(pre.on_event(pre_ev).is_none());
    if matches!(pre_ev, CompactEvent::TokenUsage { turn_id: None, .. }) {
        assert!(pre.pre_ack_len() == 0);
        assert!(pre.should_accept_telemetry_for(Some(t1)));
    } else {
        assert!(pre.pre_ack_len() == 1);
        assert!(!pre.should_accept_telemetry_for(Some(t1)));
    }
    assert!(!pre.should_accept_telemetry_for(None));
    match pre_ev {
        CompactEvent::TurnStarted(k)
        | CompactEvent::CompactionItem {
            turn_id: Some(k), ..
        }
        | CompactEvent::ThreadCompacted(Some(k))
        | CompactEvent::TokenUsage {
            turn_id: Some(k), ..
        }
        | CompactEvent::TurnOutcome {
            turn_id: Some(k), ..
        } => {
            assert!(pre.is_key_live(k));
        }
        _ => {}
    }
    if matches!(
        pre_ev,
        CompactEvent::TurnOutcome {
            outcome: CompactTurnOutcome::Err(CompactErrorId(1)),
            ..
        }
    ) {
        assert!(pre.is_error_id_live(e1));
    } else {
        assert!(!pre.is_error_id_live(e1));
    }
    assert!(!pre.is_error_id_live(e2));

    // 2. Pinned: accepts telemetry only for pinned turn (and stops after termination); keeps
    //    pinned key and terminal error live.
    let mut pinned = CodexCompactMachine::<1, 2>::new();
    assert!(pinned.on_compact_ack(Some(t1)).is_none());
    assert!(pinned.is_key_live(t1));
    assert!(!pinned.is_key_live(t2));
    assert!(pinned.should_accept_telemetry_for(Some(t1)));
    assert!(!pinned.should_accept_telemetry_for(Some(t2)));
    assert!(!pinned.should_accept_telemetry_for(None));
    assert!(
        pinned.on_event(CompactEvent::TurnOutcome {
            turn_id: Some(t1),
            outcome: CompactTurnOutcome::Err(e1),
        }) == Some(Err(CompactErrorKind::ProviderFailure(e1)))
    );
    assert!(pinned.is_error_id_live(e1));
    assert!(!pinned.is_error_id_live(e2));
    assert!(!pinned.should_accept_telemetry_for(Some(t1)));

    // 3. Unpinned: idle_post_ack_err, pre_ack_untagged_err, active_turn, and turns keep keys
    //    and error IDs live, and cleared idle errors become dead so outer maps can prune them.
    let mut unpinned = CodexCompactMachine::<1, 2>::new();
    assert!(
        unpinned
            .on_event(CompactEvent::TurnOutcome {
                turn_id: None,
                outcome: CompactTurnOutcome::Err(e1),
            })
            .is_none()
    );
    assert!(unpinned.on_compact_ack(None).is_none());
    assert!(unpinned.is_error_id_live(e1));
    assert!(!unpinned.is_error_id_live(e2));
    assert!(!unpinned.should_accept_telemetry_for(None));
    assert!(unpinned.should_accept_telemetry_for(Some(t1)));

    assert!(
        unpinned
            .on_event(CompactEvent::TurnOutcome {
                turn_id: None,
                outcome: CompactTurnOutcome::Err(e2),
            })
            .is_none()
    );
    assert!(unpinned.is_error_id_live(e1));
    assert!(unpinned.is_error_id_live(e2));

    // Starting a new turn clears both untagged idle/pre-ack errors so they become dead.
    assert!(unpinned.on_event(CompactEvent::TurnStarted(t1)).is_none());
    assert!(unpinned.is_key_live(t1));
    assert!(!unpinned.is_key_live(t2));
    assert!(!unpinned.is_error_id_live(e1));
    assert!(!unpinned.is_error_id_live(e2));

    // 4. Unpinned: a key held only by the tracked-turn table (never by the state) stays live,
    //    including after an unrelated turn becomes active.
    let mut table_only = CodexCompactMachine::<1, 2>::new();
    assert!(table_only.on_compact_ack(None).is_none());
    assert!(
        table_only
            .on_event(CompactEvent::TurnOutcome {
                turn_id: Some(t1),
                outcome: any_outcome(1),
            })
            .is_none()
    );
    assert!(table_only.is_key_live(t1));
    assert!(table_only.on_event(CompactEvent::TurnStarted(t2)).is_none());
    assert!(table_only.is_key_live(t1));
}
