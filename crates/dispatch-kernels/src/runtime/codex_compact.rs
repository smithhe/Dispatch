//! Pure `Copy`, fixed-capacity, allocation-free Codex compaction correlation state machine.
//!
//! Correlates pre-ack and post-ack notifications (`turn/started`, `contextCompaction` items,
//! `thread/compacted`, `thread/tokenUsage/updated`, and turn outcomes) with explicit bounded
//! pre-ack queueing and bounded per-turn tracking so capacity exhaustion fails closed instead
//! of silently dropping terminal events or growing unboundedly.

/// Default bounded capacity for pre-ack compaction notification queueing.
pub const DEFAULT_PRE_ACK_QUEUE_CAPACITY: usize = 256;

/// Default bounded capacity for tracked per-turn compaction correlation records.
pub const DEFAULT_TRACKED_TURNS_CAPACITY: usize = 256;

/// Opaque `Copy` identifier representing an interned compaction turn ID.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TurnKey(pub u32);

/// Opaque `Copy` identifier referencing an externally stored provider error payload.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct CompactErrorId(pub u32);

/// `Copy` error disposition produced by [`CodexCompactMachine`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompactErrorKind {
    /// A failure reported by the provider/harness, referencing the caller's error payload.
    ProviderFailure(CompactErrorId),
    /// The bounded pre-ack event queue filled before a lifecycle/terminal event could be queued.
    PreAckQueueOverflow,
    /// The bounded tracked-turn table filled before lifecycle/outcome state could be recorded.
    TurnTableOverflow,
}

/// Post-compaction token usage sample reported for a turn.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CompactTokenUsage {
    pub used_tokens: u64,
    pub max_tokens: Option<u64>,
}

/// Pure `Copy` outcome tag carried by [`CompactEvent::TurnOutcome`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompactTurnOutcome {
    Ok,
    Err(CompactErrorId),
}

/// Pure `Copy` compaction notification event fed into [`CodexCompactMachine`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompactEvent {
    TurnStarted(TurnKey),
    CompactionItem {
        turn_id: Option<TurnKey>,
        completed: bool,
    },
    ThreadCompacted(Option<TurnKey>),
    TokenUsage {
        turn_id: Option<TurnKey>,
        usage: CompactTokenUsage,
    },
    TurnOutcome {
        turn_id: Option<TurnKey>,
        outcome: CompactTurnOutcome,
    },
}

/// Resolution returned by [`CodexCompactMachine::resolve_on_exit`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompactExitResolution {
    /// Compaction confirmed succeeded.
    Ok,
    /// Compaction failed with a specific provider or kernel overflow error.
    Failed(CompactErrorKind),
    /// Compaction did not confirm; caller must fail closed with its timeout/close error.
    Fallback,
}

/// Resolution returned by [`CodexCompactMachine::resolve_on_transport_error`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompactTransportResolution {
    /// Surface the pending compaction failure instead of masking it with a transport reset.
    Failed(CompactErrorKind),
    /// Surface the caller's transport error.
    TransportFallback,
}

/// Explicit correlation state of [`CodexCompactMachine`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompactState {
    /// Buffering notifications arriving after sending `thread/compact/start` and before its ack.
    /// Replayed in exact arrival order on ack.
    AwaitingAck,
    /// Confirmed compaction turn ID (from ack `turnId`, tagged `contextCompaction` item, or an
    /// untagged `contextCompaction` item while a live turn was active).
    Pinned { turn_id: TurnKey, saw_marker: bool },
    /// Empty `{}` ack received and no compaction turn ID is pinned yet.
    Unpinned {
        active_turn: Option<TurnKey>,
        pre_ack_turn: Option<TurnKey>,
        untagged_active: bool,
        /// Completion marker without a pinned turn (legacy `thread/compacted` or untagged
        /// `item/completed` with no live `active_turn`). Arms the uncorrelated grace window.
        legacy_completed: bool,
        legacy_turn_id: Option<TurnKey>,
        /// Most recent post-ack failure while idle, paired with whether it arrived untagged
        /// (`turn_id: None`); cleared when a new turn or compaction item starts.
        idle_post_ack_err: Option<(bool, CompactErrorId)>,
        /// Most recent pre-ack untagged failure (does not arm grace on its own and is cleared
        /// when a new turn or compaction item starts, but prevents an untagged completion
        /// marker from failing open as `Ok`).
        pre_ack_untagged_err: Option<CompactErrorId>,
    },
    /// Entered permanently when bounded queue or tracked-turn capacity is exceeded on a
    /// lifecycle/marker/outcome event so overflow fails closed and never resolves as `Ok`.
    Overflowed(CompactErrorKind),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct TrackedTurn {
    key: TurnKey,
    usage: Option<CompactTokenUsage>,
    outcome: Option<CompactTurnOutcome>,
    saw_marker: bool,
}

impl TrackedTurn {
    const fn new(key: TurnKey) -> Self {
        Self {
            key,
            usage: None,
            outcome: None,
            saw_marker: false,
        }
    }

    const fn is_telemetry_only(&self) -> bool {
        !self.saw_marker && self.outcome.is_none()
    }
}

/// Pure `Copy`, fixed-capacity Codex compaction correlation kernel.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CodexCompactMachine<
    const PRE_ACK_CAP: usize = DEFAULT_PRE_ACK_QUEUE_CAPACITY,
    const MAX_TURNS: usize = DEFAULT_TRACKED_TURNS_CAPACITY,
> {
    state: CompactState,
    pre_ack_queue: [Option<CompactEvent>; PRE_ACK_CAP],
    pre_ack_len: usize,
    turns: [Option<TrackedTurn>; MAX_TURNS],
    turns_len: usize,
    /// Latched once a terminal result has been emitted by `on_event` or `on_compact_ack`,
    /// guaranteeing a terminal result is emitted at most once.
    terminal: Option<Result<(), CompactErrorKind>>,
}

impl<const PRE_ACK_CAP: usize, const MAX_TURNS: usize> Default
    for CodexCompactMachine<PRE_ACK_CAP, MAX_TURNS>
{
    fn default() -> Self {
        Self::new()
    }
}

impl<const PRE_ACK_CAP: usize, const MAX_TURNS: usize> CodexCompactMachine<PRE_ACK_CAP, MAX_TURNS> {
    /// Creates a fresh tracker in [`CompactState::AwaitingAck`].
    pub const fn new() -> Self {
        Self {
            state: CompactState::AwaitingAck,
            pre_ack_queue: [None; PRE_ACK_CAP],
            pre_ack_len: 0,
            turns: [None; MAX_TURNS],
            turns_len: 0,
            terminal: None,
        }
    }

    /// Returns the current explicit state.
    pub const fn state(&self) -> CompactState {
        self.state
    }

    /// Returns the latched terminal result, if one has already been emitted.
    pub const fn terminal(&self) -> Option<Result<(), CompactErrorKind>> {
        self.terminal
    }

    /// Returns the number of events currently buffered in the pre-ack queue.
    pub const fn pre_ack_len(&self) -> usize {
        self.pre_ack_len
    }

    /// Returns `true` when the tracker is awaiting the `thread/compact/start` ack.
    pub const fn is_awaiting_ack(&self) -> bool {
        matches!(self.state, CompactState::AwaitingAck)
    }

    /// Returns `true` when the bounded pre-ack event queue is at capacity.
    pub const fn is_pre_ack_queue_full(&self) -> bool {
        self.pre_ack_len >= PRE_ACK_CAP
    }

    /// Returns the number of occupied slots in the bounded tracked-turn table.
    pub const fn tracked_turn_count(&self) -> usize {
        self.turns_len
    }

    /// Returns `true` when `key` currently occupies a slot in the tracked-turn table.
    pub fn is_turn_tracked(&self, key: TurnKey) -> bool {
        let mut i = 0;
        while i < MAX_TURNS {
            if let Some(t) = self.turns[i]
                && t.key == key
            {
                return true;
            }
            i += 1;
        }
        false
    }

    /// Returns `true` when a `TokenUsage` notification for `key` can be buffered or recorded
    /// without exceeding bounded telemetry capacity.
    ///
    /// Callers can use this to avoid interning unbounded turn IDs for dropped telemetry floods.
    pub fn should_accept_telemetry_for(&self, key: Option<TurnKey>) -> bool {
        if self.terminal.is_some() {
            return false;
        }
        match self.state {
            CompactState::AwaitingAck => key.is_some() && self.pre_ack_len < PRE_ACK_CAP,
            CompactState::Overflowed(_) => false,
            CompactState::Pinned { turn_id, .. } => {
                let Some(k) = key else {
                    return false;
                };
                if k != turn_id {
                    return false;
                }
                self.is_turn_tracked(k)
                    || self.turns_len < MAX_TURNS
                    || self.has_evictable_telemetry_slot()
            }
            CompactState::Unpinned { .. } => {
                let Some(k) = key else {
                    return false;
                };
                self.is_turn_tracked(k)
                    || self.turns_len < MAX_TURNS
                    || (Self::state_references_turn(self.state, k)
                        && self.has_evictable_telemetry_slot())
            }
        }
    }

    /// Returns `true` when `key` is still referenced anywhere inside the kernel (state, pre-ack
    /// queue, or tracked-turn table). Callers use this to keep external `String -> TurnKey` maps
    /// strictly bounded in lockstep with the kernel.
    pub fn is_key_live(&self, key: TurnKey) -> bool {
        if Self::state_references_turn(self.state, key) || self.is_turn_tracked(key) {
            return true;
        }
        let mut i = 0;
        while i < PRE_ACK_CAP {
            if let Some(ev) = self.pre_ack_queue[i] {
                let matches_ev = match ev {
                    CompactEvent::TurnStarted(k) => k == key,
                    CompactEvent::CompactionItem { turn_id, .. }
                    | CompactEvent::ThreadCompacted(turn_id)
                    | CompactEvent::TokenUsage { turn_id, .. }
                    | CompactEvent::TurnOutcome { turn_id, .. } => turn_id == Some(key),
                };
                if matches_ev {
                    return true;
                }
            }
            i += 1;
        }
        false
    }

    /// Returns `true` when `err_id` is still referenced anywhere inside the kernel (state,
    /// pre-ack queue, tracked-turn table, or latched terminal result).
    pub fn is_error_id_live(&self, err_id: CompactErrorId) -> bool {
        if matches!(
            self.terminal,
            Some(Err(CompactErrorKind::ProviderFailure(id))) if id == err_id
        ) {
            return true;
        }
        if let CompactState::Unpinned {
            idle_post_ack_err,
            pre_ack_untagged_err,
            ..
        } = self.state
            && (matches!(idle_post_ack_err, Some((_, id)) if id == err_id)
                || pre_ack_untagged_err == Some(err_id))
        {
            return true;
        }
        let mut i = 0;
        while i < PRE_ACK_CAP {
            if matches!(
                self.pre_ack_queue[i],
                Some(CompactEvent::TurnOutcome {
                    outcome: CompactTurnOutcome::Err(id),
                    ..
                }) if id == err_id
            ) {
                return true;
            }
            i += 1;
        }
        let mut j = 0;
        while j < MAX_TURNS {
            if let Some(t) = self.turns[j]
                && t.outcome == Some(CompactTurnOutcome::Err(err_id))
            {
                return true;
            }
            j += 1;
        }
        false
    }

    /// Processes an incoming compaction notification event.
    ///
    /// Emits a terminal result at most once. In [`CompactState::AwaitingAck`]:
    /// - Untagged `CompactEvent::TokenUsage { turn_id: None, .. }` is dropped immediately without
    ///   consuming pre-ack queue capacity.
    /// - When `PRE_ACK_CAP` is reached:
    ///   - Pure telemetry (`CompactEvent::TokenUsage`) is dropped without failing compaction.
    ///   - Any lifecycle/marker/terminal event evicts the oldest queued
    ///     `CompactEvent::TokenUsage` entry (shifting remaining entries to preserve relative
    ///     arrival order) and buffers itself, failing closed with
    ///     [`CompactErrorKind::PreAckQueueOverflow`] only if all `PRE_ACK_CAP` queued entries are
    ///     non-telemetry lifecycle events.
    pub fn on_event(&mut self, ev: CompactEvent) -> Option<Result<(), CompactErrorKind>> {
        if self.terminal.is_some() {
            return None;
        }
        if matches!(self.state, CompactState::AwaitingAck) {
            if matches!(ev, CompactEvent::TokenUsage { turn_id: None, .. }) {
                return None;
            }
            if self.pre_ack_len < PRE_ACK_CAP {
                self.pre_ack_queue[self.pre_ack_len] = Some(ev);
                self.pre_ack_len += 1;
                return None;
            }
            if matches!(ev, CompactEvent::TokenUsage { .. }) {
                return None;
            }
            let mut evicted = false;
            let mut i = 0;
            while i < PRE_ACK_CAP {
                if !evicted {
                    if matches!(self.pre_ack_queue[i], Some(CompactEvent::TokenUsage { .. })) {
                        evicted = true;
                    }
                } else {
                    self.pre_ack_queue[i - 1] = self.pre_ack_queue[i];
                }
                i += 1;
            }
            if evicted {
                self.pre_ack_queue[PRE_ACK_CAP - 1] = Some(ev);
                return None;
            }
            return Some(Err(
                self.enter_overflow(CompactErrorKind::PreAckQueueOverflow)
            ));
        }
        let res = self.apply_event(ev, false, false);
        if res.is_some() {
            self.terminal = res;
        }
        res
    }

    /// Handles the JSON-RPC ack for `thread/compact/start` and replays buffered pre-ack events
    /// in strict arrival order.
    ///
    /// Duplicate acks or acks arriving after termination are no-ops returning `None`.
    pub fn on_compact_ack(
        &mut self,
        ack_turn_id: Option<TurnKey>,
    ) -> Option<Result<(), CompactErrorKind>> {
        if self.terminal.is_some() || !matches!(self.state, CompactState::AwaitingAck) {
            return None;
        }
        let pinned_by_ack = ack_turn_id.is_some();
        self.state = match ack_turn_id {
            Some(turn_id) => CompactState::Pinned {
                turn_id,
                saw_marker: false,
            },
            None => CompactState::Unpinned {
                active_turn: None,
                pre_ack_turn: None,
                untagged_active: false,
                legacy_completed: false,
                legacy_turn_id: None,
                idle_post_ack_err: None,
                pre_ack_untagged_err: None,
            },
        };
        self.pre_ack_len = 0;
        let queued = self.pre_ack_queue;
        self.pre_ack_queue = [None; PRE_ACK_CAP];
        let mut terminal: Option<Result<(), CompactErrorKind>> = None;
        let mut i = 0;
        while i < PRE_ACK_CAP {
            if let Some(ev) = queued[i] {
                if terminal.is_none() {
                    terminal = self.apply_event(ev, true, pinned_by_ack);
                } else if let CompactEvent::TokenUsage { turn_id, usage } = ev {
                    self.record_token_usage(turn_id, usage);
                }
            }
            i += 1;
        }
        if terminal.is_some() {
            self.terminal = terminal;
        }
        terminal
    }

    /// Returns `true` when the caller should arm the short grace deadline for uncorrelated
    /// legacy markers or idle post-ack errors.
    pub fn should_arm_grace(&self) -> bool {
        if self.terminal.is_some() {
            return false;
        }
        match self.state {
            CompactState::Unpinned {
                active_turn: Some(tid),
                ..
            } => {
                self.turn_saw_marker(tid)
                    || matches!(self.turn_outcome(tid), Some(CompactTurnOutcome::Err(_)))
            }
            CompactState::Unpinned {
                active_turn: None,
                untagged_active: false,
                legacy_completed,
                idle_post_ack_err,
                ..
            } => legacy_completed || idle_post_ack_err.is_some(),
            _ => false,
        }
    }

    /// Resolves the final compaction disposition when the stream closes (`is_close == true`)
    /// or a timeout/grace deadline expires (`is_close == false`).
    pub fn resolve_on_exit(&self, is_close: bool) -> CompactExitResolution {
        if let Some(term) = self.terminal {
            return match term {
                Ok(()) => CompactExitResolution::Ok,
                Err(err) => CompactExitResolution::Failed(err),
            };
        }
        match self.state {
            CompactState::AwaitingAck => CompactExitResolution::Fallback,
            CompactState::Overflowed(err) => CompactExitResolution::Failed(err),
            CompactState::Pinned {
                turn_id,
                saw_marker,
            } => {
                if let Some(CompactTurnOutcome::Err(err)) = self.turn_outcome(turn_id) {
                    return CompactExitResolution::Failed(CompactErrorKind::ProviderFailure(err));
                }
                if is_close && saw_marker {
                    CompactExitResolution::Ok
                } else {
                    CompactExitResolution::Fallback
                }
            }
            CompactState::Unpinned {
                active_turn,
                untagged_active,
                legacy_completed,
                legacy_turn_id,
                idle_post_ack_err,
                pre_ack_untagged_err,
                ..
            } => {
                if let Some(tid) = active_turn {
                    if let Some(CompactTurnOutcome::Err(err)) = self.turn_outcome(tid) {
                        return CompactExitResolution::Failed(CompactErrorKind::ProviderFailure(
                            err,
                        ));
                    }
                    return if self.turn_saw_marker(tid) {
                        CompactExitResolution::Ok
                    } else {
                        CompactExitResolution::Fallback
                    };
                }
                if untagged_active {
                    return CompactExitResolution::Fallback;
                }
                if let Some((_, err)) = idle_post_ack_err {
                    return CompactExitResolution::Failed(CompactErrorKind::ProviderFailure(err));
                }
                if let Some(tid) = legacy_turn_id
                    && let Some(CompactTurnOutcome::Err(err)) = self.turn_outcome(tid)
                {
                    return CompactExitResolution::Failed(CompactErrorKind::ProviderFailure(err));
                }
                if legacy_completed {
                    if let Some(err) = pre_ack_untagged_err {
                        CompactExitResolution::Failed(CompactErrorKind::ProviderFailure(err))
                    } else {
                        CompactExitResolution::Ok
                    }
                } else {
                    CompactExitResolution::Fallback
                }
            }
        }
    }

    /// Resolves whether a pending compaction failure should supersede a transport error.
    pub fn resolve_on_transport_error(&self) -> CompactTransportResolution {
        if let Some(Err(err)) = self.terminal {
            return CompactTransportResolution::Failed(err);
        }
        match self.state {
            CompactState::Overflowed(err) => CompactTransportResolution::Failed(err),
            CompactState::Unpinned {
                active_turn,
                untagged_active,
                legacy_completed,
                legacy_turn_id,
                idle_post_ack_err,
                pre_ack_untagged_err,
                ..
            } => {
                if let Some(tid) = active_turn {
                    if let Some(CompactTurnOutcome::Err(err)) = self.turn_outcome(tid) {
                        return CompactTransportResolution::Failed(
                            CompactErrorKind::ProviderFailure(err),
                        );
                    }
                    return CompactTransportResolution::TransportFallback;
                }
                if !untagged_active {
                    if let Some((_, err)) = idle_post_ack_err {
                        return CompactTransportResolution::Failed(
                            CompactErrorKind::ProviderFailure(err),
                        );
                    }
                    if let Some(tid) = legacy_turn_id
                        && let Some(CompactTurnOutcome::Err(err)) = self.turn_outcome(tid)
                    {
                        return CompactTransportResolution::Failed(
                            CompactErrorKind::ProviderFailure(err),
                        );
                    }
                    if legacy_completed && let Some(err) = pre_ack_untagged_err {
                        return CompactTransportResolution::Failed(
                            CompactErrorKind::ProviderFailure(err),
                        );
                    }
                }
                CompactTransportResolution::TransportFallback
            }
            _ => CompactTransportResolution::TransportFallback,
        }
    }

    /// Returns the post-compaction token usage attributed to the correlated compaction turn.
    pub fn resolved_usage(&self) -> Option<CompactTokenUsage> {
        let tid = match self.state {
            CompactState::Pinned { turn_id, .. } => turn_id,
            CompactState::Unpinned {
                active_turn: Some(tid),
                ..
            }
            | CompactState::Unpinned {
                legacy_turn_id: Some(tid),
                ..
            } => tid,
            _ => return None,
        };
        let mut i = 0;
        while i < MAX_TURNS {
            if let Some(t) = self.turns[i]
                && t.key == tid
            {
                return t.usage;
            }
            i += 1;
        }
        None
    }

    fn enter_overflow(&mut self, err: CompactErrorKind) -> CompactErrorKind {
        self.state = CompactState::Overflowed(err);
        self.terminal = Some(Err(err));
        err
    }

    const fn state_references_turn(state: CompactState, key: TurnKey) -> bool {
        match state {
            CompactState::Pinned { turn_id, .. } => turn_id.0 == key.0,
            CompactState::Unpinned {
                active_turn,
                pre_ack_turn,
                legacy_turn_id,
                ..
            } => {
                matches!(active_turn, Some(t) if t.0 == key.0)
                    || matches!(pre_ack_turn, Some(t) if t.0 == key.0)
                    || matches!(legacy_turn_id, Some(t) if t.0 == key.0)
            }
            CompactState::AwaitingAck | CompactState::Overflowed(_) => false,
        }
    }

    fn has_evictable_telemetry_slot(&self) -> bool {
        let mut i = 0;
        while i < MAX_TURNS {
            if let Some(t) = self.turns[i]
                && t.is_telemetry_only()
                && !Self::state_references_turn(self.state, t.key)
            {
                return true;
            }
            i += 1;
        }
        false
    }

    fn upsert_turn_slot<F: FnOnce(&mut TrackedTurn)>(
        &mut self,
        key: TurnKey,
        required_for_lifecycle: bool,
        f: F,
    ) -> bool {
        let mut i = 0;
        while i < MAX_TURNS {
            if let Some(ref mut t) = self.turns[i]
                && t.key == key
            {
                f(t);
                return true;
            }
            i += 1;
        }
        let mut j = 0;
        while j < MAX_TURNS {
            if self.turns[j].is_none() {
                let mut fresh = TrackedTurn::new(key);
                f(&mut fresh);
                self.turns[j] = Some(fresh);
                self.turns_len = self.turns_len.saturating_add(1);
                return true;
            }
            j += 1;
        }
        let state = self.state;
        if required_for_lifecycle || Self::state_references_turn(state, key) {
            let mut k = 0;
            while k < MAX_TURNS {
                if let Some(t) = self.turns[k]
                    && t.is_telemetry_only()
                    && !Self::state_references_turn(state, t.key)
                {
                    let mut fresh = TrackedTurn::new(key);
                    f(&mut fresh);
                    self.turns[k] = Some(fresh);
                    return true;
                }
                k += 1;
            }
        }
        false
    }

    fn turn_saw_marker(&self, key: TurnKey) -> bool {
        let mut i = 0;
        while i < MAX_TURNS {
            if let Some(t) = self.turns[i]
                && t.key == key
            {
                return t.saw_marker;
            }
            i += 1;
        }
        false
    }

    fn turn_outcome(&self, key: TurnKey) -> Option<CompactTurnOutcome> {
        let mut i = 0;
        while i < MAX_TURNS {
            if let Some(t) = self.turns[i]
                && t.key == key
            {
                return t.outcome;
            }
            i += 1;
        }
        None
    }

    fn take_turn_outcome(&mut self, key: TurnKey) -> Option<CompactTurnOutcome> {
        let mut i = 0;
        while i < MAX_TURNS {
            if let Some(ref mut t) = self.turns[i]
                && t.key == key
            {
                return t.outcome.take();
            }
            i += 1;
        }
        None
    }

    fn failed_legacy_turn_err(&self, legacy_turn_id: Option<TurnKey>) -> Option<CompactErrorId> {
        let tid = legacy_turn_id?;
        match self.turn_outcome(tid) {
            Some(CompactTurnOutcome::Err(err)) => Some(err),
            _ => None,
        }
    }

    fn record_turn_saw_marker(&mut self, key: TurnKey) -> bool {
        self.upsert_turn_slot(key, true, |slot| {
            slot.saw_marker = true;
        })
    }

    fn record_turn_outcome(&mut self, key: TurnKey, outcome: CompactTurnOutcome) -> bool {
        self.upsert_turn_slot(key, true, |slot| {
            // Sticky per-turn failure: once a turn has recorded an `Err`, never downgrade it to `Ok`.
            if !(matches!(slot.outcome, Some(CompactTurnOutcome::Err(_)))
                && matches!(outcome, CompactTurnOutcome::Ok))
            {
                slot.outcome = Some(outcome);
            }
        })
    }

    fn record_token_usage(&mut self, turn_id: Option<TurnKey>, usage: CompactTokenUsage) {
        let Some(id) = turn_id else {
            return;
        };
        if matches!(self.state, CompactState::Overflowed(_)) {
            return;
        }
        if let CompactState::Pinned {
            turn_id: pinned, ..
        } = self.state
            && id != pinned
        {
            return;
        }
        let _ = self.upsert_turn_slot(id, false, |slot| match &mut slot.usage {
            Some(prev) => {
                prev.used_tokens = usage.used_tokens;
                if let Some(m) = usage.max_tokens {
                    prev.max_tokens = Some(m);
                }
            }
            None => slot.usage = Some(usage),
        });
    }

    fn apply_event(
        &mut self,
        ev: CompactEvent,
        replaying_pre_ack: bool,
        ignore_untagged: bool,
    ) -> Option<Result<(), CompactErrorKind>> {
        if ignore_untagged
            && matches!(
                ev,
                CompactEvent::CompactionItem { turn_id: None, .. }
                    | CompactEvent::ThreadCompacted(None)
                    | CompactEvent::TurnOutcome { turn_id: None, .. }
            )
        {
            return None;
        }
        match ev {
            CompactEvent::TokenUsage { turn_id, usage } => {
                self.record_token_usage(turn_id, usage);
                None
            }
            CompactEvent::TurnStarted(id) => {
                if let CompactState::Unpinned {
                    ref mut active_turn,
                    ref mut pre_ack_turn,
                    untagged_active,
                    ref mut legacy_completed,
                    ref mut legacy_turn_id,
                    ref mut idle_post_ack_err,
                    ref mut pre_ack_untagged_err,
                } = self.state
                {
                    if replaying_pre_ack {
                        if !untagged_active {
                            *pre_ack_turn = Some(id);
                            *legacy_completed = false;
                            *legacy_turn_id = None;
                            *pre_ack_untagged_err = None;
                        }
                    } else if active_turn.is_none() && !untagged_active {
                        *active_turn = Some(id);
                        *pre_ack_turn = None;
                        *legacy_completed = false;
                        *legacy_turn_id = None;
                        *idle_post_ack_err = None;
                        *pre_ack_untagged_err = None;
                    }
                }
                None
            }
            CompactEvent::CompactionItem { turn_id, completed } => match turn_id {
                Some(id) => match self.state {
                    CompactState::Pinned {
                        turn_id: pinned,
                        ref mut saw_marker,
                    } => {
                        if pinned == id && completed && !*saw_marker {
                            *saw_marker = true;
                            if let Some(res) = self.take_turn_outcome(pinned) {
                                return Some(match res {
                                    CompactTurnOutcome::Ok => Ok(()),
                                    CompactTurnOutcome::Err(err) => {
                                        Err(CompactErrorKind::ProviderFailure(err))
                                    }
                                });
                            }
                        }
                        None
                    }
                    CompactState::Unpinned {
                        active_turn,
                        legacy_turn_id,
                        idle_post_ack_err,
                        pre_ack_untagged_err,
                        ..
                    } => {
                        if let Some(active) = active_turn
                            && active != id
                            && self.turn_saw_marker(active)
                        {
                            return None;
                        }
                        if completed && !self.record_turn_saw_marker(id) {
                            return Some(Err(
                                self.enter_overflow(CompactErrorKind::TurnTableOverflow)
                            ));
                        }
                        let saw_marker = completed || self.turn_saw_marker(id);
                        let cached_outcome = self.turn_outcome(id);
                        let pending_untagged_err = if saw_marker || cached_outcome.is_some() {
                            match idle_post_ack_err {
                                Some((true, err)) => Some(err),
                                _ => pre_ack_untagged_err,
                            }
                        } else {
                            None
                        };
                        if (saw_marker || cached_outcome.is_some())
                            && legacy_turn_id != Some(id)
                            && self.failed_legacy_turn_err(legacy_turn_id).is_some()
                        {
                            if let Some(CompactTurnOutcome::Err(err)) = cached_outcome {
                                let _ = self.take_turn_outcome(id);
                                return Some(Err(CompactErrorKind::ProviderFailure(err)));
                            }
                            if let Some(err) = pending_untagged_err {
                                return Some(Err(CompactErrorKind::ProviderFailure(err)));
                            }
                            if let CompactState::Unpinned {
                                ref mut pre_ack_turn,
                                ref mut untagged_active,
                                ref mut legacy_completed,
                                ..
                            } = self.state
                            {
                                *pre_ack_turn = None;
                                *untagged_active = false;
                                *legacy_completed = true;
                            }
                            return None;
                        }
                        self.state = CompactState::Pinned {
                            turn_id: id,
                            saw_marker,
                        };
                        match cached_outcome {
                            Some(CompactTurnOutcome::Err(err)) => {
                                let _ = self.take_turn_outcome(id);
                                Some(Err(CompactErrorKind::ProviderFailure(err)))
                            }
                            Some(CompactTurnOutcome::Ok) => match pending_untagged_err {
                                Some(err) => {
                                    let _ = self.take_turn_outcome(id);
                                    Some(Err(CompactErrorKind::ProviderFailure(err)))
                                }
                                None if saw_marker => {
                                    let _ = self.take_turn_outcome(id);
                                    Some(Ok(()))
                                }
                                None => None,
                            },
                            None => pending_untagged_err
                                .map(|err| Err(CompactErrorKind::ProviderFailure(err))),
                        }
                    }
                    CompactState::AwaitingAck | CompactState::Overflowed(_) => None,
                },
                None => match self.state {
                    CompactState::Pinned {
                        turn_id: pinned,
                        ref mut saw_marker,
                    } => {
                        if completed && !*saw_marker {
                            *saw_marker = true;
                            if let Some(res) = self.take_turn_outcome(pinned) {
                                return Some(match res {
                                    CompactTurnOutcome::Ok => Ok(()),
                                    CompactTurnOutcome::Err(err) => {
                                        Err(CompactErrorKind::ProviderFailure(err))
                                    }
                                });
                            }
                        }
                        None
                    }
                    CompactState::Unpinned {
                        active_turn,
                        pre_ack_turn,
                        legacy_turn_id,
                        idle_post_ack_err,
                        pre_ack_untagged_err,
                        ..
                    } => {
                        if let Some(tid) = active_turn {
                            let saw_marker = completed || self.turn_saw_marker(tid);
                            let cached_outcome = self.turn_outcome(tid);
                            self.state = CompactState::Pinned {
                                turn_id: tid,
                                saw_marker,
                            };
                            return match cached_outcome {
                                Some(CompactTurnOutcome::Err(err)) => {
                                    let _ = self.take_turn_outcome(tid);
                                    Some(Err(CompactErrorKind::ProviderFailure(err)))
                                }
                                Some(CompactTurnOutcome::Ok) if saw_marker => {
                                    let _ = self.take_turn_outcome(tid);
                                    Some(Ok(()))
                                }
                                Some(CompactTurnOutcome::Ok) | None => None,
                            };
                        }
                        if let Some(tid) = pre_ack_turn {
                            match self.turn_outcome(tid) {
                                None => {
                                    let saw_marker = completed || self.turn_saw_marker(tid);
                                    let pending_untagged_err = if saw_marker {
                                        match idle_post_ack_err {
                                            Some((true, err)) => Some(err),
                                            _ => pre_ack_untagged_err,
                                        }
                                    } else {
                                        None
                                    };
                                    if saw_marker
                                        && self.failed_legacy_turn_err(legacy_turn_id).is_some()
                                    {
                                        if let Some(err) = pending_untagged_err {
                                            return Some(Err(CompactErrorKind::ProviderFailure(
                                                err,
                                            )));
                                        }
                                        if let CompactState::Unpinned {
                                            ref mut pre_ack_turn,
                                            ref mut untagged_active,
                                            ref mut legacy_completed,
                                            ..
                                        } = self.state
                                        {
                                            *pre_ack_turn = None;
                                            *untagged_active = false;
                                            *legacy_completed = true;
                                        }
                                        return None;
                                    }
                                    self.state = CompactState::Pinned {
                                        turn_id: tid,
                                        saw_marker,
                                    };
                                    return pending_untagged_err
                                        .map(|err| Err(CompactErrorKind::ProviderFailure(err)));
                                }
                                Some(CompactTurnOutcome::Err(err)) if completed => {
                                    let _ = self.take_turn_outcome(tid);
                                    return Some(Err(CompactErrorKind::ProviderFailure(err)));
                                }
                                Some(CompactTurnOutcome::Err(_)) => {
                                    if let CompactState::Unpinned {
                                        ref mut pre_ack_turn,
                                        ref mut untagged_active,
                                        ref mut legacy_completed,
                                        ref mut legacy_turn_id,
                                        ref mut idle_post_ack_err,
                                        ref mut pre_ack_untagged_err,
                                        ..
                                    } = self.state
                                    {
                                        *pre_ack_turn = None;
                                        *untagged_active = true;
                                        *legacy_completed = false;
                                        *legacy_turn_id = None;
                                        *idle_post_ack_err = None;
                                        *pre_ack_untagged_err = None;
                                    }
                                    return None;
                                }
                                Some(CompactTurnOutcome::Ok) => {
                                    if let CompactState::Unpinned {
                                        ref mut pre_ack_turn,
                                        ref mut untagged_active,
                                        ref mut legacy_completed,
                                        ref mut legacy_turn_id,
                                        ref mut idle_post_ack_err,
                                        ref mut pre_ack_untagged_err,
                                        ..
                                    } = self.state
                                    {
                                        *pre_ack_turn = None;
                                        if !completed {
                                            *untagged_active = true;
                                            *legacy_completed = false;
                                            *legacy_turn_id = None;
                                            *idle_post_ack_err = None;
                                            *pre_ack_untagged_err = None;
                                        } else {
                                            *untagged_active = false;
                                            *legacy_completed = true;
                                        }
                                    }
                                    return None;
                                }
                            }
                        }
                        if let CompactState::Unpinned {
                            ref mut untagged_active,
                            ref mut legacy_completed,
                            ref mut legacy_turn_id,
                            ref mut idle_post_ack_err,
                            ref mut pre_ack_untagged_err,
                            ..
                        } = self.state
                        {
                            if !completed {
                                *untagged_active = true;
                                *legacy_completed = false;
                                *legacy_turn_id = None;
                                *idle_post_ack_err = None;
                                *pre_ack_untagged_err = None;
                            } else {
                                *untagged_active = false;
                                *legacy_completed = true;
                            }
                        }
                        None
                    }
                    CompactState::AwaitingAck | CompactState::Overflowed(_) => None,
                },
            },
            CompactEvent::ThreadCompacted(turn_id) => match self.state {
                CompactState::Pinned {
                    turn_id: pinned,
                    ref mut saw_marker,
                } => {
                    if (turn_id.is_none() || turn_id == Some(pinned)) && !*saw_marker {
                        *saw_marker = true;
                        if let Some(res) = self.take_turn_outcome(pinned) {
                            return Some(match res {
                                CompactTurnOutcome::Ok => Ok(()),
                                CompactTurnOutcome::Err(err) => {
                                    Err(CompactErrorKind::ProviderFailure(err))
                                }
                            });
                        }
                    }
                    None
                }
                CompactState::Unpinned {
                    active_turn,
                    pre_ack_turn,
                    untagged_active,
                    legacy_turn_id,
                    ..
                } => {
                    if let Some(id) = turn_id
                        && !self.record_turn_saw_marker(id)
                    {
                        return Some(Err(self.enter_overflow(CompactErrorKind::TurnTableOverflow)));
                    }
                    if let Some(active) = active_turn {
                        if turn_id.is_none() || turn_id == Some(active) {
                            if !self.record_turn_saw_marker(active) {
                                return Some(Err(
                                    self.enter_overflow(CompactErrorKind::TurnTableOverflow)
                                ));
                            }
                            if let Some(res) = self.take_turn_outcome(active) {
                                return Some(match res {
                                    CompactTurnOutcome::Ok => Ok(()),
                                    CompactTurnOutcome::Err(err) => {
                                        Err(CompactErrorKind::ProviderFailure(err))
                                    }
                                });
                            }
                        }
                    } else if !untagged_active {
                        if let Some(id) = turn_id {
                            let preserve_failed_legacy = legacy_turn_id
                                .filter(|&prev| prev != id)
                                .is_some_and(|prev| {
                                    matches!(
                                        self.turn_outcome(prev),
                                        Some(CompactTurnOutcome::Err(_))
                                    )
                                });
                            if let CompactState::Unpinned {
                                ref mut legacy_completed,
                                ref mut legacy_turn_id,
                                ..
                            } = self.state
                            {
                                *legacy_completed = true;
                                if !preserve_failed_legacy {
                                    *legacy_turn_id = Some(id);
                                }
                            }
                        } else if let Some(tid) = pre_ack_turn {
                            match self.turn_outcome(tid) {
                                Some(CompactTurnOutcome::Err(err)) => {
                                    let _ = self.take_turn_outcome(tid);
                                    return Some(Err(CompactErrorKind::ProviderFailure(err)));
                                }
                                None => {
                                    let preserve_failed_legacy = legacy_turn_id
                                        .filter(|&prev| prev != tid)
                                        .is_some_and(|prev| {
                                            matches!(
                                                self.turn_outcome(prev),
                                                Some(CompactTurnOutcome::Err(_))
                                            )
                                        });
                                    if let CompactState::Unpinned {
                                        ref mut legacy_completed,
                                        ref mut legacy_turn_id,
                                        ..
                                    } = self.state
                                    {
                                        *legacy_completed = true;
                                        if !preserve_failed_legacy {
                                            *legacy_turn_id = Some(tid);
                                        }
                                    }
                                }
                                Some(CompactTurnOutcome::Ok) => {
                                    if let CompactState::Unpinned {
                                        ref mut legacy_completed,
                                        ..
                                    } = self.state
                                    {
                                        *legacy_completed = true;
                                    }
                                }
                            }
                        } else if let CompactState::Unpinned {
                            ref mut legacy_completed,
                            ..
                        } = self.state
                        {
                            *legacy_completed = true;
                        }
                    }
                    None
                }
                CompactState::AwaitingAck | CompactState::Overflowed(_) => None,
            },
            CompactEvent::TurnOutcome { turn_id, outcome } => match turn_id {
                Some(id) => match self.state {
                    CompactState::Pinned {
                        turn_id: pinned, ..
                    } => {
                        if pinned == id {
                            Some(match outcome {
                                CompactTurnOutcome::Ok => Ok(()),
                                CompactTurnOutcome::Err(err) => {
                                    Err(CompactErrorKind::ProviderFailure(err))
                                }
                            })
                        } else {
                            None
                        }
                    }
                    CompactState::Unpinned {
                        active_turn,
                        untagged_active,
                        legacy_completed,
                        legacy_turn_id,
                        idle_post_ack_err,
                        ..
                    } => {
                        if active_turn == Some(id) {
                            return match outcome {
                                CompactTurnOutcome::Err(err) => {
                                    if let CompactState::Unpinned {
                                        ref mut active_turn,
                                        ..
                                    } = self.state
                                    {
                                        *active_turn = None;
                                    }
                                    Some(Err(CompactErrorKind::ProviderFailure(err)))
                                }
                                CompactTurnOutcome::Ok => {
                                    if let Some(CompactTurnOutcome::Err(existing_err)) =
                                        self.turn_outcome(id)
                                    {
                                        if let CompactState::Unpinned {
                                            ref mut active_turn,
                                            ..
                                        } = self.state
                                        {
                                            *active_turn = None;
                                        }
                                        return Some(Err(CompactErrorKind::ProviderFailure(
                                            existing_err,
                                        )));
                                    }
                                    if self.turn_saw_marker(id) {
                                        Some(Ok(()))
                                    } else {
                                        if let CompactState::Unpinned {
                                            ref mut active_turn,
                                            ..
                                        } = self.state
                                        {
                                            *active_turn = None;
                                        }
                                        if !self.record_turn_outcome(id, CompactTurnOutcome::Ok) {
                                            return Some(Err(self.enter_overflow(
                                                CompactErrorKind::TurnTableOverflow,
                                            )));
                                        }
                                        None
                                    }
                                }
                            };
                        }
                        if (untagged_active || legacy_completed)
                            && let CompactTurnOutcome::Err(err) = outcome
                        {
                            let matches_legacy =
                                legacy_turn_id.is_none() || legacy_turn_id == Some(id);
                            if matches_legacy || !replaying_pre_ack {
                                return Some(Err(CompactErrorKind::ProviderFailure(err)));
                            }
                        }
                        if let CompactTurnOutcome::Err(err) = outcome
                            && !replaying_pre_ack
                            && !matches!(idle_post_ack_err, Some((true, _)))
                            && let CompactState::Unpinned {
                                ref mut idle_post_ack_err,
                                ..
                            } = self.state
                        {
                            *idle_post_ack_err = Some((false, err));
                        }
                        if !self.record_turn_outcome(id, outcome) {
                            return Some(Err(
                                self.enter_overflow(CompactErrorKind::TurnTableOverflow)
                            ));
                        }
                        None
                    }
                    CompactState::AwaitingAck | CompactState::Overflowed(_) => None,
                },
                None => {
                    let CompactTurnOutcome::Err(err) = outcome else {
                        return None;
                    };
                    match self.state {
                        CompactState::Pinned { .. } => {
                            Some(Err(CompactErrorKind::ProviderFailure(err)))
                        }
                        CompactState::Unpinned {
                            active_turn,
                            untagged_active,
                            legacy_completed,
                            ref mut idle_post_ack_err,
                            ref mut pre_ack_untagged_err,
                            ..
                        } => {
                            if active_turn.is_some() || untagged_active || legacy_completed {
                                return Some(Err(CompactErrorKind::ProviderFailure(err)));
                            }
                            if !replaying_pre_ack {
                                *idle_post_ack_err = Some((true, err));
                            } else {
                                *pre_ack_untagged_err = Some(err);
                            }
                            None
                        }
                        CompactState::AwaitingAck | CompactState::Overflowed(_) => None,
                    }
                }
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pre_ack_lifecycle_overflow_fails_closed_while_telemetry_drops() {
        let mut telemetry = CodexCompactMachine::<2, 2>::new();
        assert!(!telemetry.should_accept_telemetry_for(None));
        assert!(telemetry.should_accept_telemetry_for(Some(TurnKey(1))));
        // Untagged TokenUsage is dropped immediately without consuming pre-ack capacity.
        assert!(
            telemetry
                .on_event(CompactEvent::TokenUsage {
                    turn_id: None,
                    usage: CompactTokenUsage {
                        used_tokens: 50,
                        max_tokens: None,
                    },
                })
                .is_none()
        );
        assert_eq!(telemetry.pre_ack_len(), 0);
        assert!(
            telemetry
                .on_event(CompactEvent::TokenUsage {
                    turn_id: Some(TurnKey(1)),
                    usage: CompactTokenUsage {
                        used_tokens: 100,
                        max_tokens: Some(1000),
                    },
                })
                .is_none()
        );
        assert!(
            telemetry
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
            telemetry
                .on_event(CompactEvent::TokenUsage {
                    turn_id: Some(TurnKey(3)),
                    usage: CompactTokenUsage {
                        used_tokens: 300,
                        max_tokens: None,
                    },
                })
                .is_none()
        );
        assert_eq!(telemetry.pre_ack_len(), 2);
        assert!(telemetry.on_compact_ack(None).is_none());
        assert_eq!(telemetry.tracked_turn_count(), 2);

        // Pre-ack TokenUsage burst cannot cause real lifecycle events to hit PreAckQueueOverflow,
        // evicts oldest TokenUsage first, and preserves relative arrival order of remaining events.
        let mut evict_pre_ack = CodexCompactMachine::<2, 2>::new();
        assert!(
            evict_pre_ack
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
            evict_pre_ack
                .on_event(CompactEvent::TokenUsage {
                    turn_id: Some(TurnKey(2)),
                    usage: CompactTokenUsage {
                        used_tokens: 200,
                        max_tokens: None,
                    },
                })
                .is_none()
        );
        assert!(evict_pre_ack.is_pre_ack_queue_full());
        assert!(
            evict_pre_ack
                .on_event(CompactEvent::TurnStarted(TurnKey(2)))
                .is_none()
        );
        assert!(!evict_pre_ack.is_key_live(TurnKey(1)));
        assert!(evict_pre_ack.is_key_live(TurnKey(2)));
        assert!(
            evict_pre_ack
                .on_event(CompactEvent::ThreadCompacted(None))
                .is_none()
        );
        assert!(evict_pre_ack.is_awaiting_ack());
        assert_eq!(evict_pre_ack.pre_ack_len(), 2);
        assert!(evict_pre_ack.on_compact_ack(None).is_none());
        // Relative arrival order [TurnStarted(2), ThreadCompacted(None)] preserved -> Ok.
        assert!(evict_pre_ack.should_arm_grace());
        assert_eq!(
            evict_pre_ack.resolve_on_exit(false),
            CompactExitResolution::Ok
        );

        // All queued entries are non-telemetry lifecycle events -> fails closed with overflow.
        let mut overflow = CodexCompactMachine::<2, 2>::new();
        assert!(
            overflow
                .on_event(CompactEvent::TurnStarted(TurnKey(1)))
                .is_none()
        );
        assert!(
            overflow
                .on_event(CompactEvent::TurnStarted(TurnKey(2)))
                .is_none()
        );
        assert_eq!(
            overflow.on_event(CompactEvent::TurnOutcome {
                turn_id: Some(TurnKey(1)),
                outcome: CompactTurnOutcome::Ok,
            }),
            Some(Err(CompactErrorKind::PreAckQueueOverflow))
        );
        assert!(overflow.on_compact_ack(Some(TurnKey(1))).is_none());
        assert_eq!(
            overflow.resolve_on_exit(true),
            CompactExitResolution::Failed(CompactErrorKind::PreAckQueueOverflow)
        );
    }

    #[test]
    fn turn_table_overflow_fails_closed_and_evicts_unreferenced_telemetry() {
        let mut m = CodexCompactMachine::<4, 2>::new();
        assert!(m.on_compact_ack(None).is_none());
        assert!(
            m.on_event(CompactEvent::TurnOutcome {
                turn_id: Some(TurnKey(1)),
                outcome: CompactTurnOutcome::Ok,
            })
            .is_none()
        );
        assert!(
            m.on_event(CompactEvent::TurnOutcome {
                turn_id: Some(TurnKey(2)),
                outcome: CompactTurnOutcome::Ok,
            })
            .is_none()
        );
        assert_eq!(
            m.on_event(CompactEvent::TurnOutcome {
                turn_id: Some(TurnKey(3)),
                outcome: CompactTurnOutcome::Ok,
            }),
            Some(Err(CompactErrorKind::TurnTableOverflow))
        );
        assert_eq!(
            m.resolve_on_exit(true),
            CompactExitResolution::Failed(CompactErrorKind::TurnTableOverflow)
        );

        let mut evict = CodexCompactMachine::<4, 2>::new();
        assert!(evict.on_compact_ack(None).is_none());
        assert!(
            evict
                .on_event(CompactEvent::TokenUsage {
                    turn_id: Some(TurnKey(1)),
                    usage: CompactTokenUsage {
                        used_tokens: 10,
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
                        used_tokens: 20,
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
        assert_eq!(
            evict.on_event(CompactEvent::TurnOutcome {
                turn_id: Some(TurnKey(3)),
                outcome: CompactTurnOutcome::Ok,
            }),
            Some(Ok(()))
        );
    }

    #[test]
    fn failed_legacy_candidate_survives_untagged_completion_with_pre_ack_turn() {
        let turn_a = TurnKey(1);
        let turn_b = TurnKey(2);
        let err_a = CompactErrorId(42);

        for followup in [
            CompactEvent::ThreadCompacted(None),
            CompactEvent::CompactionItem {
                turn_id: None,
                completed: true,
            },
            CompactEvent::ThreadCompacted(Some(turn_b)),
            CompactEvent::CompactionItem {
                turn_id: Some(turn_b),
                completed: true,
            },
        ] {
            let mut m = CodexCompactMachine::<4, 4>::new();
            assert!(m.on_event(CompactEvent::TurnStarted(turn_b)).is_none());
            assert!(
                m.on_event(CompactEvent::TurnOutcome {
                    turn_id: Some(turn_a),
                    outcome: CompactTurnOutcome::Err(err_a),
                })
                .is_none()
            );
            assert!(
                m.on_event(CompactEvent::ThreadCompacted(Some(turn_a)))
                    .is_none()
            );
            assert!(m.on_compact_ack(None).is_none());
            assert!(m.should_arm_grace());

            let ev_res = m.on_event(followup);
            assert!(!matches!(ev_res, Some(Ok(()))));
            assert_eq!(
                m.resolve_on_exit(false),
                CompactExitResolution::Failed(CompactErrorKind::ProviderFailure(err_a))
            );
            assert_eq!(
                m.resolve_on_exit(true),
                CompactExitResolution::Failed(CompactErrorKind::ProviderFailure(err_a))
            );
            assert_eq!(
                m.resolve_on_transport_error(),
                CompactTransportResolution::Failed(CompactErrorKind::ProviderFailure(err_a))
            );
        }

        // Direct failed legacy candidate (no pre-ack TurnStarted) + cached Ok(turn_b) + tagged
        // CompactionItem(turn_b, completed: true) must preserve err_a instead of emitting Ok.
        let mut tagged_ok = CodexCompactMachine::<4, 4>::new();
        assert!(
            tagged_ok
                .on_event(CompactEvent::TurnOutcome {
                    turn_id: Some(turn_a),
                    outcome: CompactTurnOutcome::Err(err_a),
                })
                .is_none()
        );
        assert!(
            tagged_ok
                .on_event(CompactEvent::ThreadCompacted(Some(turn_a)))
                .is_none()
        );
        assert!(tagged_ok.on_compact_ack(None).is_none());
        assert!(
            tagged_ok
                .on_event(CompactEvent::TurnOutcome {
                    turn_id: Some(turn_b),
                    outcome: CompactTurnOutcome::Ok,
                })
                .is_none()
        );
        assert!(
            tagged_ok
                .on_event(CompactEvent::CompactionItem {
                    turn_id: Some(turn_b),
                    completed: true,
                })
                .is_none()
        );
        assert_eq!(
            tagged_ok.resolve_on_exit(true),
            CompactExitResolution::Failed(CompactErrorKind::ProviderFailure(err_a))
        );
        assert_eq!(
            tagged_ok.resolve_on_exit(false),
            CompactExitResolution::Failed(CompactErrorKind::ProviderFailure(err_a))
        );
        assert_eq!(
            tagged_ok.resolve_on_transport_error(),
            CompactTransportResolution::Failed(CompactErrorKind::ProviderFailure(err_a))
        );
    }

    #[test]
    fn item_started_does_not_clear_untagged_err_or_emit_ok_without_completion_marker() {
        let t1 = TurnKey(1);
        let err_u = CompactErrorId(7);

        // 1. Untagged Err + cached Ok(t1) + item/started(t1) must fail closed with err_u.
        let mut m = CodexCompactMachine::<2, 2>::new();
        assert!(m.on_compact_ack(None).is_none());
        assert!(
            m.on_event(CompactEvent::TurnOutcome {
                turn_id: None,
                outcome: CompactTurnOutcome::Err(err_u),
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
        assert_eq!(
            m.on_event(CompactEvent::CompactionItem {
                turn_id: Some(t1),
                completed: false,
            }),
            Some(Err(CompactErrorKind::ProviderFailure(err_u)))
        );
        assert_eq!(
            m.resolve_on_exit(true),
            CompactExitResolution::Failed(CompactErrorKind::ProviderFailure(err_u))
        );

        // 2. Cached Ok(t1) + item/started(t1) without completion marker never resolves Ok until
        //    a completion marker confirms compaction.
        let mut no_marker = CodexCompactMachine::<2, 2>::new();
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
        assert_eq!(
            no_marker.resolve_on_exit(true),
            CompactExitResolution::Fallback
        );
        assert_eq!(
            no_marker.resolve_on_exit(false),
            CompactExitResolution::Fallback
        );
        assert_eq!(
            no_marker.on_event(CompactEvent::CompactionItem {
                turn_id: Some(t1),
                completed: true,
            }),
            Some(Ok(()))
        );

        // 3. Sticky per-turn Err without TurnStarted(t1) survives Ok(t1) -> item/completed(t1).
        let mut sticky = CodexCompactMachine::<2, 2>::new();
        assert!(sticky.on_compact_ack(None).is_none());
        assert!(
            sticky
                .on_event(CompactEvent::TurnOutcome {
                    turn_id: Some(t1),
                    outcome: CompactTurnOutcome::Err(err_u),
                })
                .is_none()
        );
        assert!(
            sticky
                .on_event(CompactEvent::TurnOutcome {
                    turn_id: Some(t1),
                    outcome: CompactTurnOutcome::Ok,
                })
                .is_none()
        );
        assert_eq!(
            sticky.on_event(CompactEvent::CompactionItem {
                turn_id: Some(t1),
                completed: true,
            }),
            Some(Err(CompactErrorKind::ProviderFailure(err_u)))
        );
    }
}
