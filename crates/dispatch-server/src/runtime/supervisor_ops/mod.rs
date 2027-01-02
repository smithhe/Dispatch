//! Execution guardrail evaluation, honest `Stop Ticket` / `Stop Project`, and `UnknownHold` /
//! stranded `Cancelling` reconciliation operations on [`super::ExecutionSupervisor`].

mod accounting;
mod cancel;
mod guardrails;
mod observed_status;
mod persistence;
mod reconciliation;
mod stop_control;

pub(super) use self::persistence::{PersistTerminalOutcome, build_terminal_candidate_record};
