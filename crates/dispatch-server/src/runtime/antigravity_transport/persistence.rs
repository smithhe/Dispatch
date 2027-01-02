//! Process identity records and durable exit tombstones.

use std::path::{Path, PathBuf};
use std::sync::Mutex as StdMutex;

use chrono::{DateTime, Utc};
use dispatch_core::{RuntimeKind, TerminalOutcome};
use rand::RngCore as _;
use serde::{Deserialize, Serialize};

use super::types::ProcessProbeState;
use crate::runtime::validate_session_id;

/// Persisted OS process-group anchor written to `state_dir` (when configured) so a restarted
/// coordinator can safely probe, cancel, or force-kill surviving worker process groups while
/// guarding against OS PID reuse via process start-time ticks. Once exit is confirmed, an
/// `exited_outcome` tombstone and `exited_at` timestamp are retained until
/// `cleanup_reconciled_state` runs after durable DB finalization.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) struct PersistedProcessRecord {
    pub(super) leader_pid: u32,
    pub(super) pgid: u32,
    pub(super) start_ticks: Option<u64>,
    #[serde(default)]
    pub(super) exited_outcome: Option<String>,
    #[serde(default)]
    pub(super) exited_at: Option<DateTime<Utc>>,
}

fn process_state_file_path(state_dir: &Path, process_id: &str) -> Option<PathBuf> {
    if validate_session_id(RuntimeKind::Antigravity, process_id).is_err() {
        return None;
    }
    Some(state_dir.join(format!("{process_id}.json")))
}

pub(super) fn save_process_state_file(
    state_dir: &Path,
    process_id: &str,
    record: &PersistedProcessRecord,
) -> std::io::Result<()> {
    let Some(path) = process_state_file_path(state_dir, process_id) else {
        return Ok(());
    };
    std::fs::create_dir_all(state_dir)?;
    let data = serde_json::to_vec(record)
        .map_err(|err| std::io::Error::other(format!("serialize process record: {err}")))?;
    let mut nonce = [0u8; 8];
    rand::rng().fill_bytes(&mut nonce);
    let mut nonce_hex = String::with_capacity(16);
    for byte in nonce {
        nonce_hex.push_str(&format!("{byte:02x}"));
    }
    let tmp = state_dir.join(format!(".{process_id}.{nonce_hex}.tmp"));
    std::fs::write(&tmp, data)?;
    if let Err(err) = std::fs::rename(&tmp, path) {
        let _ = std::fs::remove_file(&tmp);
        return Err(err);
    }
    Ok(())
}

pub(super) fn load_process_state_file(
    state_dir: &Path,
    process_id: &str,
) -> Option<PersistedProcessRecord> {
    let path = process_state_file_path(state_dir, process_id)?;
    let bytes = std::fs::read(path).ok()?;
    serde_json::from_slice(&bytes).ok()
}

pub(super) fn remove_process_state_file(state_dir: &Path, process_id: &str) {
    if let Some(path) = process_state_file_path(state_dir, process_id) {
        let _ = std::fs::remove_file(path);
    }
}

/// Atomically persists a terminal exit tombstone in `state_dir` under `state_file_lock`,
/// preserving any already-recorded `exited_outcome` and `exited_at` so later cancel/kill retries
/// never clobber a natural `"exited_success"` or `"exited_failure"` outcome, and returning `Ok(())`
/// early if the state file was already deleted by `cleanup_reconciled_state` (never resurrecting an
/// orphaned file). Propagates I/O and deserialization errors so callers preserve live state instead
/// of silently discarding terminal outcomes.
pub(super) fn mark_process_state_exited(
    state_file_lock: &StdMutex<()>,
    state_dir: &Path,
    process_id: &str,
    exited_outcome: &str,
    exited_at: DateTime<Utc>,
) -> std::io::Result<()> {
    let _guard = state_file_lock.lock().unwrap_or_else(|e| e.into_inner());
    let Some(path) = process_state_file_path(state_dir, process_id) else {
        return Ok(());
    };
    let bytes = match std::fs::read(&path) {
        Ok(b) => b,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(err) => return Err(err),
    };
    let mut record: PersistedProcessRecord = serde_json::from_slice(&bytes)
        .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidData, err))?;
    if record.exited_outcome.is_some() {
        return Ok(());
    }
    record.exited_outcome = Some(exited_outcome.to_string());
    record.exited_at = Some(exited_at);
    save_process_state_file(state_dir, process_id, &record)
}

pub(super) fn tombstone_to_terminal_outcome(outcome: &str) -> (TerminalOutcome, String) {
    match outcome {
        "exited_success" => (
            TerminalOutcome::Completed,
            "persisted local process confirmed exited cleanly".to_string(),
        ),
        "exited_failure" => (
            TerminalOutcome::Failed,
            "persisted local process confirmed exited with failure".to_string(),
        ),
        _ => (
            TerminalOutcome::Cancelled,
            "persisted local process group confirmed exited".to_string(),
        ),
    }
}

pub(super) fn tombstone_to_probe_state(outcome: &str) -> ProcessProbeState {
    match outcome {
        "exited_success" => ProcessProbeState::ExitedSuccess {
            summary: Some("persisted local process confirmed exited cleanly".to_string()),
        },
        "exited_failure" => ProcessProbeState::ExitedFailure {
            reason: "persisted local process confirmed exited with failure".to_string(),
        },
        _ => ProcessProbeState::ExitedCancelled {
            reason: Some("persisted local process group confirmed exited".to_string()),
        },
    }
}
