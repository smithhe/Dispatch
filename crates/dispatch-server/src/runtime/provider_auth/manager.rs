//! Scoped provider login sessions, cancellation, and completion.

use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use chrono::Utc;
use dispatch_core::{OrgId, RuntimeKind};

use crate::auth::SecretToken;
use crate::auth::crypto::generate_public_id;
use crate::storage::Redactor;

use super::output::{extract_device_code, extract_official_auth_url, strip_ansi_codes};
use super::transport::StdProviderCliTransport;
use super::types::{
    CliLoginSpec, DEFAULT_AUTH_SESSION_TTL, MAX_AUTH_CODE_BYTES, OnAuthCompletedCallback,
    OnScopedAuthCompletedCallback, ProviderAuthError, ProviderAuthKiller, ProviderAuthProcess,
    ProviderAuthSessionSnapshot, ProviderAuthSessionState, ProviderCliTransport,
};

struct AuthSessionEntry {
    snapshot: ProviderAuthSessionSnapshot,
    killer: Option<Arc<dyn ProviderAuthKiller>>,
    process_stdin: Option<Box<dyn ProviderAuthProcess>>,
    code_submitted: bool,
}

/// Scoped manager for official browser-OAuth CLI login sessions (supporting both org-level and
/// per-agent scopes).
///
/// Enforces at most 1 active auth session per `(scope_key, runtime_kind)`, bounded TTL with
/// automatic process-group teardown, strict output redaction, and clean shutdown on
/// [`std::ops::Drop`].
pub struct ProviderAuthManager {
    transport: Arc<dyn ProviderCliTransport>,
    session_ttl: Duration,
    sessions: Arc<StdMutex<HashMap<(String, RuntimeKind), AuthSessionEntry>>>,
}

impl fmt::Debug for ProviderAuthManager {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let count = self
            .sessions
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .len();
        f.debug_struct("ProviderAuthManager")
            .field("session_ttl", &self.session_ttl)
            .field("tracked_sessions", &count)
            .finish()
    }
}

impl Drop for ProviderAuthManager {
    fn drop(&mut self) {
        let killers: Vec<Arc<dyn ProviderAuthKiller>> = {
            let mut map = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
            map.values_mut()
                .filter_map(|entry| {
                    entry.process_stdin = None;
                    entry.killer.take()
                })
                .collect()
        };
        if !killers.is_empty() {
            let _ = std::thread::Builder::new()
                .name("dispatch-auth-mgr-drop".to_string())
                .spawn(move || {
                    for killer in killers {
                        killer.terminate();
                    }
                });
        }
    }
}

enum AuthSpawnHandoff {
    Pending,
    Completed(Result<Box<dyn ProviderAuthProcess>, ProviderAuthError>),
    Taken,
    Cancelled,
}

/// RAII guard cleaning up an active `Starting` session entry (and terminating any login process
/// spawned before cancellation) if `start_login_scoped` fails, panics, or is dropped before the
/// background TTL watcher takes ownership.
struct StartingAuthGuard {
    sessions: Arc<StdMutex<HashMap<(String, RuntimeKind), AuthSessionEntry>>>,
    key: (String, RuntimeKind),
    session_id: String,
    spawn_handoff: Option<Arc<StdMutex<AuthSpawnHandoff>>>,
    armed: bool,
}

impl StartingAuthGuard {
    fn attach_spawn_handoff(&mut self, handoff: Arc<StdMutex<AuthSpawnHandoff>>) {
        self.spawn_handoff = Some(handoff);
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for StartingAuthGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        self.armed = false;

        let entry_killer = {
            let mut map = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
            if map.get(&self.key).is_some_and(|e| {
                e.snapshot.session_id == self.session_id && e.snapshot.status.is_active()
            }) {
                map.remove(&self.key).and_then(|e| e.killer)
            } else {
                None
            }
        };

        let mut handoff_killer: Option<Arc<dyn ProviderAuthKiller>> = None;
        if let Some(handoff) = self.spawn_handoff.take() {
            let mut h = handoff.lock().unwrap_or_else(|e| e.into_inner());
            let prev = std::mem::replace(&mut *h, AuthSpawnHandoff::Cancelled);
            if let AuthSpawnHandoff::Completed(Ok(proc_handle)) = prev {
                handoff_killer = Some(proc_handle.killer());
            }
        }

        if entry_killer.is_some() || handoff_killer.is_some() {
            let _ = std::thread::Builder::new()
                .name("dispatch-auth-start-cancel".to_string())
                .spawn(move || {
                    if let Some(k) = entry_killer {
                        k.terminate();
                    }
                    if let Some(k) = handoff_killer {
                        k.terminate();
                    }
                });
        }
    }
}

impl ProviderAuthManager {
    /// Creates a new manager backed by [`crate::runtime::StdProviderCliTransport`] and
    /// [`crate::runtime::DEFAULT_AUTH_SESSION_TTL`].
    pub fn new() -> Self {
        Self::with_transport(Arc::new(StdProviderCliTransport), DEFAULT_AUTH_SESSION_TTL)
    }

    /// Creates a new manager with a custom [`crate::runtime::ProviderCliTransport`] and bounded TTL
    /// (for tests).
    pub fn with_transport(transport: Arc<dyn ProviderCliTransport>, session_ttl: Duration) -> Self {
        Self {
            transport,
            session_ttl: session_ttl.max(Duration::from_millis(25)),
            sessions: Arc::new(StdMutex::new(HashMap::new())),
        }
    }

    /// Returns a reference to the underlying [`crate::runtime::ProviderCliTransport`].
    pub fn transport(&self) -> &Arc<dyn ProviderCliTransport> {
        &self.transport
    }

    fn org_scope_key(org_id: &OrgId) -> String {
        format!("org:{}", org_id.as_str())
    }

    /// Returns the current or most recent auth session snapshot for `(org_id, runtime_kind)`.
    pub fn get_status(
        &self,
        org_id: &OrgId,
        runtime_kind: RuntimeKind,
    ) -> Option<ProviderAuthSessionSnapshot> {
        self.get_status_scoped(&Self::org_scope_key(org_id), runtime_kind)
    }

    /// Returns the current or most recent auth session snapshot for `(scope_key, runtime_kind)`.
    pub fn get_status_scoped(
        &self,
        scope_key: &str,
        runtime_kind: RuntimeKind,
    ) -> Option<ProviderAuthSessionSnapshot> {
        let map = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
        map.get(&(scope_key.to_string(), runtime_kind))
            .map(|entry| entry.snapshot.clone())
    }

    /// Cleanly terminates all active browser-OAuth CLI subprocesses across all organizations.
    pub async fn shutdown_all(&self) {
        let killers: Vec<Arc<dyn ProviderAuthKiller>> = {
            let mut map = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
            let mut out = Vec::new();
            for entry in map.values_mut() {
                entry.process_stdin = None;
                if entry.snapshot.status.is_active() {
                    entry.snapshot.status = ProviderAuthSessionState::Cancelled;
                    entry.snapshot.updated_at = Utc::now();
                }
                if let Some(k) = entry.killer.take() {
                    out.push(k);
                }
            }
            out
        };
        if !killers.is_empty() {
            let _ = tokio::task::spawn_blocking(move || {
                for killer in killers {
                    killer.terminate();
                }
            })
            .await;
        }
    }

    /// Starts an official browser-OAuth CLI login session for `(org_id, runtime_kind)`.
    ///
    /// Enforces a hard cap of 1 active session per `(org_id, runtime_kind)`.
    pub async fn start_login(
        &self,
        org_id: OrgId,
        spec: CliLoginSpec,
        on_completed: Option<OnAuthCompletedCallback>,
    ) -> Result<ProviderAuthSessionSnapshot, ProviderAuthError> {
        let scope_key = Self::org_scope_key(&org_id);
        let wrapped = on_completed.map(|cb| -> OnScopedAuthCompletedCallback {
            let org_id = org_id.clone();
            Arc::new(move |_scope, kind| cb(org_id.clone(), kind))
        });
        self.start_login_scoped(scope_key, spec, wrapped).await
    }

    /// Starts an official browser-OAuth CLI login session for an arbitrary `(scope_key, runtime_kind)`
    /// (such as `agent:<agent_id>`).
    pub async fn start_login_scoped(
        &self,
        scope_key: String,
        spec: CliLoginSpec,
        on_completed: Option<OnScopedAuthCompletedCallback>,
    ) -> Result<ProviderAuthSessionSnapshot, ProviderAuthError> {
        let runtime_kind = spec.runtime_kind;
        let key = (scope_key.clone(), runtime_kind);
        let needs_code_input = spec.needs_code_input;
        let session_id = generate_public_id("pauth_", 12)
            .map_err(|_| ProviderAuthError::CommandFailed("CSPRNG unavailable".to_string()))?;

        // Reserve slot atomically before spawning subprocess so concurrent starts cannot race.
        let now = Utc::now();
        let expires_at = now
            + chrono::Duration::from_std(self.session_ttl)
                .unwrap_or(chrono::Duration::seconds(300));
        let initial_snapshot = ProviderAuthSessionSnapshot {
            session_id: session_id.clone(),
            runtime_kind,
            status: ProviderAuthSessionState::Starting,
            auth_url: None,
            device_code: None,
            needs_code_input,
            error: None,
            started_at: now,
            updated_at: now,
            expires_at,
        };
        let replaced_killer: Option<Arc<dyn ProviderAuthKiller>> = {
            let mut map = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(existing) = map.get(&key)
                && existing.snapshot.status.is_active()
            {
                return Err(ProviderAuthError::SessionAlreadyActive);
            }
            map.insert(
                key.clone(),
                AuthSessionEntry {
                    snapshot: initial_snapshot.clone(),
                    killer: None,
                    process_stdin: None,
                    code_submitted: false,
                },
            )
            .and_then(|old| old.killer)
        };
        // Guard the `Starting` reservation across every `.await` until the TTL watcher is spawned
        // so cancelling or failing mid-start never leaks a permanently stuck `Starting` entry.
        let mut starting_guard = StartingAuthGuard {
            sessions: Arc::clone(&self.sessions),
            key: key.clone(),
            session_id: session_id.clone(),
            spawn_handoff: None,
            armed: true,
        };
        if let Some(old_killer) = replaced_killer {
            let _ = tokio::task::spawn_blocking(move || old_killer.terminate()).await;
        }

        let handoff = Arc::new(StdMutex::new(AuthSpawnHandoff::Pending));
        starting_guard.attach_spawn_handoff(Arc::clone(&handoff));
        let transport = Arc::clone(&self.transport);
        let handoff_for_spawn = Arc::clone(&handoff);
        let spawn_task = tokio::spawn(async move {
            let res = transport.spawn_login(spec).await;
            let cancelled_killer = {
                let mut h = handoff_for_spawn.lock().unwrap_or_else(|e| e.into_inner());
                if matches!(*h, AuthSpawnHandoff::Cancelled) {
                    res.ok().map(|proc_handle| proc_handle.killer())
                } else {
                    *h = AuthSpawnHandoff::Completed(res);
                    None
                }
            };
            if let Some(killer) = cancelled_killer {
                let _ = tokio::task::spawn_blocking(move || killer.terminate()).await;
            }
        });

        if let Err(err) = spawn_task.await {
            return Err(ProviderAuthError::CommandFailed(format!(
                "auth login spawn task failed: {err}"
            )));
        }
        let mut proc_handle = {
            let mut h = handoff.lock().unwrap_or_else(|e| e.into_inner());
            match std::mem::replace(&mut *h, AuthSpawnHandoff::Taken) {
                AuthSpawnHandoff::Completed(res) => res?,
                _ => {
                    return Err(ProviderAuthError::CommandFailed(
                        "auth login spawn handoff did not complete".to_string(),
                    ));
                }
            }
        };

        let killer = proc_handle.killer();
        let output_rx = proc_handle.take_output_rx();
        let exit_rx = proc_handle.take_exit_rx();

        // Check both session_id AND active status so a `cancel()` arriving mid-spawn immediately
        // terminates the newly spawned subprocess outside the mutex lock (zero leak).
        let cancelled_during_spawn = {
            let mut map = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(entry) = map.get_mut(&key)
                && entry.snapshot.session_id == session_id
                && entry.snapshot.status.is_active()
            {
                entry.killer = Some(Arc::clone(&killer));
                entry.process_stdin = Some(proc_handle);
                false
            } else {
                true
            }
        };
        if cancelled_during_spawn {
            starting_guard.disarm();
            let _ = tokio::task::spawn_blocking(move || killer.terminate()).await;
            return Err(ProviderAuthError::NoActiveSession);
        }

        // Spawn background watcher to parse official HTTPS URLs & device codes, enforce TTL, and
        // handle completion/failure cleanly.
        let sessions_arc = Arc::clone(&self.sessions);
        let ttl = self.session_ttl;
        let watch_key = key.clone();
        let watch_session_id = session_id.clone();
        tokio::spawn(async move {
            let deadline = tokio::time::Instant::now() + ttl;
            let mut output_rx = output_rx;
            let mut exit_rx = exit_rx;
            let mut last_diagnostic: Option<String> = None;

            loop {
                let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
                if remaining.is_zero() {
                    let k = Arc::clone(&killer);
                    let _ = tokio::task::spawn_blocking(move || k.terminate()).await;
                    let mut map = sessions_arc.lock().unwrap_or_else(|e| e.into_inner());
                    if let Some(entry) = map.get_mut(&watch_key)
                        && entry.snapshot.session_id == watch_session_id
                        && entry.snapshot.status.is_active()
                    {
                        entry.snapshot.status = ProviderAuthSessionState::Failed;
                        entry.snapshot.error = Some("Sign-in session timed out.".to_string());
                        entry.snapshot.updated_at = Utc::now();
                        entry.killer = None;
                        entry.process_stdin = None;
                    }
                    return;
                }

                tokio::select! {
                    line = async {
                        match output_rx.as_mut() {
                            Some(rx) => rx.recv().await,
                            None => std::future::pending::<Option<String>>().await,
                        }
                    } => {
                        match line {
                            Some(raw_line) => {
                                let extracted_url = extract_official_auth_url(watch_key.1, &raw_line);
                                let extracted_code = extract_device_code(&raw_line);
                                let redactor = Redactor::new();
                                let clean = strip_ansi_codes(&raw_line);
                                let safe_line = redactor
                                    .redact_str(clean.trim())
                                    .redacted_str()
                                    .unwrap_or("")
                                    .chars()
                                    .take(240)
                                    .collect::<String>();
                                if !safe_line.is_empty() {
                                    last_diagnostic = Some(safe_line);
                                }
                                let mut map = sessions_arc.lock().unwrap_or_else(|e| e.into_inner());
                                if let Some(entry) = map.get_mut(&watch_key)
                                    && entry.snapshot.session_id == watch_session_id
                                    && entry.snapshot.status.is_active()
                                {
                                    // First valid match wins so trailing docs/help links never clobber the OAuth URL,
                                    // and once `submit_code` has been accepted never regress back to `AwaitingCode`.
                                    if entry.snapshot.auth_url.is_none()
                                        && let Some(url) = extracted_url
                                    {
                                        entry.snapshot.auth_url = Some(url);
                                        if !entry.code_submitted {
                                            entry.snapshot.status = if entry.snapshot.needs_code_input {
                                                ProviderAuthSessionState::AwaitingCode
                                            } else {
                                                ProviderAuthSessionState::AwaitingBrowser
                                            };
                                        }
                                        entry.snapshot.updated_at = Utc::now();
                                    }
                                    if entry.snapshot.device_code.is_none()
                                        && let Some(code) = extracted_code
                                    {
                                        entry.snapshot.device_code = Some(code);
                                        entry.snapshot.updated_at = Utc::now();
                                    }
                                }
                            }
                            None => {
                                output_rx = None;
                                if exit_rx.is_none() {
                                    return;
                                }
                            }
                        }
                    }
                    exit_res = async {
                        match exit_rx.as_mut() {
                            Some(rx) => rx.await,
                            None => std::future::pending().await,
                        }
                    } => {
                        if let Some(ref mut rx) = output_rx {
                            while let Ok(raw_line) = rx.try_recv() {
                                let redactor = Redactor::new();
                                let clean = strip_ansi_codes(&raw_line);
                                let safe_line = redactor
                                    .redact_str(clean.trim())
                                    .redacted_str()
                                    .unwrap_or("")
                                    .chars()
                                    .take(240)
                                    .collect::<String>();
                                if !safe_line.is_empty() {
                                    last_diagnostic = Some(safe_line);
                                }
                            }
                        }
                        let exit_code = exit_res.ok().flatten();
                        let succeeded = exit_code == Some(0);
                        let is_still_active = {
                            let mut map = sessions_arc.lock().unwrap_or_else(|e| e.into_inner());
                            if let Some(entry) = map.get_mut(&watch_key)
                                && entry.snapshot.session_id == watch_session_id
                                && entry.snapshot.status.is_active()
                            {
                                entry.killer = None;
                                entry.process_stdin = None;
                                if !succeeded {
                                    entry.snapshot.updated_at = Utc::now();
                                    entry.snapshot.status = ProviderAuthSessionState::Failed;
                                    entry.snapshot.error = Some(match last_diagnostic {
                                        Some(diag) if !diag.is_empty() => diag,
                                        _ => format!(
                                            "Sign-in CLI exited with status {}",
                                            exit_code
                                                .map(|c| c.to_string())
                                                .unwrap_or_else(|| "terminated".to_string())
                                        ),
                                    });
                                    false
                                } else {
                                    true
                                }
                            } else {
                                false
                            }
                        };
                        if is_still_active {
                            // Await persistence + registry hot-reload BEFORE publishing `Completed`
                            // so callers never observe `Completed` alongside stale `auth_required`.
                            let callback_result = match on_completed {
                                Some(cb) => cb(watch_key.0.clone(), watch_key.1).await,
                                None => Ok(()),
                            };
                            let mut map = sessions_arc.lock().unwrap_or_else(|e| e.into_inner());
                            if let Some(entry) = map.get_mut(&watch_key)
                                && entry.snapshot.session_id == watch_session_id
                                && entry.snapshot.status.is_active()
                            {
                                entry.snapshot.updated_at = Utc::now();
                                match callback_result {
                                    Ok(()) => {
                                        entry.snapshot.status = ProviderAuthSessionState::Completed;
                                        entry.snapshot.error = None;
                                    }
                                    Err(err_msg) => {
                                        let redactor = Redactor::new();
                                        let safe = redactor
                                            .redact_str(err_msg.trim())
                                            .redacted_str()
                                            .unwrap_or("sign-in verification failed")
                                            .chars()
                                            .take(240)
                                            .collect::<String>();
                                        entry.snapshot.status = ProviderAuthSessionState::Failed;
                                        entry.snapshot.error = Some(if safe.is_empty() {
                                            "sign-in verification failed".to_string()
                                        } else {
                                            safe
                                        });
                                    }
                                }
                            }
                        }
                        return;
                    }
                    _ = tokio::time::sleep(remaining) => {}
                }
            }
        });
        starting_guard.disarm();

        // Give the login CLI a brief head start (up to 400ms) so the initial response often
        // already includes the sign-in URL and device code without waiting for the first poll.
        let quick_deadline = tokio::time::Instant::now() + Duration::from_millis(400);
        while tokio::time::Instant::now() < quick_deadline {
            let current = self.get_status_scoped(&scope_key, runtime_kind);
            if let Some(ref snap) = current
                && (snap.auth_url.is_some() || !snap.status.is_active())
            {
                return Ok(snap.clone());
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }

        Ok(self
            .get_status_scoped(&scope_key, runtime_kind)
            .unwrap_or(initial_snapshot))
    }

    /// Pipes a user-pasted OAuth authorization code to the active login session's stdin without
    /// logging or persisting the code.
    pub fn submit_code(
        &self,
        org_id: &OrgId,
        runtime_kind: RuntimeKind,
        raw_code: SecretToken,
    ) -> Result<ProviderAuthSessionSnapshot, ProviderAuthError> {
        self.submit_code_scoped(&Self::org_scope_key(org_id), runtime_kind, raw_code)
    }

    /// Pipes a user-pasted OAuth authorization code to the active scoped login session's stdin.
    pub fn submit_code_scoped(
        &self,
        scope_key: &str,
        runtime_kind: RuntimeKind,
        raw_code: SecretToken,
    ) -> Result<ProviderAuthSessionSnapshot, ProviderAuthError> {
        let trimmed = raw_code.expose().trim();
        if trimmed.is_empty() {
            return Err(ProviderAuthError::InvalidCode(
                "authorization code must not be empty",
            ));
        }
        if trimmed.len() > MAX_AUTH_CODE_BYTES {
            return Err(ProviderAuthError::InvalidCode(
                "authorization code exceeds maximum length",
            ));
        }
        if trimmed.bytes().any(|b| b.is_ascii_control()) {
            return Err(ProviderAuthError::InvalidCode(
                "authorization code must not contain ASCII control characters",
            ));
        }
        let sanitized = SecretToken::new(trimmed.to_string());

        let mut map = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
        let Some(entry) = map.get_mut(&(scope_key.to_string(), runtime_kind)) else {
            return Err(ProviderAuthError::NoActiveSession);
        };
        if !entry.snapshot.status.is_active() {
            return Err(ProviderAuthError::NoActiveSession);
        }
        if !entry.snapshot.needs_code_input {
            return Err(ProviderAuthError::CodeInputNotSupported);
        }
        let Some(ref mut proc_handle) = entry.process_stdin else {
            return Err(ProviderAuthError::NoActiveSession);
        };
        proc_handle.write_stdin_secret(&sanitized)?;
        entry.code_submitted = true;
        entry.snapshot.status = ProviderAuthSessionState::AwaitingBrowser;
        entry.snapshot.updated_at = Utc::now();
        Ok(entry.snapshot.clone())
    }

    /// Cancels any active login session for `(org_id, runtime_kind)` and terminates its process
    /// group cleanly.
    ///
    /// When `expected_session_id` is `Some(id)` and the currently tracked session has a different
    /// `session_id`, this call is a safe no-op that returns the current snapshot without killing
    /// the newer session.
    pub async fn cancel(
        &self,
        org_id: &OrgId,
        runtime_kind: RuntimeKind,
        expected_session_id: Option<&str>,
    ) -> Result<ProviderAuthSessionSnapshot, ProviderAuthError> {
        self.cancel_scoped(
            &Self::org_scope_key(org_id),
            runtime_kind,
            expected_session_id,
        )
        .await
    }

    /// Cancels any active login session for `(scope_key, runtime_kind)` and terminates its process
    /// group cleanly.
    pub async fn cancel_scoped(
        &self,
        scope_key: &str,
        runtime_kind: RuntimeKind,
        expected_session_id: Option<&str>,
    ) -> Result<ProviderAuthSessionSnapshot, ProviderAuthError> {
        let (killer, snapshot) = {
            let mut map = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
            let Some(entry) = map.get_mut(&(scope_key.to_string(), runtime_kind)) else {
                return Err(ProviderAuthError::NoActiveSession);
            };
            if let Some(expected) = expected_session_id.map(str::trim).filter(|s| !s.is_empty())
                && entry.snapshot.session_id != expected
            {
                return Ok(entry.snapshot.clone());
            }
            let killer = entry.killer.take();
            entry.process_stdin = None;
            if entry.snapshot.status.is_active() {
                entry.snapshot.status = ProviderAuthSessionState::Cancelled;
                entry.snapshot.error = None;
                entry.snapshot.updated_at = Utc::now();
            }
            (killer, entry.snapshot.clone())
        };
        if let Some(k) = killer {
            let _ = tokio::task::spawn_blocking(move || k.terminate()).await;
        }
        Ok(snapshot)
    }
}

impl Default for ProviderAuthManager {
    fn default() -> Self {
        Self::new()
    }
}
