//! Sign-in URLs, device codes, and account status from provider CLI output.

use dispatch_core::RuntimeKind;
use regex::Regex;
use serde_json::Value;
use url::Url;

use crate::storage::Redactor;

use super::types::CliCommandOutput;

/// Strips ANSI CSI (including private `?`/`=`/`>` prefixes) and OSC (`\x1b]...\x07` / `\x1b]...\x1b\\`)
/// escape sequences from CLI output before URL/device-code extraction.
pub(super) fn strip_ansi_codes(input: &str) -> String {
    static OSC_RE: std::sync::LazyLock<Regex> = std::sync::LazyLock::new(|| {
        Regex::new(r"\x1b\][^\x07\x1b]*(?:\x07|\x1b\\)").expect("osc regex")
    });
    static CSI_RE: std::sync::LazyLock<Regex> =
        std::sync::LazyLock::new(|| Regex::new(r"\x1b\[[?=>]?[0-9;]*[A-Za-z]").expect("csi regex"));
    let no_osc = OSC_RE.replace_all(input, "");
    CSI_RE.replace_all(&no_osc, "").into_owned()
}

fn is_allowed_oauth_host(runtime_kind: RuntimeKind, host: &str) -> bool {
    let lower = host.trim_end_matches('.').to_ascii_lowercase();
    match runtime_kind {
        RuntimeKind::Codex => {
            matches!(
                lower.as_str(),
                "auth.openai.com" | "chatgpt.com" | "openai.com"
            ) || lower.ends_with(".openai.com")
                || lower.ends_with(".chatgpt.com")
        }
        RuntimeKind::Antigravity => matches!(
            lower.as_str(),
            "accounts.google.com" | "oauth2.googleapis.com"
        ),
        RuntimeKind::CursorCloud => {
            lower == "cursor.com" || lower.ends_with(".cursor.com") || lower.ends_with(".cursor.sh")
        }
    }
}

/// Extracts the first official `https://` sign-in URL matching `runtime_kind`'s OAuth host
/// allowlist from a CLI output line.
///
/// Strictly enforces `https://`, allowed provider host, no embedded userinfo, no fragment, and no
/// ASCII control characters.
pub fn extract_official_auth_url(runtime_kind: RuntimeKind, line: &str) -> Option<String> {
    static URL_RE: std::sync::LazyLock<Regex> = std::sync::LazyLock::new(|| {
        Regex::new(r"https://[^\s\x00-\x1f\x7f<>\x22'\x60]+").expect("url regex")
    });
    let clean = strip_ansi_codes(line);
    for m in URL_RE.find_iter(&clean) {
        let candidate = m.as_str().trim_end_matches(['.', ',', ')', ']', ';', ':']);
        if candidate.bytes().any(|b| b.is_ascii_control()) {
            continue;
        }
        let Ok(parsed) = Url::parse(candidate) else {
            continue;
        };
        if parsed.scheme() == "https"
            && parsed.username().is_empty()
            && parsed.password().is_none()
            && parsed.fragment().is_none()
            && let Some(host) = parsed.host_str()
            && is_allowed_oauth_host(runtime_kind, host)
        {
            return Some(parsed.as_str().to_string());
        }
    }
    None
}

/// Extracts an optional one-time device code (e.g., `ABCD-1234` or standalone `ABCD-EFGH`) printed
/// by `codex login --device-auth`.
pub fn extract_device_code(line: &str) -> Option<String> {
    static DEVICE_CODE_RE: std::sync::LazyLock<Regex> = std::sync::LazyLock::new(|| {
        Regex::new(r"\b([A-Z0-9]{4,5}-[A-Z0-9]{4,5})\b").expect("device code regex")
    });
    let clean = strip_ansi_codes(line);
    let trimmed_clean = clean.trim();
    // Avoid matching URL path/query segments that happen to contain uppercase hex.
    let without_urls = if let Some(idx) = clean.find("https://") {
        &clean[..idx]
    } else {
        clean.as_str()
    };
    for caps in DEVICE_CODE_RE.captures_iter(without_urls) {
        let candidate = &caps[1];
        if trimmed_clean == candidate
            || candidate.chars().any(|c| c.is_ascii_digit())
            || clean.to_ascii_lowercase().contains("code")
        {
            return Some(candidate.to_string());
        }
    }
    None
}

fn contains_negated_auth_phrase(text: &str) -> bool {
    let lower = text.to_ascii_lowercase();
    lower.contains("not logged in")
        || lower.contains("not signed in")
        || lower.contains("unauthenticated")
        || lower.contains("logged_out")
        || lower.contains("logged out")
}

/// Extracts the JSON object payload from `cursor-agent status --format json` output, tolerating
/// leading non-JSON lines such as `Tip: You can start the Cursor CLI with ...`.
fn parse_cursor_status_json(stdout: &str) -> Option<Value> {
    let clean = strip_ansi_codes(stdout);
    let trimmed = clean.trim();
    if let Ok(val) = serde_json::from_str::<Value>(trimmed)
        && val.is_object()
    {
        return Some(val);
    }
    for (idx, ch) in trimmed.char_indices() {
        if ch == '{' && (idx == 0 || trimmed.as_bytes()[idx - 1] == b'\n') {
            let slice = &trimmed[idx..];
            if let Ok(val) = serde_json::from_str::<Value>(slice)
                && val.is_object()
            {
                return Some(val);
            }
            let mut de = serde_json::Deserializer::from_str(slice).into_iter::<Value>();
            if let Some(Ok(val)) = de.next()
                && val.is_object()
            {
                return Some(val);
            }
        }
    }
    None
}

/// Determines whether the official CLI status probe output indicates an authenticated session.
///
/// Empirically handles `cursor-agent status --format json`, which exits `0` even when
/// unauthenticated (`{"status":"unauthenticated","isAuthenticated":false,...}`) and may prepend a
/// non-JSON `Tip:` line before the JSON object.
pub fn is_cli_authenticated(runtime_kind: RuntimeKind, output: &CliCommandOutput) -> bool {
    if !output.success() {
        return false;
    }
    if runtime_kind == RuntimeKind::CursorCloud
        && let Some(val) = parse_cursor_status_json(&output.stdout)
    {
        if let Some(status) = val.get("status").and_then(Value::as_str)
            && contains_negated_auth_phrase(status)
        {
            return false;
        }
        if let Some(flag) = val.get("isAuthenticated").and_then(Value::as_bool) {
            return flag;
        }
        for key in ["loggedIn", "logged_in", "authenticated"] {
            if let Some(flag) = val.get(key).and_then(Value::as_bool) {
                return flag;
            }
        }
        // Fail closed if JSON did not explicitly report an authenticated status.
        if let Some(status) = val.get("status").and_then(Value::as_str) {
            let lower = status.to_ascii_lowercase();
            return lower == "authenticated" || lower == "logged_in";
        }
        return false;
    }
    let combined = format!("{}\n{}", output.stdout, output.stderr);
    !contains_negated_auth_phrase(&combined)
}

/// Fail-closed check determining whether a CLI status probe output explicitly confirms that no
/// active credentials remain, never treating crashed, signal-terminated, or unrelated-error probes
/// as confirmed sign-out.
pub fn is_cli_explicitly_signed_out(runtime_kind: RuntimeKind, output: &CliCommandOutput) -> bool {
    if output.exit_code.is_none() {
        return false;
    }
    if runtime_kind == RuntimeKind::CursorCloud
        && let Some(val) = parse_cursor_status_json(&output.stdout)
    {
        if let Some(status) = val.get("status").and_then(Value::as_str)
            && contains_negated_auth_phrase(status)
        {
            return true;
        }
        for key in ["isAuthenticated", "loggedIn", "logged_in", "authenticated"] {
            if val.get(key).and_then(Value::as_bool) == Some(false) {
                return true;
            }
        }
        return false;
    }
    let combined = format!("{}\n{}", output.stdout, output.stderr);
    let clean = strip_ansi_codes(&combined);
    contains_negated_auth_phrase(&clean)
}

/// Extracts a safe, non-secret account/auth hint from a successful status CLI output.
pub fn extract_account_hint(
    runtime_kind: RuntimeKind,
    output: &CliCommandOutput,
) -> Option<String> {
    if !is_cli_authenticated(runtime_kind, output) {
        return None;
    }
    let redactor = Redactor::new();

    if runtime_kind == RuntimeKind::CursorCloud
        && let Some(val) = parse_cursor_status_json(&output.stdout)
    {
        let user_info = val.get("userInfo");
        let candidates = [
            val.get("email"),
            user_info.and_then(|u| u.get("email")),
            val.get("username"),
            user_info.and_then(|u| u.get("username")),
            val.get("user"),
            val.get("account"),
            user_info.and_then(|u| u.get("name")),
        ];
        for candidate in candidates.into_iter().flatten() {
            if let Some(s) = candidate.as_str().map(str::trim)
                && !s.is_empty()
            {
                let safe = redactor
                    .redact_str(s)
                    .redacted_str()
                    .unwrap_or("")
                    .chars()
                    .take(120)
                    .collect::<String>();
                if !safe.is_empty() {
                    return Some(safe);
                }
            }
        }
        // Valid Cursor JSON without an explicit email/account field — never fall through to raw JSON.
        return None;
    }

    let combined = format!("{}\n{}", output.stdout, output.stderr);
    let clean = strip_ansi_codes(&combined);
    for line in clean.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || contains_negated_auth_phrase(trimmed) {
            continue;
        }
        let lower = trimmed.to_ascii_lowercase();
        if lower.contains("logged in")
            || lower.contains("signed in")
            || lower.contains("authenticated")
            || trimmed.contains('@')
        {
            let safe = redactor
                .redact_str(trimmed)
                .redacted_str()
                .unwrap_or("")
                .chars()
                .take(120)
                .collect::<String>();
            if !safe.is_empty() {
                return Some(safe);
            }
        }
    }
    None
}
