//! Binary allowlist, confined directory, and SSRF endpoint URL validation for runtime providers.

use std::net::{IpAddr, SocketAddr};
use std::path::{Component, Path, PathBuf};

use dispatch_core::{OrgId, RuntimeKind};
use url::{Host, Url};

use crate::runtime::{
    is_forbidden_always_ip, is_local_or_private_ip, is_loopback_ip, validate_http_endpoint_url,
    validate_ws_endpoint_url,
};

use super::super::OwnerError;

/// Validates a harness `binary_path` against the official executable allowlist, parent-directory
/// traversal rules, host `PATH` residency, and canonical symlink basename checks.
///
/// Reused by `ProviderSetupService`, `HostService` (Local Host), and `dispatch-host`.
pub fn validate_official_binary_path(
    runtime_kind: RuntimeKind,
    trimmed: &str,
    allow_custom_binaries: bool,
) -> Result<(), &'static str> {
    if trimmed.is_empty() || trimmed.len() > 512 || trimmed.bytes().any(|b| b.is_ascii_control()) {
        return Err("invalid binary_path");
    }
    let path = Path::new(trimmed);
    if path.components().any(|c| matches!(c, Component::ParentDir)) {
        return Err("binary_path must not contain parent directory traversal");
    }
    if allow_custom_binaries {
        return Ok(());
    }
    let allowed_names = allowed_binary_names_for(runtime_kind);
    let Some(file_name) = path.file_name().and_then(|n| n.to_str()) else {
        return Err("invalid binary_path");
    };
    if !allowed_names.contains(&file_name) {
        return Err("binary_path is not an allowlisted executable for this runtime provider");
    }
    let is_bare = path.components().count() == 1
        && matches!(path.components().next(), Some(Component::Normal(_)));
    if !is_bare {
        if !path.is_absolute() {
            return Err(
                "binary_path must be an allowlisted executable name or a PATH-resident executable",
            );
        }
        let Some(parent) = path.parent() else {
            return Err("invalid binary_path");
        };
        if !is_dir_on_server_path(parent) {
            return Err("binary_path absolute paths must reside in a directory on PATH");
        }
    }
    let resolved_target: Option<PathBuf> = if is_bare {
        resolve_bare_binary_on_path(file_name)
    } else if std::fs::symlink_metadata(path).is_ok() {
        Some(path.to_path_buf())
    } else {
        None
    };
    if let Some(target) = resolved_target {
        let Ok(canonical) = std::fs::canonicalize(&target) else {
            return Err("binary_path could not be resolved safely");
        };
        let Some(canon_name) = canonical.file_name().and_then(|n| n.to_str()) else {
            return Err("binary_path could not be resolved safely");
        };
        let allowed_canonical = allowed_canonical_binary_names_for(runtime_kind);
        if !allowed_canonical.contains(&canon_name) {
            return Err("binary_path resolves to a non-allowlisted executable");
        }
    }
    Ok(())
}

/// Validates a remote-host `binary_path` saved on `dispatch-server`: when `allow_custom_binaries`
/// is `false`, restricts to bare allowlisted executable names (no path separators) so remote
/// filesystem paths are never accepted from the control plane.
pub fn validate_remote_binary_path(
    runtime_kind: RuntimeKind,
    trimmed: &str,
    allow_custom_binaries: bool,
) -> Result<(), &'static str> {
    if trimmed.is_empty() || trimmed.len() > 512 || trimmed.bytes().any(|b| b.is_ascii_control()) {
        return Err("invalid binary_path");
    }
    let path = Path::new(trimmed);
    if path.components().any(|c| matches!(c, Component::ParentDir)) {
        return Err("binary_path must not contain parent directory traversal");
    }
    if allow_custom_binaries {
        return Ok(());
    }
    let is_bare = path.components().count() == 1
        && matches!(path.components().next(), Some(Component::Normal(_)))
        && !trimmed.contains('/')
        && !trimmed.contains('\\');
    if !is_bare {
        return Err("remote host binary_path must be a bare allowlisted executable name");
    }
    let allowed_names = allowed_binary_names_for(runtime_kind);
    if !allowed_names.contains(&trimmed) {
        return Err("binary_path is not an allowlisted executable for this runtime provider");
    }
    Ok(())
}

pub(crate) async fn validate_cursor_api_base_url_for_policy(
    raw: &str,
    allow_insecure_local_urls: bool,
    allowed_cursor_api_hosts: &[String],
    require_dns_resolution: bool,
) -> Result<Vec<SocketAddr>, OwnerError> {
    // Always run clean endpoint validation first so `?query`, `:0`, backslashes, credentials,
    // fragments, and control chars are rejected consistently in BOTH strict and local modes.
    let parsed = validate_http_endpoint_url("api_base_url", raw).map_err(|_| {
        OwnerError::BadRequest(
            "invalid api_base_url (must be a clean https:// URL without query, fragment, credentials, or port 0)",
        )
    })?;
    let Some(host_str) = parsed.host_str() else {
        return Err(OwnerError::BadRequest("api_base_url must include a host"));
    };
    let host_lower = host_str.trim_end_matches('.').to_ascii_lowercase();

    if !allow_insecure_local_urls {
        if parsed.scheme() != "https" {
            return Err(OwnerError::BadRequest("api_base_url must use https://"));
        }
        if is_local_domain_name(&host_lower) {
            return Err(OwnerError::BadRequest(
                "api_base_url must not target local or internal hostnames",
            ));
        }
        let host_allowed = host_lower == "api.cursor.com"
            || host_lower.ends_with(".cursor.com")
            || allowed_cursor_api_hosts
                .iter()
                .any(|allowed| allowed == &host_lower);
        if !host_allowed {
            return Err(OwnerError::BadRequest(
                "api_base_url host is not in the Cursor Cloud API allowlist",
            ));
        }
    }

    let port = parsed
        .port_or_known_default()
        .ok_or(OwnerError::BadRequest(
            "api_base_url has an unsupported scheme",
        ))?;

    let validated_addrs = match parsed.host() {
        Some(Host::Ipv4(v4)) => {
            check_api_ip(IpAddr::V4(v4), allow_insecure_local_urls)?;
            vec![SocketAddr::new(IpAddr::V4(v4), port)]
        }
        Some(Host::Ipv6(v6)) => {
            check_api_ip(IpAddr::V6(v6), allow_insecure_local_urls)?;
            vec![SocketAddr::new(IpAddr::V6(v6), port)]
        }
        Some(Host::Domain(domain)) => match tokio::net::lookup_host((domain, port)).await {
            Ok(addrs) => {
                let mut collected = Vec::new();
                for addr in addrs {
                    check_api_ip(addr.ip(), allow_insecure_local_urls)?;
                    collected.push(addr);
                }
                if require_dns_resolution && collected.is_empty() {
                    return Err(OwnerError::BadRequest(
                        "api_base_url host did not resolve to any IP address",
                    ));
                }
                collected
            }
            Err(_) if require_dns_resolution => {
                return Err(OwnerError::BadRequest(
                    "api_base_url host failed DNS resolution",
                ));
            }
            Err(_) => Vec::new(),
        },
        None => return Err(OwnerError::BadRequest("api_base_url must include a host")),
    };

    Ok(validated_addrs)
}

pub(crate) async fn validate_codex_ws_url_for_policy(
    raw: &str,
    allow_local_external_ws: bool,
    allowed_codex_ws_hosts: &[String],
    managed_ports: &[u16],
    require_dns_resolution: bool,
) -> Result<Vec<SocketAddr>, OwnerError> {
    let parsed = validate_ws_endpoint_url("ws_url", raw)
        .map_err(|_| OwnerError::BadRequest("invalid ws_url (must be wss:// or loopback ws://)"))?;
    let Some(host_str) = parsed.host_str() else {
        return Err(OwnerError::BadRequest("ws_url must include a host"));
    };
    let host_lower = host_str.trim_end_matches('.').to_ascii_lowercase();
    let port = parsed
        .port_or_known_default()
        .ok_or(OwnerError::BadRequest("ws_url has an unsupported scheme"))?;

    if !allow_local_external_ws && is_local_domain_name(&host_lower) {
        return Err(OwnerError::BadRequest(
            "local or loopback external_ws URLs are disabled by server policy",
        ));
    }

    if host_lower == "localhost" && managed_ports.contains(&port) {
        return Err(OwnerError::BadRequest(
            "external_ws URL cannot target an active Dispatch-managed local Codex port",
        ));
    }

    let host_allowlisted = allowed_codex_ws_hosts
        .iter()
        .any(|allowed| allowed == &host_lower);

    let validated_addrs = match parsed.host() {
        Some(Host::Ipv4(v4)) => {
            check_ws_ip(IpAddr::V4(v4), port, allow_local_external_ws, managed_ports)?;
            vec![SocketAddr::new(IpAddr::V4(v4), port)]
        }
        Some(Host::Ipv6(v6)) => {
            check_ws_ip(IpAddr::V6(v6), port, allow_local_external_ws, managed_ports)?;
            vec![SocketAddr::new(IpAddr::V6(v6), port)]
        }
        Some(Host::Domain(domain)) => match tokio::net::lookup_host((domain, port)).await {
            Ok(addrs) => {
                let mut collected = Vec::new();
                for addr in addrs {
                    check_ws_ip(addr.ip(), port, allow_local_external_ws, managed_ports)?;
                    collected.push(addr);
                }
                if collected.is_empty() && (require_dns_resolution || !host_allowlisted) {
                    return Err(OwnerError::BadRequest(
                        "ws_url host did not resolve to any IP address",
                    ));
                }
                collected
            }
            Err(_) => {
                // Fail closed on NXDOMAIN / DNS lookup failure unless explicitly allowlisted
                // via DISPATCH_ALLOWED_CODEX_WS_HOSTS during non-probing config save.
                if require_dns_resolution || !host_allowlisted {
                    return Err(OwnerError::BadRequest("ws_url host failed DNS resolution"));
                }
                Vec::new()
            }
        },
        None => return Err(OwnerError::BadRequest("ws_url must include a host")),
    };

    Ok(validated_addrs)
}

pub(super) fn validate_org_id_path_segment(org_id: &OrgId) -> Result<(), OwnerError> {
    let raw = org_id.as_str();
    if raw.is_empty()
        || raw.contains('/')
        || raw.contains('\\')
        || raw.contains("..")
        || raw.starts_with('-')
        || raw.bytes().any(|b| b.is_ascii_control())
    {
        return Err(OwnerError::BadRequest(
            "invalid organization identifier for isolated provider storage",
        ));
    }
    Ok(())
}

/// Canonicalizes `path` by resolving the longest existing ancestor on disk and appending the
/// remaining normal path segments.
///
/// Mirrors [`ensure_persistent_restricted_dir_under`](crate::runtime::ensure_persistent_restricted_dir_under):
/// - Allows live directory symlinks strictly *above* `confined_base` (e.g. macOS `/tmp -> /private/tmp`,
///   `/var -> /private/var`, or symlinked data mounts).
/// - Rejects dangling symlinks anywhere along the path and rejects any symlink at or beneath
///   `confined_base` (and rejects `path` itself being a symlink when `confined_base` is `None`).
fn canonicalize_with_nonexistent_tail(
    path: &Path,
    confined_base: Option<(&Path, &Path)>,
) -> Result<PathBuf, OwnerError> {
    let mut existing = path.to_path_buf();
    let mut tail: Vec<std::ffi::OsString> = Vec::new();
    loop {
        match std::fs::symlink_metadata(&existing) {
            Ok(meta) => {
                if meta.file_type().is_symlink() {
                    // Reject dangling symlinks and non-directory symlinks unconditionally.
                    let Ok(target_meta) = std::fs::metadata(&existing) else {
                        return Err(OwnerError::BadRequest(
                            "app_data_dir must not contain symbolic links",
                        ));
                    };
                    if !target_meta.is_dir() || tail.is_empty() {
                        return Err(OwnerError::BadRequest(
                            "app_data_dir must not contain symbolic links",
                        ));
                    }
                    // Only permit live directory symlinks strictly *above* the confined base
                    // directory (OS/mount ancestors), never at or inside `confined_base`.
                    if let Some((raw_base, canon_base)) = confined_base {
                        if existing.starts_with(raw_base) || existing.starts_with(canon_base) {
                            return Err(OwnerError::BadRequest(
                                "app_data_dir must not contain symbolic links",
                            ));
                        }
                        let Ok(canon_existing) = std::fs::canonicalize(&existing) else {
                            return Err(OwnerError::BadRequest(
                                "app_data_dir must not contain symbolic links",
                            ));
                        };
                        if !canon_base.starts_with(&canon_existing) || canon_existing == canon_base
                        {
                            return Err(OwnerError::BadRequest(
                                "app_data_dir must not contain symbolic links",
                            ));
                        }
                    }
                }
                break;
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                let Some(name) = existing.file_name() else {
                    return Err(OwnerError::BadRequest("app_data_dir could not be resolved"));
                };
                tail.push(name.to_os_string());
                let Some(parent) = existing.parent() else {
                    return Err(OwnerError::BadRequest("app_data_dir could not be resolved"));
                };
                existing = parent.to_path_buf();
            }
            Err(_) => {
                return Err(OwnerError::BadRequest("app_data_dir could not be resolved"));
            }
        }
    }
    let mut resolved = std::fs::canonicalize(&existing)
        .map_err(|_| OwnerError::BadRequest("app_data_dir could not be resolved"))?;
    for seg in tail.into_iter().rev() {
        resolved.push(seg);
    }
    Ok(resolved)
}

pub(super) fn validate_confined_app_data_dir(
    data_dir: &Path,
    base_dir: &Path,
    raw: &str,
) -> Result<PathBuf, OwnerError> {
    if raw.is_empty()
        || raw.len() > 512
        || raw.starts_with('-')
        || raw.bytes().any(|b| b.is_ascii_control())
    {
        return Err(OwnerError::BadRequest("invalid app_data_dir"));
    }
    let candidate = PathBuf::from(raw);
    if !candidate.is_absolute()
        || candidate
            .components()
            .any(|c| matches!(c, Component::ParentDir))
    {
        return Err(OwnerError::BadRequest(
            "app_data_dir must be an absolute path inside the organization's isolated provider directory",
        ));
    }
    // Resolve `data_dir` allowing live OS/mount symlink ancestors strictly above `data_dir`, then
    // reject any symlink from `data_dir` itself all the way down through `providers/<org>/<runtime>`
    // to `candidate`.
    let canon_data_dir = canonicalize_with_nonexistent_tail(data_dir, None)?;
    let canon_base =
        canonicalize_with_nonexistent_tail(base_dir, Some((data_dir, &canon_data_dir)))?;
    let canon_candidate =
        canonicalize_with_nonexistent_tail(&candidate, Some((data_dir, &canon_data_dir)))?;
    if !canon_base.starts_with(&canon_data_dir) || !canon_candidate.starts_with(&canon_base) {
        return Err(OwnerError::BadRequest(
            "app_data_dir must reside strictly inside the organization's isolated provider directory",
        ));
    }
    // Walk both `base_dir` and `candidate` component-by-component: once we reach `data_dir` /
    // `canon_data_dir`, reject any symlink at `data_dir`, `providers`, `<org_id>`, `<runtime>`, or
    // any intermediate/leaf component beneath them (even if the symlink target lies inside
    // `canon_base`, and even if `candidate` entered via an OS/mount symlink ancestor strictly
    // above `data_dir`).
    for target in [base_dir, candidate.as_path()] {
        let mut walk = PathBuf::new();
        let mut inside_root = false;
        for comp in target.components() {
            walk.push(comp.as_os_str());
            if inside_root {
                if let Ok(meta) = std::fs::symlink_metadata(&walk)
                    && meta.file_type().is_symlink()
                {
                    return Err(OwnerError::BadRequest(
                        "app_data_dir must not contain symbolic links",
                    ));
                }
            } else if walk == data_dir
                || walk == canon_data_dir
                || std::fs::canonicalize(&walk)
                    .ok()
                    .is_some_and(|canon_w| canon_w.starts_with(&canon_data_dir))
            {
                if let Ok(meta) = std::fs::symlink_metadata(&walk)
                    && meta.file_type().is_symlink()
                {
                    return Err(OwnerError::BadRequest(
                        "app_data_dir must not contain symbolic links",
                    ));
                }
                inside_root = true;
            }
        }
    }
    Ok(canon_candidate)
}

fn is_executable_file_path(path: &Path) -> bool {
    let Ok(meta) = std::fs::metadata(path) else {
        return false;
    };
    if !meta.is_file() {
        return false;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        meta.permissions().mode() & 0o111 != 0
    }
    #[cfg(not(unix))]
    {
        true
    }
}

fn resolve_bare_binary_on_path(name: &str) -> Option<PathBuf> {
    let path_env = std::env::var_os("PATH")?;
    resolve_bare_binary_in_path_list(name, &path_env)
}

pub(super) fn resolve_bare_binary_in_path_list(
    name: &str,
    path_env: &std::ffi::OsStr,
) -> Option<PathBuf> {
    for dir in std::env::split_paths(path_env) {
        if dir.as_os_str().is_empty() || !dir.is_absolute() {
            continue;
        }
        let candidate = dir.join(name);
        if is_executable_file_path(&candidate) {
            return Some(candidate);
        }
    }
    None
}

fn allowed_binary_names_for(runtime_kind: RuntimeKind) -> &'static [&'static str] {
    match runtime_kind {
        RuntimeKind::Codex => &["codex"],
        RuntimeKind::Antigravity => &["agy"],
        RuntimeKind::CursorCloud => &["cursor-agent", "agent"],
    }
}

fn allowed_canonical_binary_names_for(runtime_kind: RuntimeKind) -> &'static [&'static str] {
    match runtime_kind {
        RuntimeKind::Codex => &["codex", "codex.js"],
        RuntimeKind::Antigravity => &["agy"],
        RuntimeKind::CursorCloud => &["cursor-agent", "agent"],
    }
}

fn is_dir_on_server_path(parent: &Path) -> bool {
    let Some(path_env) = std::env::var_os("PATH") else {
        return false;
    };
    let canon_parent = std::fs::canonicalize(parent).ok();
    for dir in std::env::split_paths(&path_env) {
        if dir.as_os_str().is_empty() || !dir.is_absolute() {
            continue;
        }
        if dir == parent {
            return true;
        }
        if let (Some(cp), Ok(cd)) = (&canon_parent, std::fs::canonicalize(&dir))
            && cp == &cd
        {
            return true;
        }
    }
    false
}

pub(super) fn endpoint_origin(raw: Option<&str>) -> Option<(String, String, u16)> {
    let url = Url::parse(raw?.trim()).ok()?;
    let host = url.host_str()?.trim_end_matches('.').to_ascii_lowercase();
    let port = url.port_or_known_default()?;
    Some((url.scheme().to_ascii_lowercase(), host, port))
}

fn is_local_domain_name(lower_host: &str) -> bool {
    lower_host == "localhost"
        || lower_host.ends_with(".localhost")
        || lower_host.ends_with(".local")
        || lower_host.ends_with(".internal")
}

fn check_api_ip(ip: IpAddr, allow_insecure_local_urls: bool) -> Result<(), OwnerError> {
    if is_forbidden_always_ip(ip) {
        return Err(OwnerError::BadRequest(
            "api_base_url must not resolve to link-local, metadata, or unroutable IP addresses",
        ));
    }
    if !allow_insecure_local_urls && is_local_or_private_ip(ip) {
        return Err(OwnerError::BadRequest(
            "api_base_url must not resolve to loopback or private network addresses",
        ));
    }
    Ok(())
}

fn check_ws_ip(
    ip: IpAddr,
    port: u16,
    allow_local_external_ws: bool,
    managed_ports: &[u16],
) -> Result<(), OwnerError> {
    if is_forbidden_always_ip(ip) {
        return Err(OwnerError::BadRequest(
            "ws_url must not resolve to link-local, metadata, or unroutable IP addresses",
        ));
    }
    if is_loopback_ip(ip) && managed_ports.contains(&port) {
        return Err(OwnerError::BadRequest(
            "external_ws URL cannot target an active Dispatch-managed local Codex port",
        ));
    }
    if !allow_local_external_ws && is_local_or_private_ip(ip) {
        return Err(OwnerError::BadRequest(
            "local or private external_ws URLs are disabled by server policy",
        ));
    }
    Ok(())
}
