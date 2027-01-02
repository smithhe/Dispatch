//! Ephemeral sandbox directories, environment allowlists, and isolated-home validation.

use std::path::{Path, PathBuf};

use rand::RngCore as _;

use super::types::{WritingHarnessError, redact_error_message};

/// Minimal baseline non-secret environment variables inherited by the local ACP writing
/// subprocess after `Command::env_clear()`.
///
/// Notice `HOME` and `XDG_*` are intentionally EXCLUDED by default so prompt-injected ACP agents
/// cannot inspect operator dotfiles or cached credentials unless `inherit_user_home` is explicitly
/// enabled.
pub(super) const SAFE_INHERITED_ENV_ALLOWLIST: &[&str] = &["PATH", "LANG", "LC_ALL", "TERM"];

/// Additional user-home environment variables inherited ONLY when `config.inherit_user_home` is
/// explicitly enabled by the operator.
pub(super) const OPT_IN_USER_HOME_ENV_ALLOWLIST: &[&str] = &[
    "HOME",
    "USER",
    "XDG_CONFIG_HOME",
    "XDG_CACHE_HOME",
    "XDG_RUNTIME_DIR",
];

/// Environment key exact names blocked from `extra_env_allowlist` so sandbox directories and
/// host home variables cannot be overridden by extra allowlist entries.
const FORBIDDEN_EXTRA_ENV_EXACT: &[&str] = &["HOME", "TMPDIR", "USER"];

/// Environment key prefixes blocked from `extra_env_allowlist` (sandbox XDG directories and
/// dynamic linker hijacking variables).
const FORBIDDEN_EXTRA_ENV_PREFIXES: &[&str] = &["XDG_", "LD_", "DYLD_"];

/// Environment key substrings that are ALWAYS blocked from inheritance into the writing harness.
const FORBIDDEN_ENV_SUBSTRINGS: &[&str] = &[
    "TOKEN",
    "SECRET",
    "KEY",
    "PASS",
    "CREDENTIAL",
    "AUTH",
    "COOKIE",
    "DATABASE_URL",
    "LINEAR_",
    "GITHUB_",
    "OIDC_",
    "OBJECT_STORE_",
    "DISPATCH_WORKER_",
];

pub(super) fn generate_random_hex_nonce() -> String {
    let mut bytes = [0u8; 16];
    rand::rng().fill_bytes(&mut bytes);
    let mut hex = String::with_capacity(32);
    for byte in bytes {
        use std::fmt::Write as _;
        let _ = write!(hex, "{byte:02x}");
    }
    hex
}

pub(super) fn is_env_key_allowed(key: &str) -> bool {
    let upper = key.trim().to_ascii_uppercase();
    if upper.is_empty() || upper.contains('=') {
        return false;
    }
    if FORBIDDEN_EXTRA_ENV_EXACT
        .iter()
        .any(|exact| upper == *exact)
    {
        return false;
    }
    if FORBIDDEN_EXTRA_ENV_PREFIXES
        .iter()
        .any(|prefix| upper.starts_with(prefix))
    {
        return false;
    }
    !FORBIDDEN_ENV_SUBSTRINGS
        .iter()
        .any(|forbidden| upper.contains(forbidden))
}

/// Ephemeral `0700` sandbox directory created per ACP writing stage execution and removed
/// automatically on drop.
pub(super) struct IsolatedSandboxDir {
    root: PathBuf,
    pub(super) cwd: PathBuf,
    pub(super) home: PathBuf,
    pub(super) xdg_config: PathBuf,
    pub(super) xdg_cache: PathBuf,
    pub(super) tmp: PathBuf,
}

impl IsolatedSandboxDir {
    pub(super) fn create() -> Result<Self, WritingHarnessError> {
        // Normalize `std::env::temp_dir()` to an absolute path so a relative `TMPDIR` never
        // produces a relative `cwd` for ACP `session/new`.
        let base_tmp = resolve_explicit_cwd(&std::env::temp_dir())?;
        let nonce = generate_random_hex_nonce();
        let root = base_tmp.join(format!("dispatch-writing-{nonce}"));
        create_restricted_dir(&root)?;

        let cwd = root.join("work");
        let home = root.join("home");
        let xdg_config = root.join("xdg-config");
        let xdg_cache = root.join("xdg-cache");
        let tmp = root.join("tmp");

        for dir in [&cwd, &home, &xdg_config, &xdg_cache, &tmp] {
            if let Err(err) = create_restricted_dir(dir) {
                let _ = std::fs::remove_dir_all(&root);
                return Err(err);
            }
        }

        Ok(Self {
            root,
            cwd,
            home,
            xdg_config,
            xdg_cache,
            tmp,
        })
    }
}

impl Drop for IsolatedSandboxDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

fn create_restricted_dir(path: &Path) -> Result<(), WritingHarnessError> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt as _;
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(path)
            .map_err(|err| WritingHarnessError::Transport {
                message: format!("failed to establish isolated 0700 ACP sandbox directory: {err}"),
                retryable: false,
            })
    }
    #[cfg(not(unix))]
    {
        std::fs::DirBuilder::new()
            .create(path)
            .map_err(|err| WritingHarnessError::Transport {
                message: format!("failed to establish isolated ACP sandbox directory: {err}"),
                retryable: false,
            })
    }
}

pub(super) fn resolve_explicit_cwd(path: &Path) -> Result<PathBuf, WritingHarnessError> {
    if path.is_absolute() {
        Ok(path.to_path_buf())
    } else {
        Ok(std::env::current_dir()
            .map_err(|err| WritingHarnessError::Transport {
                message: format!("failed resolving relative ACP cwd: {err}"),
                retryable: false,
            })?
            .join(path))
    }
}

pub(super) fn is_unsuitable_isolated_home_path(path: &Path) -> bool {
    if path.parent().is_none() {
        return true;
    }
    #[cfg(unix)]
    if matches!(
        path.to_str(),
        Some(
            "/" | "/tmp"
                | "/private/tmp"
                | "/var"
                | "/var/tmp"
                | "/private/var/tmp"
                | "/dev"
                | "/dev/shm"
                | "/etc"
                | "/usr"
                | "/home"
                | "/Users"
                | "/run"
                | "/bin"
                | "/sbin"
                | "/lib"
                | "/lib64"
                | "/opt"
                | "/proc"
                | "/sys"
                | "/root"
        )
    ) {
        return true;
    }
    let env_tmp = std::env::temp_dir();
    if path == env_tmp {
        return true;
    }
    if let Ok(canon_tmp) = std::fs::canonicalize(&env_tmp)
        && path == canon_tmp
    {
        return true;
    }
    if let Some(host_home) = std::env::var_os("HOME").map(PathBuf::from) {
        if path == host_home {
            return true;
        }
        if let Ok(canon_home) = std::fs::canonicalize(&host_home)
            && path == canon_home
        {
            return true;
        }
    }
    false
}

/// Validates an explicit `isolated_home_dir` without creating or chmodding any path on disk.
/// Returns `(abs_home, already_exists)`.
pub(super) fn validate_isolated_home_dir_before_mutation(
    isolated_home: &Path,
) -> Result<(PathBuf, bool), WritingHarnessError> {
    let raw = isolated_home.to_string_lossy();
    if raw.trim().is_empty()
        || raw.bytes().any(|b| b.is_ascii_control())
        || isolated_home
            .components()
            .any(|c| matches!(c, std::path::Component::ParentDir))
    {
        return Err(WritingHarnessError::Transport {
            message: "ACP isolated_home_dir must be non-empty without `..` or control chars"
                .to_string(),
            retryable: false,
        });
    }

    // Normalize away trailing `/` and `.` segments before suitability checks and `lstat`
    // (`symlink_metadata`) so POSIX path resolution cannot follow a symlinked directory via
    // `/path/link/` or `/path/link/.`.
    let abs_home: PathBuf = resolve_explicit_cwd(isolated_home)?.components().collect();
    if is_unsuitable_isolated_home_path(&abs_home) {
        return Err(WritingHarnessError::Transport {
            message: redact_error_message(&format!(
                "ACP isolated_home_dir `{}` must not be a filesystem root, shared system directory, or host HOME",
                abs_home.display()
            )),
            retryable: false,
        });
    }

    let already_exists = match std::fs::symlink_metadata(&abs_home) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                return Err(WritingHarnessError::Transport {
                    message: redact_error_message(&format!(
                        "refusing to use symlinked ACP isolated_home_dir `{}`",
                        abs_home.display()
                    )),
                    retryable: false,
                });
            }
            if !meta.is_dir() {
                return Err(WritingHarnessError::Transport {
                    message: redact_error_message(&format!(
                        "ACP isolated_home_dir `{}` exists and is not a directory",
                        abs_home.display()
                    )),
                    retryable: false,
                });
            }
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt as _;
                if meta.permissions().mode() & 0o1000 != 0 {
                    return Err(WritingHarnessError::Transport {
                        message: redact_error_message(&format!(
                            "refusing to use sticky-bit shared directory `{}` as ACP isolated_home_dir",
                            abs_home.display()
                        )),
                        retryable: false,
                    });
                }
            }
            let canon =
                std::fs::canonicalize(&abs_home).map_err(|err| WritingHarnessError::Transport {
                    message: redact_error_message(&format!(
                        "failed canonicalizing ACP isolated_home_dir `{}`: {err}",
                        abs_home.display()
                    )),
                    retryable: false,
                })?;
            if is_unsuitable_isolated_home_path(&canon) {
                return Err(WritingHarnessError::Transport {
                    message: redact_error_message(&format!(
                        "ACP isolated_home_dir `{}` resolves to an unsuitable system directory",
                        abs_home.display()
                    )),
                    retryable: false,
                });
            }
            for child_name in ["config", "cache"] {
                let child = abs_home.join(child_name);
                match std::fs::symlink_metadata(&child) {
                    Ok(child_meta) => {
                        if child_meta.file_type().is_symlink() || !child_meta.is_dir() {
                            return Err(WritingHarnessError::Transport {
                                message: redact_error_message(&format!(
                                    "ACP isolated subdirectory `{}` must be a real directory",
                                    child.display()
                                )),
                                retryable: false,
                            });
                        }
                    }
                    Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                    Err(err) => {
                        return Err(WritingHarnessError::Transport {
                            message: redact_error_message(&format!(
                                "failed inspecting ACP isolated subdirectory `{}`: {err}",
                                child.display()
                            )),
                            retryable: false,
                        });
                    }
                }
            }
            true
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => false,
        Err(err) => {
            return Err(WritingHarnessError::Transport {
                message: redact_error_message(&format!(
                    "failed inspecting ACP isolated_home_dir `{}`: {err}",
                    abs_home.display()
                )),
                retryable: false,
            });
        }
    };

    Ok((abs_home, already_exists))
}
