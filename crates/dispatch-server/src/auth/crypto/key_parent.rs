//! Parent-directory validation, ancestor symlink checks, and restricted creation for key files.

use super::error::CryptoError;

fn normalize_key_parent_dir(parent: &std::path::Path) -> std::path::PathBuf {
    let normalized: std::path::PathBuf = parent.components().collect();
    if normalized.as_os_str().is_empty() {
        std::path::PathBuf::from(".")
    } else {
        normalized
    }
}

#[cfg(unix)]
pub(super) fn is_trusted_parent_uid(parent_uid: u32, expected_euid: u32) -> bool {
    parent_uid == expected_euid || parent_uid == 0
}

#[cfg(unix)]
pub(super) fn is_allowed_intermediate_symlink_uid(symlink_uid: u32) -> bool {
    symlink_uid == 0
}

#[cfg(unix)]
pub(super) fn validate_key_parent_metadata(
    key_path: &std::path::Path,
    parent_meta: &std::fs::Metadata,
    expected_euid: u32,
) -> Result<(), CryptoError> {
    use std::os::unix::fs::{MetadataExt as _, PermissionsExt as _};

    if parent_meta.file_type().is_symlink() {
        return Err(CryptoError::InvalidKeyFile {
            path: key_path.to_path_buf(),
            reason: "key file parent directory must not be a symlink",
        });
    }
    if !parent_meta.is_dir() {
        return Err(CryptoError::InvalidKeyFile {
            path: key_path.to_path_buf(),
            reason: "key file parent must be a directory",
        });
    }
    if !is_trusted_parent_uid(parent_meta.uid(), expected_euid) {
        return Err(CryptoError::InvalidKeyFile {
            path: key_path.to_path_buf(),
            reason: "key file parent directory must be owned by the current effective user or root",
        });
    }
    let parent_mode = parent_meta.permissions().mode();
    let is_sticky = (parent_mode & 0o1000) != 0;
    let is_group_or_world_writable = (parent_mode & 0o022) != 0;
    if is_group_or_world_writable && !is_sticky {
        return Err(CryptoError::InvalidKeyFile {
            path: key_path.to_path_buf(),
            reason: "key file parent directory must not be group- or world-writable without the sticky bit",
        });
    }
    Ok(())
}

#[cfg(unix)]
pub(super) fn validate_key_parent_dir_on_load(
    key_path: &std::path::Path,
    expected_euid: u32,
) -> Result<(), CryptoError> {
    let parent = match key_path.parent() {
        Some(p) if !p.as_os_str().is_empty() => normalize_key_parent_dir(p),
        _ => std::path::PathBuf::from("."),
    };
    let parent = walk_key_parent_ancestors(key_path, &parent, expected_euid, false)?;
    let parent_meta =
        std::fs::symlink_metadata(&parent).map_err(|_| CryptoError::KeyPersistenceFailed)?;
    validate_key_parent_metadata(key_path, &parent_meta, expected_euid)
}

#[cfg(unix)]
pub(super) fn is_shared_system_dir(path: &std::path::Path, meta: &std::fs::Metadata) -> bool {
    use std::os::unix::fs::PermissionsExt as _;

    // Sticky-bit directories (for example `/tmp`, `/var/tmp`, `/dev/shm`) are shared.
    if meta.permissions().mode() & 0o1000 != 0 {
        return true;
    }

    let is_known_shared = |p: &std::path::Path| -> bool {
        p.parent().is_none()
            || matches!(
                p.to_str(),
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
                )
            )
    };

    if is_known_shared(path) {
        return true;
    }

    let env_tmp = std::env::temp_dir();
    if path == env_tmp {
        return true;
    }
    if let Ok(canon) = std::fs::canonicalize(path) {
        if is_known_shared(&canon) {
            return true;
        }
        if let Ok(canon_tmp) = std::fs::canonicalize(&env_tmp)
            && canon == canon_tmp
        {
            return true;
        }
    }
    false
}

#[cfg(unix)]
fn open_key_parent_dir_nofollow(
    key_path: &std::path::Path,
    parent: &std::path::Path,
) -> Result<Option<std::fs::File>, CryptoError> {
    use std::os::unix::fs::OpenOptionsExt as _;

    match std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_DIRECTORY)
        .open(parent)
    {
        Ok(file) => Ok(Some(file)),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(err) if err.raw_os_error() == Some(libc::ELOOP) => Err(CryptoError::InvalidKeyFile {
            path: key_path.to_path_buf(),
            reason: "key file parent directory must not be a symlink",
        }),
        Err(err) if err.raw_os_error() == Some(libc::ENOTDIR) => {
            match std::fs::symlink_metadata(parent) {
                Ok(meta) if meta.file_type().is_symlink() => Err(CryptoError::InvalidKeyFile {
                    path: key_path.to_path_buf(),
                    reason: "key file parent directory must not be a symlink",
                }),
                Ok(meta) if !meta.is_dir() => Err(CryptoError::InvalidKeyFile {
                    path: key_path.to_path_buf(),
                    reason: "key file parent must be a directory",
                }),
                _ => Err(CryptoError::KeyPersistenceFailed),
            }
        }
        Err(_) => Err(CryptoError::KeyPersistenceFailed),
    }
}

#[cfg(unix)]
pub(super) fn create_key_parent_component(
    key_path: &std::path::Path,
    dir: &std::path::Path,
    expected_euid: u32,
) -> Result<(), CryptoError> {
    use std::os::unix::fs::DirBuilderExt as _;

    match std::fs::DirBuilder::new().mode(0o700).create(dir) {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => {
            let meta =
                std::fs::symlink_metadata(dir).map_err(|_| CryptoError::KeyPersistenceFailed)?;
            validate_key_parent_metadata(key_path, &meta, expected_euid)
        }
        Err(_) => Err(CryptoError::KeyPersistenceFailed),
    }
}

#[cfg(unix)]
fn walk_key_parent_ancestors(
    key_path: &std::path::Path,
    parent: &std::path::Path,
    expected_euid: u32,
    create_missing: bool,
) -> Result<std::path::PathBuf, CryptoError> {
    use std::os::unix::fs::MetadataExt as _;
    use std::path::{Component, Path, PathBuf};

    const MAX_SYMLINKS: usize = 40;

    // Reject traversal before creating anything, including when `..` is the leaf.
    let check_components = |path: &Path| {
        if path.components().any(|c| c == Component::ParentDir) {
            return Err(CryptoError::InvalidKeyFile {
                path: key_path.to_path_buf(),
                reason: "key file parent directory must not contain `..`",
            });
        }
        Ok(())
    };
    check_components(parent)?;

    // The caller checks the leaf separately and never follows a symlink there.
    let mut components = parent.components();
    let leaf = components
        .next_back()
        .ok_or(CryptoError::KeyPersistenceFailed)?;
    let mut pending: Vec<_> = components
        .rev()
        .map(|c| (c.as_os_str().to_owned(), create_missing))
        .collect();
    // Relative paths with and without an explicit `./` share the same ancestor.
    if matches!(parent.components().next(), Some(Component::Normal(_))) {
        pending.push((".".into(), false));
    }
    let mut current = PathBuf::new();
    let mut symlinks = 0;
    while let Some((component, can_create)) = pending.pop() {
        current.push(component);
        let meta = match std::fs::symlink_metadata(&current) {
            Ok(meta) => meta,
            Err(err) if can_create && err.kind() == std::io::ErrorKind::NotFound => {
                create_key_parent_component(key_path, &current, expected_euid)?;
                continue;
            }
            Err(_) => return Err(CryptoError::KeyPersistenceFailed),
        };
        if !meta.file_type().is_symlink() {
            validate_key_parent_metadata(key_path, &meta, expected_euid)?;
            continue;
        }
        if !is_allowed_intermediate_symlink_uid(meta.uid()) {
            return Err(CryptoError::InvalidKeyFile {
                path: key_path.to_path_buf(),
                reason: "key file parent path must not traverse a non-root-owned symlink",
            });
        }

        // Walk system aliases such as macOS /var -> private/var one component at a time.
        // Never create a missing link target or skip checks on a nested link.
        symlinks += 1;
        if symlinks > MAX_SYMLINKS {
            return Err(CryptoError::KeyPersistenceFailed);
        }
        let target = std::fs::read_link(&current).map_err(|_| CryptoError::KeyPersistenceFailed)?;
        check_components(&target)?;
        current.pop();
        pending.extend(
            target
                .components()
                .rev()
                .map(|c| (c.as_os_str().to_owned(), false)),
        );
    }
    current.push(leaf);
    Ok(current)
}

pub(super) fn ensure_key_parent_dir(
    key_path: &std::path::Path,
    parent: &std::path::Path,
    #[cfg(unix)] expected_euid: u32,
) -> Result<(), CryptoError> {
    // Strip trailing `/` and `.` segments before `O_NOFOLLOW` / `symlink_metadata` so POSIX
    // path resolution never follows a symlinked parent directory via `/path/link/` or
    // `/path/link/.`.
    let norm_parent = normalize_key_parent_dir(parent);

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;

        let target_dir = walk_key_parent_ancestors(key_path, &norm_parent, expected_euid, true)?;
        let file = match open_key_parent_dir_nofollow(key_path, &target_dir)? {
            Some(file) => file,
            None => {
                create_key_parent_component(key_path, &target_dir, expected_euid)?;
                open_key_parent_dir_nofollow(key_path, &target_dir)?
                    .ok_or(CryptoError::KeyPersistenceFailed)?
            }
        };

        let meta = file
            .metadata()
            .map_err(|_| CryptoError::KeyPersistenceFailed)?;
        validate_key_parent_metadata(key_path, &meta, expected_euid)?;
        if !is_shared_system_dir(&target_dir, &meta) && (meta.permissions().mode() & 0o077 != 0) {
            file.set_permissions(std::fs::Permissions::from_mode(0o700))
                .map_err(|_| CryptoError::KeyPersistenceFailed)?;
        }
        Ok(())
    }

    #[cfg(not(unix))]
    {
        let pre_existing_meta = match std::fs::symlink_metadata(&norm_parent) {
            Ok(meta) => Some(meta),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => None,
            Err(_) => return Err(CryptoError::KeyPersistenceFailed),
        };

        let meta = match pre_existing_meta {
            None => {
                std::fs::create_dir_all(&norm_parent)
                    .map_err(|_| CryptoError::KeyPersistenceFailed)?;
                std::fs::symlink_metadata(&norm_parent)
                    .map_err(|_| CryptoError::KeyPersistenceFailed)?
            }
            Some(meta) => meta,
        };
        if meta.file_type().is_symlink() {
            return Err(CryptoError::InvalidKeyFile {
                path: key_path.to_path_buf(),
                reason: "key file parent directory must not be a symlink",
            });
        }
        if !meta.is_dir() {
            return Err(CryptoError::InvalidKeyFile {
                path: key_path.to_path_buf(),
                reason: "key file parent must be a directory",
            });
        }
        Ok(())
    }
}
