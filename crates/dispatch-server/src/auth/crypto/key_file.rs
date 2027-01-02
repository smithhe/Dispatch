//! Restricted key-file reads and atomic `0600` writes with `O_NOFOLLOW` enforcement.

use zeroize::Zeroizing;

use super::error::CryptoError;
#[cfg(unix)]
use super::key_parent::validate_key_parent_dir_on_load;

pub(super) const MAX_KEY_FILE_BYTES: usize = 1024;

pub(super) fn read_restricted_secret_file(
    path: &std::path::Path,
) -> Result<Option<Zeroizing<String>>, CryptoError> {
    #[cfg(unix)]
    {
        let expected_euid = rustix::process::geteuid().as_raw();
        read_restricted_secret_file_with_expected_euid(path, expected_euid)
    }
    #[cfg(not(unix))]
    {
        read_restricted_secret_file_inner(path)
    }
}

#[cfg(unix)]
pub(super) fn read_restricted_secret_file_with_expected_euid(
    path: &std::path::Path,
    expected_euid: u32,
) -> Result<Option<Zeroizing<String>>, CryptoError> {
    read_restricted_secret_file_inner(path, expected_euid)
}

fn read_restricted_secret_file_inner(
    path: &std::path::Path,
    #[cfg(unix)] expected_euid: u32,
) -> Result<Option<Zeroizing<String>>, CryptoError> {
    use std::io::Read as _;

    let sym_meta = match std::fs::symlink_metadata(path) {
        Ok(meta) => meta,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(_) => return Err(CryptoError::KeyPersistenceFailed),
    };
    #[cfg(unix)]
    validate_key_parent_dir_on_load(path, expected_euid)?;

    if sym_meta.file_type().is_symlink() {
        return Err(CryptoError::InvalidKeyFile {
            path: path.to_path_buf(),
            reason: "key file must not be a symlink",
        });
    }
    if !sym_meta.file_type().is_file() {
        return Err(CryptoError::InvalidKeyFile {
            path: path.to_path_buf(),
            reason: "key file must be a regular file",
        });
    }

    let mut opts = std::fs::OpenOptions::new();
    opts.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        opts.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }

    let file = match opts.open(path) {
        Ok(file) => file,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        #[cfg(unix)]
        Err(err) if err.raw_os_error() == Some(libc::ELOOP) => {
            return Err(CryptoError::InvalidKeyFile {
                path: path.to_path_buf(),
                reason: "key file must not be a symlink",
            });
        }
        Err(_) => return Err(CryptoError::KeyPersistenceFailed),
    };

    let fmeta = file
        .metadata()
        .map_err(|_| CryptoError::KeyPersistenceFailed)?;
    if !fmeta.file_type().is_file() {
        return Err(CryptoError::InvalidKeyFile {
            path: path.to_path_buf(),
            reason: "key file must be a regular file",
        });
    }

    #[cfg(unix)]
    {
        use std::os::unix::fs::{MetadataExt as _, PermissionsExt as _};
        if fmeta.uid() != expected_euid {
            return Err(CryptoError::InvalidKeyFile {
                path: path.to_path_buf(),
                reason: "key file must be owned by the current effective user",
            });
        }
        let mode = fmeta.permissions().mode() & 0o777;
        if mode & 0o077 != 0 {
            return Err(CryptoError::InsecureKeyFilePermissions {
                path: path.to_path_buf(),
                mode,
            });
        }
    }

    let mut buf = Zeroizing::new(Vec::new());
    file.take((MAX_KEY_FILE_BYTES as u64) + 1)
        .read_to_end(&mut buf)
        .map_err(|_| CryptoError::KeyPersistenceFailed)?;
    if buf.len() > MAX_KEY_FILE_BYTES {
        return Err(CryptoError::InvalidKeyFile {
            path: path.to_path_buf(),
            reason: "key file exceeds maximum allowed size (1024 bytes)",
        });
    }

    let text = Zeroizing::new(String::from_utf8(std::mem::take(&mut *buf)).map_err(|err| {
        let _zeroized = Zeroizing::new(err.into_bytes());
        CryptoError::InvalidKeyFile {
            path: path.to_path_buf(),
            reason: "key file is not valid UTF-8",
        }
    })?);
    if text.trim().is_empty() {
        return Err(CryptoError::InvalidKeyFile {
            path: path.to_path_buf(),
            reason: "key file must not be empty",
        });
    }
    Ok(Some(text))
}

pub(super) fn write_restricted_secret_file(
    path: &std::path::Path,
    bytes: &[u8],
) -> std::io::Result<()> {
    use std::io::Write as _;
    let mut opts = std::fs::OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        opts.mode(0o600);
        opts.custom_flags(libc::O_NOFOLLOW);
    }
    let mut file = opts.open(path)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        file.set_permissions(std::fs::Permissions::from_mode(0o600))?;
    }
    file.write_all(bytes)?;
    file.sync_all()?;
    Ok(())
}
