//! Ephemeral `0700` chat sandbox directory creation and path resolution helpers.

use std::path::{Path, PathBuf};

use rand::RngCore as _;

use super::types::ChatProviderError;

pub(super) fn generate_acp_sandbox_nonce() -> String {
    let mut bytes = [0u8; 12];
    rand::rng().fill_bytes(&mut bytes);
    let mut out = String::with_capacity(24);
    for b in bytes {
        use std::fmt::Write as _;
        let _ = write!(out, "{b:02x}");
    }
    out
}

fn create_acp_restricted_dir(path: &Path) -> Result<(), ChatProviderError> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt as _;
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(path)
            .map_err(|err| ChatProviderError::Unavailable {
                reason: format!("failed to establish isolated 0700 ACP chat directory: {err}"),
                retryable: false,
            })
    }
    #[cfg(not(unix))]
    {
        std::fs::DirBuilder::new()
            .create(path)
            .map_err(|err| ChatProviderError::Unavailable {
                reason: format!("failed to establish isolated ACP chat directory: {err}"),
                retryable: false,
            })
    }
}

pub(super) fn resolve_acp_abs_path(path: &Path) -> Result<PathBuf, ChatProviderError> {
    if path.is_absolute() {
        Ok(path.to_path_buf())
    } else {
        Ok(std::env::current_dir()
            .map_err(|err| ChatProviderError::Unavailable {
                reason: format!("failed resolving relative ACP working directory: {err}"),
                retryable: false,
            })?
            .join(path))
    }
}

pub(super) struct AcpChatSandboxDir {
    root: PathBuf,
    pub(super) work: PathBuf,
    pub(super) home: PathBuf,
    pub(super) xdg_config: PathBuf,
    pub(super) xdg_cache: PathBuf,
    pub(super) tmp: PathBuf,
}

impl AcpChatSandboxDir {
    pub(super) fn create() -> Result<Self, ChatProviderError> {
        let base_tmp = resolve_acp_abs_path(&std::env::temp_dir())?;
        let root = base_tmp.join(format!(
            "dispatch-acp-chat-{}",
            generate_acp_sandbox_nonce()
        ));
        create_acp_restricted_dir(&root)?;
        let work = root.join("work");
        let home = root.join("home");
        let xdg_config = root.join("xdg-config");
        let xdg_cache = root.join("xdg-cache");
        let tmp = root.join("tmp");
        for dir in [&work, &home, &xdg_config, &xdg_cache, &tmp] {
            if let Err(err) = create_acp_restricted_dir(dir) {
                let _ = std::fs::remove_dir_all(&root);
                return Err(err);
            }
        }
        Ok(Self {
            root,
            work,
            home,
            xdg_config,
            xdg_cache,
            tmp,
        })
    }
}

impl Drop for AcpChatSandboxDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}
