//! OS-level workspace write sandboxing for ACP agent harnesses.
//!
//! On Linux, uses the kernel Landlock LSM directly via `libc` syscalls (zero external crates or
//! helper binaries) to confine an entire ACP subprocess tree to read-only access across the
//! filesystem while granting write access strictly to the bound workspace, isolated agent home,
//! ephemeral `TMPDIR`, and required character/PTY devices (`/dev/null`, `/dev/ptmx`, `/dev/tty`,
//! `/dev/pts`).
//!
//! On unsupported platforms or kernels without Landlock, [`probe_os_sandbox`] reports
//! [`OsSandboxProbeStatus::Unavailable`] and callers fail closed to the static command verifier.

/// Requested OS-level sandbox confinement mode for a spawned ACP subprocess.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AcpOsSandboxMode {
    /// No OS-level filesystem write confinement (used for `ChatAutonomyMode::FullAccess`).
    Disabled,
    /// Confine filesystem mutations to the bound workspace, isolated home, ephemeral `TMPDIR`,
    /// and standard char/PTY devices (used for `PlanReadOnly`, `ApprovalRequired`, `AutoEdit`,
    /// and `AutoApprove`).
    WorkspaceWrite,
}

/// Availability of kernel-enforced OS-level workspace sandboxing on the current host.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OsSandboxProbeStatus {
    /// Linux Landlock LSM is active and supports `abi_version`.
    Supported { abi_version: u32 },
    /// OS-level sandboxing is unavailable on this platform or kernel.
    Unavailable,
}

/// Probes whether OS-level workspace sandboxing is supported by the running kernel.
pub fn probe_os_sandbox() -> OsSandboxProbeStatus {
    #[cfg(target_os = "linux")]
    {
        match linux::probe_landlock_abi() {
            Ok(Some(abi_version)) => OsSandboxProbeStatus::Supported { abi_version },
            Ok(None) | Err(_) => OsSandboxProbeStatus::Unavailable,
        }
    }
    #[cfg(not(target_os = "linux"))]
    {
        OsSandboxProbeStatus::Unavailable
    }
}

#[cfg(target_os = "linux")]
pub use linux::{
    PreparedLandlockSandbox, apply_prepared_landlock_in_pre_exec,
    prepare_linux_landlock_workspace_sandbox,
};

#[cfg(target_os = "linux")]
mod linux {
    use std::collections::BTreeSet;
    use std::ffi::CString;
    use std::io;
    use std::os::fd::{AsRawFd as _, FromRawFd as _, OwnedFd};
    use std::os::unix::ffi::OsStrExt as _;
    use std::path::{Path, PathBuf};

    // Linux UAPI `<linux/landlock.h>` constants.
    const LANDLOCK_CREATE_RULESET_VERSION: libc::c_uint = 1 << 0;
    const LANDLOCK_RULE_PATH_BENEATH: libc::c_uint = 1;

    // Landlock filesystem access flags (ABI v1: bits 0..=12, v2: bit 13, v3: bit 14).
    const LANDLOCK_ACCESS_FS_EXECUTE: u64 = 1 << 0;
    const LANDLOCK_ACCESS_FS_WRITE_FILE: u64 = 1 << 1;
    const LANDLOCK_ACCESS_FS_READ_FILE: u64 = 1 << 2;
    const LANDLOCK_ACCESS_FS_READ_DIR: u64 = 1 << 3;
    const LANDLOCK_ACCESS_FS_REMOVE_DIR: u64 = 1 << 4;
    const LANDLOCK_ACCESS_FS_REMOVE_FILE: u64 = 1 << 5;
    const LANDLOCK_ACCESS_FS_MAKE_CHAR: u64 = 1 << 6;
    const LANDLOCK_ACCESS_FS_MAKE_DIR: u64 = 1 << 7;
    const LANDLOCK_ACCESS_FS_MAKE_REG: u64 = 1 << 8;
    const LANDLOCK_ACCESS_FS_MAKE_SOCK: u64 = 1 << 9;
    const LANDLOCK_ACCESS_FS_MAKE_FIFO: u64 = 1 << 10;
    const LANDLOCK_ACCESS_FS_MAKE_BLOCK: u64 = 1 << 11;
    const LANDLOCK_ACCESS_FS_MAKE_SYM: u64 = 1 << 12;
    const LANDLOCK_ACCESS_FS_REFER: u64 = 1 << 13;
    const LANDLOCK_ACCESS_FS_TRUNCATE: u64 = 1 << 14;

    const LANDLOCK_ACCESS_FS_V1_ALL: u64 = LANDLOCK_ACCESS_FS_EXECUTE
        | LANDLOCK_ACCESS_FS_WRITE_FILE
        | LANDLOCK_ACCESS_FS_READ_FILE
        | LANDLOCK_ACCESS_FS_READ_DIR
        | LANDLOCK_ACCESS_FS_REMOVE_DIR
        | LANDLOCK_ACCESS_FS_REMOVE_FILE
        | LANDLOCK_ACCESS_FS_MAKE_CHAR
        | LANDLOCK_ACCESS_FS_MAKE_DIR
        | LANDLOCK_ACCESS_FS_MAKE_REG
        | LANDLOCK_ACCESS_FS_MAKE_SOCK
        | LANDLOCK_ACCESS_FS_MAKE_FIFO
        | LANDLOCK_ACCESS_FS_MAKE_BLOCK
        | LANDLOCK_ACCESS_FS_MAKE_SYM;

    const READ_ONLY_MASK: u64 =
        LANDLOCK_ACCESS_FS_EXECUTE | LANDLOCK_ACCESS_FS_READ_FILE | LANDLOCK_ACCESS_FS_READ_DIR;

    const DIR_WRITE_MASK_V1: u64 = LANDLOCK_ACCESS_FS_WRITE_FILE
        | LANDLOCK_ACCESS_FS_REMOVE_DIR
        | LANDLOCK_ACCESS_FS_REMOVE_FILE
        | LANDLOCK_ACCESS_FS_MAKE_DIR
        | LANDLOCK_ACCESS_FS_MAKE_REG
        | LANDLOCK_ACCESS_FS_MAKE_SOCK
        | LANDLOCK_ACCESS_FS_MAKE_FIFO
        | LANDLOCK_ACCESS_FS_MAKE_SYM;

    #[repr(C)]
    struct LandlockRulesetAttr {
        handled_access_fs: u64,
    }

    #[repr(C, packed)]
    struct LandlockPathBeneathAttr {
        allowed_access: u64,
        parent_fd: libc::c_int,
    }

    const _: () = assert!(std::mem::size_of::<LandlockRulesetAttr>() == 8);
    const _: () = assert!(std::mem::size_of::<LandlockPathBeneathAttr>() == 12);

    /// RAII handle to a kernel-prepared Linux Landlock ruleset file descriptor.
    ///
    /// Keep this value alive in the parent process across `Command::spawn()` so the child's
    /// `pre_exec` closure can apply it with [`apply_prepared_landlock_in_pre_exec`], then drop
    /// it immediately after `spawn()` returns. The descriptor is created with `FD_CLOEXEC` so it
    /// never leaks past `execve` into the spawned subprocess.
    #[derive(Debug)]
    pub struct PreparedLandlockSandbox {
        ruleset_fd: OwnedFd,
        abi_version: u32,
    }

    impl PreparedLandlockSandbox {
        /// Returns the kernel Landlock ABI version negotiated for this ruleset.
        pub fn abi_version(&self) -> u32 {
            self.abi_version
        }

        /// Returns the raw ruleset file descriptor for use in [`apply_prepared_landlock_in_pre_exec`].
        pub fn as_raw_fd(&self) -> libc::c_int {
            self.ruleset_fd.as_raw_fd()
        }
    }

    pub(super) fn probe_landlock_abi() -> io::Result<Option<u32>> {
        #[allow(unsafe_code)]
        // SAFETY: Querying Landlock ABI version with NULL attr, size 0, and
        // `LANDLOCK_CREATE_RULESET_VERSION` is a read-only kernel syscall defined by Linux UAPI.
        let raw_abi = unsafe {
            libc::syscall(
                libc::SYS_landlock_create_ruleset,
                std::ptr::null::<libc::c_void>(),
                0usize,
                LANDLOCK_CREATE_RULESET_VERSION,
            )
        };
        if raw_abi < 0 {
            let err = io::Error::last_os_error();
            if matches!(
                err.raw_os_error(),
                Some(libc::ENOSYS) | Some(libc::EOPNOTSUPP)
            ) {
                return Ok(None);
            }
            return Err(err);
        }
        let abi = u32::try_from(raw_abi).unwrap_or(u32::MAX);
        if abi == 0 {
            return Ok(None);
        }
        Ok(Some(abi))
    }

    fn open_o_path(path: &Path) -> io::Result<OwnedFd> {
        let c_path = CString::new(path.as_os_str().as_bytes()).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("path contains interior NUL byte: {}", path.display()),
            )
        })?;
        #[allow(unsafe_code)]
        // SAFETY: `c_path` is a valid NUL-terminated C string; `open` with `O_PATH | O_CLOEXEC`
        // returns either `-1` on error or a freshly owned file descriptor.
        let raw_fd = unsafe { libc::open(c_path.as_ptr(), libc::O_PATH | libc::O_CLOEXEC) };
        if raw_fd < 0 {
            return Err(io::Error::last_os_error());
        }
        #[allow(unsafe_code)]
        // SAFETY: `raw_fd >= 0` was just returned by `libc::open` and is uniquely owned here.
        Ok(unsafe { OwnedFd::from_raw_fd(raw_fd) })
    }

    fn fstat_file_type(fd: &OwnedFd) -> io::Result<libc::mode_t> {
        let mut st: libc::stat = {
            #[allow(unsafe_code)]
            // SAFETY: `libc::stat` is a plain C POD struct valid when zero-initialized prior to `fstat`.
            unsafe {
                std::mem::zeroed()
            }
        };
        #[allow(unsafe_code)]
        // SAFETY: `fd` is a valid open file descriptor and `&raw mut st` points to writable `stat` storage.
        let res = unsafe { libc::fstat(fd.as_raw_fd(), &raw mut st) };
        if res != 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(st.st_mode & libc::S_IFMT)
    }

    fn add_path_beneath_rule(
        ruleset_fd: &OwnedFd,
        parent_fd: &OwnedFd,
        allowed_access: u64,
    ) -> io::Result<()> {
        let attr = LandlockPathBeneathAttr {
            allowed_access,
            parent_fd: parent_fd.as_raw_fd(),
        };
        #[allow(unsafe_code)]
        // SAFETY: `ruleset_fd` and `parent_fd` are live open descriptors, and `&raw const attr`
        // points to a valid 12-byte packed `landlock_path_beneath_attr` struct matching Linux UAPI.
        let res = unsafe {
            libc::syscall(
                libc::SYS_landlock_add_rule,
                ruleset_fd.as_raw_fd(),
                LANDLOCK_RULE_PATH_BENEATH,
                (&raw const attr).cast::<libc::c_void>(),
                0u32,
            )
        };
        if res != 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }

    fn add_optional_char_device_rule(
        ruleset_fd: &OwnedFd,
        path: &Path,
        required: bool,
        allowed_access: u64,
    ) -> io::Result<()> {
        let fd = match open_o_path(path) {
            Ok(fd) => fd,
            Err(err) if !required && err.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(err) => return Err(err),
        };
        let file_type = fstat_file_type(&fd)?;
        if file_type != libc::S_IFCHR {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "expected character device at `{}` for Landlock rule",
                    path.display()
                ),
            ));
        }
        add_path_beneath_rule(ruleset_fd, &fd, allowed_access)?;
        drop(fd);
        Ok(())
    }

    /// Prepares a Linux Landlock workspace-write ruleset granting read-only access to `/` and
    /// write access strictly to the canonicalized `writable_dirs` plus standard char/PTY devices.
    ///
    /// Returns:
    /// - `Ok(Some(PreparedLandlockSandbox))` when Landlock is supported and the ruleset is ready.
    /// - `Ok(None)` when the kernel reports Landlock is unsupported (`ENOSYS` / `EOPNOTSUPP`).
    /// - `Err(io::Error)` on invalid arguments (e.g. empty `writable_dirs` or `/`) or unexpected
    ///   OS/kernel errors.
    pub fn prepare_linux_landlock_workspace_sandbox(
        writable_dirs: &[PathBuf],
    ) -> io::Result<Option<PreparedLandlockSandbox>> {
        if writable_dirs.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "writable_dirs must not be empty",
            ));
        }
        for dir in writable_dirs {
            if dir == Path::new("/") {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "refusing to grant Landlock write access to `/`",
                ));
            }
        }

        let Some(abi_version) = probe_landlock_abi()? else {
            return Ok(None);
        };

        // Canonicalize and deduplicate writable directories before creating the ruleset FD.
        let mut seen = BTreeSet::new();
        let mut canonical_writable_dirs = Vec::with_capacity(writable_dirs.len());
        for dir in writable_dirs {
            let canon = std::fs::canonicalize(dir)?;
            if canon == Path::new("/") {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "refusing to grant Landlock write access to `/`",
                ));
            }
            if seen.insert(canon.clone()) {
                canonical_writable_dirs.push(canon);
            }
        }

        let mut handled_access_fs = LANDLOCK_ACCESS_FS_V1_ALL;
        let mut dir_write_mask = DIR_WRITE_MASK_V1;
        let mut char_dev_rw_mask = LANDLOCK_ACCESS_FS_READ_FILE | LANDLOCK_ACCESS_FS_WRITE_FILE;
        let mut pts_dir_mask = LANDLOCK_ACCESS_FS_READ_FILE
            | LANDLOCK_ACCESS_FS_WRITE_FILE
            | LANDLOCK_ACCESS_FS_READ_DIR;

        if abi_version >= 2 {
            handled_access_fs |= LANDLOCK_ACCESS_FS_REFER;
            dir_write_mask |= LANDLOCK_ACCESS_FS_REFER;
        }
        if abi_version >= 3 {
            handled_access_fs |= LANDLOCK_ACCESS_FS_TRUNCATE;
            dir_write_mask |= LANDLOCK_ACCESS_FS_TRUNCATE;
            char_dev_rw_mask |= LANDLOCK_ACCESS_FS_TRUNCATE;
            pts_dir_mask |= LANDLOCK_ACCESS_FS_TRUNCATE;
        }
        // Deliberately omit `IOCTL_DEV` (ABI v5) and `handled_access_net` (ABI v4) so PTY/device
        // ioctls and outbound HTTPS/MCP traffic remain unaffected while all out-of-workspace
        // filesystem mutations are denied by the kernel.

        let ruleset_attr = LandlockRulesetAttr { handled_access_fs };
        #[allow(unsafe_code)]
        // SAFETY: `&raw const ruleset_attr` points to an 8-byte `landlock_ruleset_attr` struct
        // matching Linux UAPI across ABI v1..v8; flags are 0.
        let raw_ruleset_fd = unsafe {
            libc::syscall(
                libc::SYS_landlock_create_ruleset,
                (&raw const ruleset_attr).cast::<libc::c_void>(),
                std::mem::size_of::<LandlockRulesetAttr>(),
                0u32,
            )
        };
        if raw_ruleset_fd < 0 {
            return Err(io::Error::last_os_error());
        }
        #[allow(unsafe_code)]
        // SAFETY: `raw_ruleset_fd >= 0` was just created by `landlock_create_ruleset` and is
        // uniquely owned by `ruleset_fd`.
        let ruleset_fd = unsafe { OwnedFd::from_raw_fd(raw_ruleset_fd as libc::c_int) };

        #[allow(unsafe_code)]
        // SAFETY: `ruleset_fd` is a valid open file descriptor; setting `FD_CLOEXEC` guarantees
        // the Landlock ruleset FD never leaks across `execve` into the ACP subprocess.
        let cloexec_res =
            unsafe { libc::fcntl(ruleset_fd.as_raw_fd(), libc::F_SETFD, libc::FD_CLOEXEC) };
        if cloexec_res != 0 {
            return Err(io::Error::last_os_error());
        }

        // 1. Grant read-only + execute access across `/`.
        {
            let root_fd = open_o_path(Path::new("/"))?;
            if fstat_file_type(&root_fd)? != libc::S_IFDIR {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "root `/` is not a directory",
                ));
            }
            add_path_beneath_rule(&ruleset_fd, &root_fd, READ_ONLY_MASK)?;
            drop(root_fd);
        }

        // 2. Grant workspace/home/tmp read-write access (excluding `MAKE_CHAR` and `MAKE_BLOCK`).
        let dir_rw_mask = READ_ONLY_MASK | dir_write_mask;
        for dir in &canonical_writable_dirs {
            let dir_fd = open_o_path(dir)?;
            if fstat_file_type(&dir_fd)? != libc::S_IFDIR {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!(
                        "writable Landlock path `{}` is not a directory",
                        dir.display()
                    ),
                ));
            }
            add_path_beneath_rule(&ruleset_fd, &dir_fd, dir_rw_mask)?;
            drop(dir_fd);
        }

        // 3. Grant char/PTY device access required by ACP harnesses and shell redirections.
        add_optional_char_device_rule(&ruleset_fd, Path::new("/dev/null"), true, char_dev_rw_mask)?;
        add_optional_char_device_rule(
            &ruleset_fd,
            Path::new("/dev/ptmx"),
            false,
            char_dev_rw_mask,
        )?;
        add_optional_char_device_rule(&ruleset_fd, Path::new("/dev/tty"), false, char_dev_rw_mask)?;

        match open_o_path(Path::new("/dev/pts")) {
            Ok(pts_fd) => {
                if fstat_file_type(&pts_fd)? != libc::S_IFDIR {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "expected directory at `/dev/pts` for Landlock rule",
                    ));
                }
                add_path_beneath_rule(&ruleset_fd, &pts_fd, pts_dir_mask)?;
                drop(pts_fd);
            }
            Err(err) if err.kind() == io::ErrorKind::NotFound => {}
            Err(err) => return Err(err),
        }

        Ok(Some(PreparedLandlockSandbox {
            ruleset_fd,
            abi_version,
        }))
    }

    /// Applies a prepared Landlock ruleset inside a `CommandExt::pre_exec` hook.
    ///
    /// Strictly async-signal-safe: performs zero heap allocations, zero locks, and zero logging.
    ///
    /// # Safety
    ///
    /// `ruleset_fd` must be a valid, open Landlock ruleset file descriptor created by
    /// [`prepare_linux_landlock_workspace_sandbox`] that remains open until `fork()` completes
    /// in the parent process.
    #[allow(unsafe_code)]
    pub unsafe fn apply_prepared_landlock_in_pre_exec(ruleset_fd: libc::c_int) -> io::Result<()> {
        // SAFETY: Raw Linux kernel syscalls (`prctl` and `landlock_restrict_self`) are
        // async-signal-safe and touch no Rust allocator or lock state.
        if unsafe { libc::prctl(libc::PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) } != 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: `ruleset_fd` is guaranteed valid by the caller's safety contract; flags are 0.
        if unsafe { libc::syscall(libc::SYS_landlock_restrict_self, ruleset_fd, 0usize) } != 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use std::io;
    use std::os::unix::fs::symlink;
    use std::os::unix::process::CommandExt as _;
    use std::path::PathBuf;
    use std::process::Command;

    use super::{
        OsSandboxProbeStatus, apply_prepared_landlock_in_pre_exec,
        prepare_linux_landlock_workspace_sandbox, probe_os_sandbox,
    };

    #[test]
    fn landlock_rejects_root_as_writable_dir() {
        let err = prepare_linux_landlock_workspace_sandbox(&[PathBuf::from("/")])
            .expect_err("root `/` must never be accepted as a writable Landlock directory");
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);

        let empty_err = prepare_linux_landlock_workspace_sandbox(&[])
            .expect_err("empty writable_dirs must be rejected");
        assert_eq!(empty_err.kind(), io::ErrorKind::InvalidInput);
    }

    #[test]
    fn landlock_ruleset_fd_has_cloexec_set() {
        let OsSandboxProbeStatus::Supported { abi_version } = probe_os_sandbox() else {
            return;
        };
        assert!(abi_version >= 1);

        let tmp = tempfile::tempdir().expect("tempdir");
        let prepared = prepare_linux_landlock_workspace_sandbox(&[tmp.path().to_path_buf()])
            .expect("prepare landlock")
            .expect("landlock supported");
        #[allow(unsafe_code)]
        // SAFETY: `prepared.as_raw_fd()` is a live owned file descriptor; `F_GETFD` only reads flags.
        let flags = unsafe { libc::fcntl(prepared.as_raw_fd(), libc::F_GETFD) };
        assert!(flags >= 0, "fcntl(F_GETFD) must succeed");
        assert_ne!(
            flags & libc::FD_CLOEXEC,
            0,
            "Landlock ruleset FD must have FD_CLOEXEC set"
        );
    }

    #[test]
    fn landlock_workspace_sandbox_allows_workspace_and_blocks_escape() {
        let OsSandboxProbeStatus::Supported { .. } = probe_os_sandbox() else {
            return;
        };

        let root = tempfile::tempdir().expect("tempdir");
        let workspace = root.path().join("workspace");
        let tmpdir = root.path().join("tmpdir");
        let outside = root.path().join("outside");
        std::fs::create_dir(&workspace).expect("create workspace");
        std::fs::create_dir(&tmpdir).expect("create tmpdir");
        std::fs::create_dir(&outside).expect("create outside");

        let outside_existing = outside.join("secret.txt");
        std::fs::write(&outside_existing, "original-outside-content\n").expect("write outside");
        let symlink_escape = workspace.join("escape_link");
        symlink(&outside, &symlink_escape).expect("create symlink escape");

        let prepared =
            prepare_linux_landlock_workspace_sandbox(&[workspace.clone(), tmpdir.clone()])
                .expect("prepare landlock")
                .expect("landlock supported");
        let raw_fd = prepared.as_raw_fd();

        let script = r#"
set -eu
export LC_ALL=C
WS="$1"
TMP="$2"
OUT="$3"

# 1. Creating, modifying, and deleting inside workspace and tmpdir must succeed.
echo "ws-ok" > "$WS/created.txt"
echo "ws-mod" >> "$WS/created.txt"
rm "$WS/created.txt"
echo "ws-final" > "$WS/kept.txt"

echo "tmp-ok" > "$TMP/scratch.txt"
rm "$TMP/scratch.txt"

# 2. /dev/null redirection must succeed.
echo "hi" > /dev/null

# 3. Reading a file outside workspace and executing /bin/sh must succeed.
read_val="$(cat "$OUT/secret.txt")"
test "$read_val" = "original-outside-content"

# 4. Creating a new file outside workspace must fail with Permission denied (EACCES).
if (echo "pwn" > "$OUT/new.txt") 2>"$WS/err_create.txt"; then
    echo "FAIL: created file outside workspace" >&2
    exit 10
fi
grep -qi "permission denied" "$WS/err_create.txt"

# 5. Modifying/truncating an existing file outside workspace must fail with Permission denied.
if (echo "pwn" > "$OUT/secret.txt") 2>"$WS/err_trunc.txt"; then
    echo "FAIL: truncated file outside workspace" >&2
    exit 11
fi
grep -qi "permission denied" "$WS/err_trunc.txt"

# 6. Deleting an existing file outside workspace must fail with Permission denied.
if rm "$OUT/secret.txt" 2>"$WS/err_rm.txt"; then
    echo "FAIL: removed file outside workspace" >&2
    exit 12
fi
grep -qi "permission denied" "$WS/err_rm.txt"

# 7. Writing through a symlink pointing outside workspace must fail with Permission denied.
if (echo "pwn" > "$WS/escape_link/via_symlink.txt") 2>"$WS/err_sym.txt"; then
    echo "FAIL: wrote through symlink outside workspace" >&2
    exit 13
fi
grep -qi "permission denied" "$WS/err_sym.txt"

# 8. Nested subshell / child process must remain confined by Landlock.
if /bin/sh -c 'echo pwn > "$1/subshell.txt"' _ "$OUT" 2>"$WS/err_sub.txt"; then
    echo "FAIL: nested subshell escaped Landlock" >&2
    exit 14
fi
grep -qi "permission denied" "$WS/err_sub.txt"
"#;

        let mut cmd = Command::new("/bin/sh");
        cmd.args([
            "-c",
            script,
            "_",
            workspace.to_str().expect("utf8 workspace"),
            tmpdir.to_str().expect("utf8 tmpdir"),
            outside.to_str().expect("utf8 outside"),
        ]);
        #[allow(unsafe_code)]
        // SAFETY: `apply_prepared_landlock_in_pre_exec` performs only async-signal-safe syscalls,
        // and `prepared` stays alive in this test until after `spawn()` completes.
        unsafe {
            cmd.pre_exec(move || apply_prepared_landlock_in_pre_exec(raw_fd));
        }

        let child = cmd.spawn().expect("spawn sandboxed sh");
        drop(prepared);

        let output = child.wait_with_output().expect("wait for sandboxed sh");
        assert!(
            output.status.success(),
            "sandboxed sh failed (status={:?}): stdout={}, stderr={}",
            output.status,
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );

        assert_eq!(
            std::fs::read_to_string(workspace.join("kept.txt")).expect("read kept.txt"),
            "ws-final\n"
        );
        assert_eq!(
            std::fs::read_to_string(&outside_existing).expect("read outside_existing"),
            "original-outside-content\n"
        );
        assert!(!outside.join("new.txt").exists());
        assert!(!outside.join("via_symlink.txt").exists());
        assert!(!outside.join("subshell.txt").exists());
    }
}
