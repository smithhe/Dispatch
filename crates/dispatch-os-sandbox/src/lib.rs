//! OS-level workspace write sandboxing for ACP agent harnesses.
//!
//! On Linux, uses the kernel Landlock LSM directly via `libc` syscalls (zero external crates or
//! helper binaries) to confine an entire ACP subprocess tree to read-only access across the
//! filesystem while granting write access strictly to the bound workspace, isolated agent home,
//! ephemeral `TMPDIR`, and required character/PTY devices (`/dev/null`, `/dev/ptmx`, `/dev/tty`,
//! `/dev/pts`).
//!
//! On unsupported platforms or kernels without Landlock ABI v3+ (Linux >= 6.2),
//! [`probe_os_sandbox`] reports [`OsSandboxProbeStatus::Unavailable`] and callers fail closed to
//! the static command verifier.

/// Minimum Linux Landlock ABI version required for workspace-write sandboxing.
///
/// Linux >= 6.2 implements Landlock ABI v3, which guarantees both:
/// - `LANDLOCK_ACCESS_FS_REFER` (ABI v2+): allows cross-directory `rename()` and `link()` inside
///   writable roots instead of unconditionally failing with `EXDEV` (which breaks staged builds,
///   `mv a/f b/f`, `cargo`, and `git`).
/// - `LANDLOCK_ACCESS_FS_TRUNCATE` (ABI v3+): enforces truncation denial on existing files
///   outside the writable roots so confined processes cannot zero out host files via `truncate()`.
pub const MIN_WORKSPACE_SANDBOX_LANDLOCK_ABI: u32 = 3;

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
    /// Linux Landlock LSM is active and supports `abi_version`
    /// (`>= MIN_WORKSPACE_SANDBOX_LANDLOCK_ABI`).
    Supported { abi_version: u32 },
    /// OS-level sandboxing is unavailable on this platform or kernel (including Landlock
    /// ABI versions below [`MIN_WORKSPACE_SANDBOX_LANDLOCK_ABI`]).
    Unavailable,
}

#[cfg(any(target_os = "linux", test))]
fn probe_status_for_landlock_abi(abi_version: Option<u32>) -> OsSandboxProbeStatus {
    match abi_version {
        Some(abi_version) if abi_version >= MIN_WORKSPACE_SANDBOX_LANDLOCK_ABI => {
            OsSandboxProbeStatus::Supported { abi_version }
        }
        Some(abi_version) => {
            tracing::debug!(
                abi_version,
                min_abi = MIN_WORKSPACE_SANDBOX_LANDLOCK_ABI,
                "Linux Landlock ABI version is below minimum required for workspace-write sandboxing (ABI >= 3 required for REFER and TRUNCATE); treating OS sandbox as unavailable"
            );
            OsSandboxProbeStatus::Unavailable
        }
        None => OsSandboxProbeStatus::Unavailable,
    }
}

/// Probes whether OS-level workspace sandboxing is supported by the running kernel.
///
/// On Linux, requires Landlock ABI >= [`MIN_WORKSPACE_SANDBOX_LANDLOCK_ABI`] (Linux >= 6.2) so
/// both `LANDLOCK_ACCESS_FS_REFER` and `LANDLOCK_ACCESS_FS_TRUNCATE` are enforced.
pub fn probe_os_sandbox() -> OsSandboxProbeStatus {
    #[cfg(target_os = "linux")]
    {
        match linux::probe_landlock_abi() {
            Ok(abi_version) => probe_status_for_landlock_abi(abi_version),
            Err(_) => OsSandboxProbeStatus::Unavailable,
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
    use std::os::unix::process::CommandExt as _;
    use std::path::{Component, Path, PathBuf};
    use std::process::Command;
    use std::sync::Arc;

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
    /// Attach this sandbox to a subprocess via [`Self::apply_to_command`] before calling
    /// `Command::spawn()`. The descriptor is created with `FD_CLOEXEC` so it never leaks past
    /// `execve` into the spawned subprocess, and [`Self::apply_to_command`] retains an `Arc`
    /// reference to keep the descriptor open in the parent until `Command` is dropped.
    #[derive(Debug)]
    pub struct PreparedLandlockSandbox {
        ruleset_fd: Arc<OwnedFd>,
        abi_version: u32,
    }

    impl PreparedLandlockSandbox {
        /// Returns the kernel Landlock ABI version negotiated for this ruleset.
        pub fn abi_version(&self) -> u32 {
            self.abi_version
        }

        /// Returns the raw ruleset file descriptor for inspection or low-level use in
        /// [`apply_prepared_landlock_in_pre_exec`].
        pub fn as_raw_fd(&self) -> libc::c_int {
            self.ruleset_fd.as_raw_fd()
        }

        /// Registers a `pre_exec` hook on `cmd` that enforces this prepared Landlock ruleset in
        /// the child process immediately before `execve`.
        pub fn apply_to_command(&self, cmd: &mut Command) {
            let ruleset_fd = Arc::clone(&self.ruleset_fd);
            #[allow(unsafe_code)]
            // SAFETY: The closure retains `Arc<OwnedFd>` in the parent so the ruleset FD remains
            // open across `fork()` even if `self` is dropped prior to `spawn()`, and `FD_CLOEXEC`
            // closes it automatically on `execve`. In the child after `fork()`, the closure only
            // reads the raw integer FD and invokes async-signal-safe Linux syscalls (`prctl` and
            // `landlock_restrict_self`) with zero heap allocations, locks, or drops.
            unsafe {
                cmd.pre_exec(move || apply_prepared_landlock_in_pre_exec(ruleset_fd.as_raw_fd()));
            }
        }
    }

    /// Returns `true` when `landlock_create_ruleset` failed with an `errno` indicating that
    /// Landlock is unavailable in this kernel or blocked by container/systemd seccomp policy
    /// rather than an unexpected argument or runtime error.
    pub(super) fn is_landlock_unsupported_errno(errno: i32) -> bool {
        matches!(
            errno,
            libc::ENOSYS | libc::EOPNOTSUPP | libc::EPERM | libc::EACCES
        )
    }

    pub(super) fn probe_landlock_abi() -> io::Result<Option<u32>> {
        #[allow(unsafe_code)]
        // SAFETY: Querying Landlock ABI version with NULL attr, size 0, and
        // `LANDLOCK_CREATE_RULESET_VERSION` is a read-only kernel syscall defined by Linux UAPI.
        let raw_abi = unsafe {
            libc::syscall(
                libc::SYS_landlock_create_ruleset,
                std::ptr::null::<libc::c_void>(),
                0 as libc::c_ulong,
                LANDLOCK_CREATE_RULESET_VERSION as libc::c_ulong,
            )
        };
        if raw_abi < 0 {
            let err = io::Error::last_os_error();
            if err
                .raw_os_error()
                .is_some_and(is_landlock_unsupported_errno)
            {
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

    fn open_o_path_with_flags(path: &Path, flags: libc::c_int) -> io::Result<OwnedFd> {
        let c_path = CString::new(path.as_os_str().as_bytes()).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("path contains interior NUL byte: {}", path.display()),
            )
        })?;
        #[allow(unsafe_code)]
        // SAFETY: `c_path` is a valid NUL-terminated C string; `open` with `O_PATH | O_CLOEXEC`
        // returns either `-1` on error or a freshly owned file descriptor.
        let raw_fd = unsafe { libc::open(c_path.as_ptr(), flags) };
        if raw_fd < 0 {
            return Err(io::Error::last_os_error());
        }
        #[allow(unsafe_code)]
        // SAFETY: `raw_fd >= 0` was just returned by `libc::open` and is uniquely owned here.
        Ok(unsafe { OwnedFd::from_raw_fd(raw_fd) })
    }

    /// Opens `path` with `O_PATH | O_CLOEXEC` (following symlinks). Used strictly for `/` and
    /// standard character/PTY device nodes (`/dev/null`, `/dev/ptmx`, `/dev/tty`) where symlinks
    /// such as `/dev/ptmx -> pts/ptmx` are normal OS conventions.
    fn open_o_path(path: &Path) -> io::Result<OwnedFd> {
        open_o_path_with_flags(path, libc::O_PATH | libc::O_CLOEXEC)
    }

    /// Opens canonical directory `path` by walking every component from `/` using
    /// `openat(..., O_PATH | O_CLOEXEC | O_DIRECTORY | O_NOFOLLOW)` so a symlink-swap TOCTOU on
    /// either the final component or any intermediate ancestor after canonicalization cannot
    /// redirect a Landlock directory rule.
    pub(super) fn open_o_path_dir_nofollow(path: &Path) -> io::Result<OwnedFd> {
        if !path.is_absolute() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("expected absolute directory path: {}", path.display()),
            ));
        }
        for component in path.components() {
            match component {
                Component::RootDir | Component::CurDir | Component::Normal(_) => {}
                Component::ParentDir | Component::Prefix(_) => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        format!("refusing non-canonical directory path: {}", path.display()),
                    ));
                }
            }
        }

        let mut cur = open_o_path_with_flags(
            Path::new("/"),
            libc::O_PATH | libc::O_CLOEXEC | libc::O_DIRECTORY,
        )?;
        let step_flags = libc::O_PATH | libc::O_CLOEXEC | libc::O_DIRECTORY | libc::O_NOFOLLOW;

        for component in path.components() {
            let Component::Normal(seg) = component else {
                continue;
            };
            let c_seg = CString::new(seg.as_bytes()).map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("path contains interior NUL byte: {}", path.display()),
                )
            })?;
            #[allow(unsafe_code)]
            // SAFETY: `cur` is a live open directory FD and `c_seg` is a valid NUL-terminated
            // single path component; `openat` returns `-1` on error or a freshly owned FD.
            let next_fd = unsafe { libc::openat(cur.as_raw_fd(), c_seg.as_ptr(), step_flags) };
            if next_fd < 0 {
                return Err(io::Error::last_os_error());
            }
            #[allow(unsafe_code)]
            // SAFETY: `next_fd >= 0` was just returned by `libc::openat` and is uniquely owned
            // here; assigning to `cur` automatically closes the previous intermediate descriptor.
            let next = unsafe { OwnedFd::from_raw_fd(next_fd) };
            cur = next;
        }

        Ok(cur)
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
                ruleset_fd.as_raw_fd() as libc::c_long,
                LANDLOCK_RULE_PATH_BENEATH as libc::c_ulong,
                (&raw const attr).cast::<libc::c_void>(),
                0 as libc::c_ulong,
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
    /// Requires Landlock ABI >= [`super::MIN_WORKSPACE_SANDBOX_LANDLOCK_ABI`] (Linux >= 6.2) so
    /// both `LANDLOCK_ACCESS_FS_REFER` (cross-directory `rename()`/`link()` inside the workspace)
    /// and `LANDLOCK_ACCESS_FS_TRUNCATE` (blocking `truncate()` on existing out-of-workspace
    /// files) are enforced by the kernel.
    ///
    /// Returns:
    /// - `Ok(Some(PreparedLandlockSandbox))` when Landlock ABI >= 3 is supported and the ruleset
    ///   is ready.
    /// - `Ok(None)` when the kernel reports Landlock is unsupported or blocked by seccomp policy
    ///   (`ENOSYS` / `EOPNOTSUPP` / `EPERM` / `EACCES`) or reports an ABI version below
    ///   [`super::MIN_WORKSPACE_SANDBOX_LANDLOCK_ABI`], so callers fail closed cleanly to the
    ///   static command verifier.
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
        if abi_version < super::MIN_WORKSPACE_SANDBOX_LANDLOCK_ABI {
            tracing::debug!(
                abi_version,
                min_abi = super::MIN_WORKSPACE_SANDBOX_LANDLOCK_ABI,
                "Linux Landlock ABI version is below minimum required for workspace-write sandboxing (ABI >= 3 required for REFER and TRUNCATE); declining OS sandbox to fail closed to static verifier"
            );
            return Ok(None);
        }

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

        // ABI >= 3 (Linux >= 6.2) is enforced above, so both `REFER` and `TRUNCATE` are always
        // handled by the ruleset. Deliberately omit `IOCTL_DEV` (ABI v5) and `handled_access_net`
        // (ABI v4) so PTY/device ioctls and outbound HTTPS/MCP traffic remain unaffected while
        // all out-of-workspace filesystem mutations (including `truncate(2)`) are kernel-denied.
        let handled_access_fs =
            LANDLOCK_ACCESS_FS_V1_ALL | LANDLOCK_ACCESS_FS_REFER | LANDLOCK_ACCESS_FS_TRUNCATE;
        let dir_write_mask =
            DIR_WRITE_MASK_V1 | LANDLOCK_ACCESS_FS_REFER | LANDLOCK_ACCESS_FS_TRUNCATE;
        let char_dev_rw_mask = LANDLOCK_ACCESS_FS_READ_FILE
            | LANDLOCK_ACCESS_FS_WRITE_FILE
            | LANDLOCK_ACCESS_FS_TRUNCATE;
        let pts_dir_mask = LANDLOCK_ACCESS_FS_READ_FILE
            | LANDLOCK_ACCESS_FS_WRITE_FILE
            | LANDLOCK_ACCESS_FS_READ_DIR
            | LANDLOCK_ACCESS_FS_TRUNCATE;

        let ruleset_attr = LandlockRulesetAttr { handled_access_fs };
        #[allow(unsafe_code)]
        // SAFETY: `&raw const ruleset_attr` points to an 8-byte `landlock_ruleset_attr` struct
        // matching Linux UAPI across ABI v1..v8; flags are 0.
        let raw_ruleset_fd = unsafe {
            libc::syscall(
                libc::SYS_landlock_create_ruleset,
                (&raw const ruleset_attr).cast::<libc::c_void>(),
                std::mem::size_of::<LandlockRulesetAttr>() as libc::c_ulong,
                0 as libc::c_ulong,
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

        // 2. Grant workspace/home/tmp read-write access (excluding `MAKE_CHAR` and `MAKE_BLOCK`),
        // opening each canonicalized directory with `O_DIRECTORY | O_NOFOLLOW` to prevent
        // symlink-swap TOCTOU races after canonicalization.
        let dir_rw_mask = READ_ONLY_MASK | dir_write_mask;
        for dir in &canonical_writable_dirs {
            let dir_fd = open_o_path_dir_nofollow(dir)?;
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

        match open_o_path_dir_nofollow(Path::new("/dev/pts")) {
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
            ruleset_fd: Arc::new(ruleset_fd),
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
        // async-signal-safe and touch no Rust allocator or lock state. All variadic arguments are
        // explicitly cast to C word-sized types (`c_ulong` / `c_long`).
        if unsafe {
            libc::prctl(
                libc::PR_SET_NO_NEW_PRIVS,
                1 as libc::c_ulong,
                0 as libc::c_ulong,
                0 as libc::c_ulong,
                0 as libc::c_ulong,
            )
        } != 0
        {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: `ruleset_fd` is guaranteed valid by the caller's safety contract; flags are 0.
        if unsafe {
            libc::syscall(
                libc::SYS_landlock_restrict_self,
                ruleset_fd as libc::c_long,
                0 as libc::c_ulong,
            )
        } != 0
        {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }
}

#[cfg(test)]
mod unit_tests {
    use super::{
        MIN_WORKSPACE_SANDBOX_LANDLOCK_ABI, OsSandboxProbeStatus, probe_status_for_landlock_abi,
    };

    #[test]
    fn landlock_probe_requires_abi_v3_or_higher() {
        assert_eq!(MIN_WORKSPACE_SANDBOX_LANDLOCK_ABI, 3);
        assert_eq!(
            probe_status_for_landlock_abi(None),
            OsSandboxProbeStatus::Unavailable
        );
        assert_eq!(
            probe_status_for_landlock_abi(Some(0)),
            OsSandboxProbeStatus::Unavailable
        );
        assert_eq!(
            probe_status_for_landlock_abi(Some(1)),
            OsSandboxProbeStatus::Unavailable
        );
        assert_eq!(
            probe_status_for_landlock_abi(Some(2)),
            OsSandboxProbeStatus::Unavailable
        );
        assert_eq!(
            probe_status_for_landlock_abi(Some(3)),
            OsSandboxProbeStatus::Supported { abi_version: 3 }
        );
        assert_eq!(
            probe_status_for_landlock_abi(Some(5)),
            OsSandboxProbeStatus::Supported { abi_version: 5 }
        );
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use std::io;
    use std::os::unix::fs::symlink;
    use std::path::{Path, PathBuf};
    use std::process::Command;

    use super::{
        MIN_WORKSPACE_SANDBOX_LANDLOCK_ABI, OsSandboxProbeStatus,
        linux::{is_landlock_unsupported_errno, open_o_path_dir_nofollow},
        prepare_linux_landlock_workspace_sandbox, probe_os_sandbox,
    };

    #[test]
    fn landlock_unsupported_errno_classifies_seccomp_and_unsupported_separately_from_hard_errors() {
        for errno in [libc::ENOSYS, libc::EOPNOTSUPP, libc::EPERM, libc::EACCES] {
            assert!(
                is_landlock_unsupported_errno(errno),
                "errno {errno} should be treated as Landlock unsupported/blocked"
            );
        }
        for errno in [libc::EINVAL, libc::EBADF, libc::ELOOP] {
            assert!(
                !is_landlock_unsupported_errno(errno),
                "errno {errno} should remain a hard error"
            );
        }
    }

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
    fn open_o_path_dir_nofollow_rejects_symlinks_and_files() {
        let root = tempfile::tempdir().expect("tempdir");
        let base = std::fs::canonicalize(root.path()).expect("canonicalize tempdir");
        let real_dir = base.join("real_dir");
        let real_child = real_dir.join("real_child");
        let link_dir = base.join("link_dir");
        let via_link_child = link_dir.join("real_child");
        let reg_file = base.join("reg_file");
        std::fs::create_dir_all(&real_child).expect("create real_dir/real_child");
        symlink(&real_dir, &link_dir).expect("create symlink");
        std::fs::write(&reg_file, "hello").expect("write file");

        assert!(
            open_o_path_dir_nofollow(&real_dir).is_ok(),
            "real directory must open with O_DIRECTORY | O_NOFOLLOW"
        );
        assert!(
            open_o_path_dir_nofollow(&real_child).is_ok(),
            "nested real directory must open when every component is a real directory"
        );

        let final_sym_err = open_o_path_dir_nofollow(&link_dir)
            .expect_err("final-component symlink must fail O_DIRECTORY | O_NOFOLLOW");
        assert!(
            matches!(
                final_sym_err.raw_os_error(),
                Some(libc::ELOOP) | Some(libc::ENOTDIR)
            ),
            "expected ELOOP or ENOTDIR for final-component symlink, got {final_sym_err:?}"
        );

        let ancestor_sym_err = open_o_path_dir_nofollow(&via_link_child)
            .expect_err("intermediate ancestor symlink must fail component-wise openat");
        assert!(
            matches!(
                ancestor_sym_err.raw_os_error(),
                Some(libc::ELOOP) | Some(libc::ENOTDIR)
            ),
            "expected ELOOP or ENOTDIR for intermediate ancestor symlink, got {ancestor_sym_err:?}"
        );

        let file_err =
            open_o_path_dir_nofollow(&reg_file).expect_err("regular file must fail O_DIRECTORY");
        assert_eq!(file_err.raw_os_error(), Some(libc::ENOTDIR));

        let rel_err = open_o_path_dir_nofollow(Path::new("relative/dir"))
            .expect_err("relative path must be rejected");
        assert_eq!(rel_err.kind(), io::ErrorKind::InvalidInput);

        let parent_err = open_o_path_dir_nofollow(&real_dir.join("../real_dir"))
            .expect_err("path containing `..` must be rejected");
        assert_eq!(parent_err.kind(), io::ErrorKind::InvalidInput);
    }

    #[test]
    fn landlock_ruleset_fd_has_cloexec_set() {
        let OsSandboxProbeStatus::Supported { abi_version } = probe_os_sandbox() else {
            return;
        };
        assert!(abi_version >= MIN_WORKSPACE_SANDBOX_LANDLOCK_ABI);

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
        prepared.apply_to_command(&mut cmd);
        drop(prepared);

        let child = cmd.spawn().expect("spawn sandboxed sh");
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

    #[test]
    fn landlock_workspace_sandbox_allows_cross_dir_move_and_blocks_outside_truncate() {
        let OsSandboxProbeStatus::Supported { abi_version } = probe_os_sandbox() else {
            return;
        };
        assert!(abi_version >= MIN_WORKSPACE_SANDBOX_LANDLOCK_ABI);

        let root = tempfile::tempdir().expect("tempdir");
        let workspace = root.path().join("workspace");
        let tmpdir = root.path().join("tmpdir");
        let outside = root.path().join("outside");
        std::fs::create_dir(&workspace).expect("create workspace");
        std::fs::create_dir(&tmpdir).expect("create tmpdir");
        std::fs::create_dir(&outside).expect("create outside");

        let outside_existing = outside.join("existing.txt");
        let original_contents = "do-not-truncate-outside-content\n";
        std::fs::write(&outside_existing, original_contents).expect("write outside existing.txt");

        let prepared =
            prepare_linux_landlock_workspace_sandbox(&[workspace.clone(), tmpdir.clone()])
                .expect("prepare landlock")
                .expect("landlock ABI >= 3 supported");

        let script = r#"
set -eu
export LC_ALL=C
WS="$1"
OUT="$2"

# 1. Cross-directory file move inside the writable workspace requires LANDLOCK_ACCESS_FS_REFER
#    (ABI >= 2) and must succeed while preserving file contents.
mkdir -p "$WS/dir_a" "$WS/dir_b"
echo "ok" > "$WS/dir_a/f.txt"
mv "$WS/dir_a/f.txt" "$WS/dir_b/f.txt"

# 2. Truncating an existing pre-populated file outside the workspace via shell redirection
#    (`O_WRONLY | O_TRUNC`) must fail with EACCES / Permission denied.
if (: > "$OUT/existing.txt") 2>"$WS/err_colon_trunc.txt"; then
    echo "FAIL: truncated existing outside file via shell redirection" >&2
    exit 20
fi
grep -qi "permission denied" "$WS/err_colon_trunc.txt"

# 3. Direct truncate(2) syscall via `truncate -s 0` specifically exercises
#    LANDLOCK_ACCESS_FS_TRUNCATE (ABI >= 3) and must also fail with Permission denied.
if command -v truncate >/dev/null 2>&1; then
    if truncate -s 0 "$OUT/existing.txt" 2>"$WS/err_syscall_trunc.txt"; then
        echo "FAIL: truncate(2) succeeded on existing outside file" >&2
        exit 21
    fi
    grep -qi "permission denied" "$WS/err_syscall_trunc.txt"
fi
"#;

        let mut cmd = Command::new("/bin/sh");
        cmd.args([
            "-c",
            script,
            "_",
            workspace.to_str().expect("utf8 workspace"),
            outside.to_str().expect("utf8 outside"),
        ]);
        prepared.apply_to_command(&mut cmd);
        drop(prepared);

        let child = cmd.spawn().expect("spawn sandboxed sh");
        let output = child.wait_with_output().expect("wait for sandboxed sh");
        assert!(
            output.status.success(),
            "sandboxed sh failed (status={:?}): stdout={}, stderr={}",
            output.status,
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );

        assert!(
            !workspace.join("dir_a/f.txt").exists(),
            "source file must have been moved out of dir_a"
        );
        assert_eq!(
            std::fs::read_to_string(workspace.join("dir_b/f.txt")).expect("read moved file"),
            "ok\n"
        );
        assert_eq!(
            std::fs::read_to_string(&outside_existing).expect("read outside existing.txt"),
            original_contents,
            "outside file contents must remain completely intact after blocked truncation attempts"
        );
    }
}
