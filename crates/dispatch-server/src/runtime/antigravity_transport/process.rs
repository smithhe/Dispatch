//! Platform-specific process identity checks, group probes, and signal delivery.

#[cfg(unix)]
use std::process::{Command, Stdio};

use super::persistence::PersistedProcessRecord;

/// Reads Linux `/proc/<pid>/stat` returning `(state, pgrp, starttime_ticks)` to detect both
/// zombie/dead processes and OS PID reuse across coordinator restarts without unsafe code.
#[cfg(target_os = "linux")]
pub(super) fn read_linux_proc_stat(pid: u32) -> Option<(char, u32, u64)> {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    // Field 2 (`comm`) is enclosed in `(...)` and may contain spaces or parentheses; locate the
    // final `)` and then index fields starting from field 3 (`state` = index 0).
    let after_comm = stat.rsplit_once(')')?.1;
    let fields: Vec<&str> = after_comm.split_whitespace().collect();
    let state = fields.first()?.chars().next()?;
    // Field 5 (`pgrp`) is index 2 (5 - 3).
    let pgrp = fields.get(2)?.parse::<u32>().ok()?;
    // Field 22 (`starttime`) is index 19 (22 - 3).
    let start_ticks = fields.get(19)?.parse::<u64>().ok()?;
    Some((state, pgrp, start_ticks))
}

#[cfg(target_os = "linux")]
pub(super) fn read_process_start_ticks(pid: u32) -> Option<u64> {
    read_linux_proc_stat(pid).map(|(_, _, ticks)| ticks)
}

#[cfg(not(target_os = "linux"))]
pub(super) fn read_process_start_ticks(_pid: u32) -> Option<u64> {
    None
}

/// Checks whether any non-zombie process still belongs to `pgid` on Linux, verifying that
/// surviving group members have `start_ticks >= expected_leader_ticks`.
#[cfg(target_os = "linux")]
pub(super) fn probe_live_group_members(pgid: u32, expected_leader_ticks: u64) -> RestartProbe {
    let Ok(entries) = std::fs::read_dir("/proc") else {
        return RestartProbe::Unknown(format!(
            "failed to read /proc while verifying descendants in process group {pgid}"
        ));
    };
    let mut saw_live = false;
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name_str) = name.to_str() else {
            continue;
        };
        let Ok(pid) = name_str.parse::<u32>() else {
            continue;
        };
        if let Some((state, proc_pgrp, member_ticks)) = read_linux_proc_stat(pid)
            && proc_pgrp == pgid
            && !matches!(state, 'Z' | 'X')
        {
            if member_ticks < expected_leader_ticks {
                return RestartProbe::PidReused;
            }
            saw_live = true;
        }
    }
    if saw_live {
        RestartProbe::Running
    } else {
        RestartProbe::Exited
    }
}

/// Non-reaping liveness check for a managed process group whose leader has NOT yet been reaped.
/// Because the leader is still un-reaped (either alive or a zombie), POSIX guarantees `pgid`
/// remains pinned to our process group and cannot be recycled by the OS.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(not(unix), allow(dead_code))]
pub(super) enum UnreapedGroupProbe {
    /// Leader itself is still alive (non-zombie).
    LeaderAlive,
    /// Leader has exited (zombie) while at least one other member (live or zombie awaiting
    /// PID 1 reap) remains in `pgid`. Keeping the leader unreaped pins `pgid` so `SIGTERM` /
    /// `SIGKILL` to `-pgid` remains safe.
    LeaderZombieGroupAlive,
    /// Leader has exited (zombie) and no other members remain in `pgid`; safe to reap the leader
    /// now and confirm `kill -0 -pgid == ESRCH`.
    ReadyToReap,
    /// Non-reaping inspection is unavailable (non-Unix, `/proc` unreadable, or `ps` unavailable).
    Unavailable,
}

/// Returns `true` only when an unreaped process-group leader may safely be reaped via
/// `try_wait()` prior to `SIGKILL` delivery.
///
/// On Unix, reaping an unreaped leader via `try_wait()` is an irreversible one-way door that
/// unpins `pgid` in the kernel process table: if any descendant survives in that process group,
/// `pgid` can be recycled by the OS and every subsequent `SIGTERM`/`SIGKILL` attempt must fail
/// closed (`Unknown`). Therefore, on Unix this returns `true` ONLY when non-reaping inspection
/// positively confirms [`self::UnreapedGroupProbe::ReadyToReap`] (leader is a zombie with zero remaining
/// group members), and returns `false` for `LeaderAlive`, `LeaderZombieGroupAlive`, and
/// `Unavailable`. On non-Unix targets there are no POSIX process groups, so `try_wait()` is always
/// allowed.
pub(super) fn can_reap_unreaped_leader(probe: UnreapedGroupProbe) -> bool {
    #[cfg(not(unix))]
    {
        let _ = probe;
        true
    }
    #[cfg(unix)]
    {
        matches!(probe, UnreapedGroupProbe::ReadyToReap)
    }
}

#[cfg(any(all(unix, not(target_os = "linux")), test))]
pub(super) fn parse_ps_group_probe_output(pgid: u32, stdout: &str) -> UnreapedGroupProbe {
    if pgid == 0 {
        return UnreapedGroupProbe::Unavailable;
    }
    let mut leader_is_zombie: Option<bool> = None;
    let mut has_other_member = false;
    for line in stdout.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let mut parts = trimmed.split_whitespace();
        let (Some(pid_str), Some(row_pgid_str), Some(stat), None) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            return UnreapedGroupProbe::Unavailable;
        };
        let (Ok(pid), Ok(row_pgid)) = (pid_str.parse::<u32>(), row_pgid_str.parse::<u32>()) else {
            return UnreapedGroupProbe::Unavailable;
        };
        if row_pgid != pgid {
            continue;
        }
        if pid == pgid {
            if leader_is_zombie.is_some() {
                return UnreapedGroupProbe::Unavailable;
            }
            leader_is_zombie = Some(stat.contains('Z'));
        } else {
            has_other_member = true;
        }
    }
    match leader_is_zombie {
        Some(false) => UnreapedGroupProbe::LeaderAlive,
        Some(true) if has_other_member => UnreapedGroupProbe::LeaderZombieGroupAlive,
        Some(true) => UnreapedGroupProbe::ReadyToReap,
        None => UnreapedGroupProbe::Unavailable,
    }
}

#[cfg(target_os = "linux")]
pub(super) fn probe_unreaped_group_state(
    pgid: u32,
    start_ticks: Option<u64>,
) -> UnreapedGroupProbe {
    let Some(expected_ticks) = start_ticks else {
        return UnreapedGroupProbe::Unavailable;
    };
    let Some((state, proc_pgrp, actual_ticks)) = read_linux_proc_stat(pgid) else {
        return UnreapedGroupProbe::Unavailable;
    };
    if actual_ticks != expected_ticks || proc_pgrp != pgid {
        return UnreapedGroupProbe::Unavailable;
    }
    if !matches!(state, 'Z' | 'X') {
        return UnreapedGroupProbe::LeaderAlive;
    }
    let Ok(entries) = std::fs::read_dir("/proc") else {
        return UnreapedGroupProbe::Unavailable;
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name_str) = name.to_str() else {
            continue;
        };
        let Ok(pid) = name_str.parse::<u32>() else {
            continue;
        };
        if pid == pgid {
            continue;
        }
        if let Some((_, member_pgrp, member_ticks)) = read_linux_proc_stat(pid)
            && member_pgrp == pgid
        {
            if member_ticks < expected_ticks {
                return UnreapedGroupProbe::Unavailable;
            }
            return UnreapedGroupProbe::LeaderZombieGroupAlive;
        }
    }
    UnreapedGroupProbe::ReadyToReap
}

#[cfg(all(unix, not(target_os = "linux")))]
pub(super) fn probe_unreaped_group_state(
    pgid: u32,
    _start_ticks: Option<u64>,
) -> UnreapedGroupProbe {
    if pgid == 0 {
        return UnreapedGroupProbe::Unavailable;
    }
    let output = match Command::new("ps")
        .args(["-A", "-o", "pid=,pgid=,stat="])
        .env("LC_ALL", "C")
        .env("LANG", "C")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .output()
    {
        Ok(out) if out.status.success() => out,
        _ => return UnreapedGroupProbe::Unavailable,
    };
    let stdout = String::from_utf8_lossy(&output.stdout);
    parse_ps_group_probe_output(pgid, &stdout)
}

#[cfg(not(unix))]
pub(super) fn probe_unreaped_group_state(
    _pgid: u32,
    _start_ticks: Option<u64>,
) -> UnreapedGroupProbe {
    UnreapedGroupProbe::Unavailable
}

#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
pub(super) enum RestartProbe {
    Running,
    Exited,
    PidReused,
    Unknown(String),
}

pub(super) fn probe_persisted_process(record: &PersistedProcessRecord) -> RestartProbe {
    let Some(expected) = record.start_ticks else {
        // Without a process start-time anchor, only confirm exit if the PGID is demonstrably
        // gone; never report `Running` or signal an unverified PGID.
        return match signal_process_group(record.pgid, "0") {
            Some(false) => RestartProbe::Exited,
            Some(true) => RestartProbe::Unknown(format!(
                "cannot verify identity of process group {} without start_ticks anchor",
                record.pgid
            )),
            None => RestartProbe::Unknown(format!("failed to probe process group {}", record.pgid)),
        };
    };

    #[cfg(target_os = "linux")]
    {
        if let Some((state, proc_pgrp, actual)) = read_linux_proc_stat(record.leader_pid) {
            if actual != expected || proc_pgrp != record.pgid {
                return match signal_process_group(record.pgid, "0") {
                    Some(false) => RestartProbe::Exited,
                    Some(true) => RestartProbe::PidReused,
                    None => RestartProbe::Unknown(format!(
                        "failed to probe process group {} after PID reuse check",
                        record.pgid
                    )),
                };
            }
            if matches!(state, 'Z' | 'X') {
                return probe_live_group_members(record.pgid, expected);
            }
            return RestartProbe::Running;
        }

        // Leader process has already exited and been reaped. Only confirm exit if the entire
        // process group is gone; if any process still exists in `record.pgid`, fail closed so we
        // never signal an unrelated process group after PGID reuse.
        match signal_process_group(record.pgid, "0") {
            Some(false) => RestartProbe::Exited,
            Some(true) => RestartProbe::Unknown(format!(
                "leader PID {} exited and remaining members of process group {} cannot be positively verified",
                record.leader_pid, record.pgid
            )),
            None => RestartProbe::Unknown(format!("failed to probe process group {}", record.pgid)),
        }
    }

    #[cfg(not(target_os = "linux"))]
    {
        let _ = expected;
        match signal_process_group(record.pgid, "0") {
            Some(false) => RestartProbe::Exited,
            Some(true) => RestartProbe::Unknown(format!(
                "cannot positively verify process group {} identity on this platform",
                record.pgid
            )),
            None => RestartProbe::Unknown(format!("failed to probe process group {}", record.pgid)),
        }
    }
}

/// Probes a persisted process group whose identity has ALREADY been verified at the start of a
/// `SIGTERM`/`SIGKILL` cancellation sequence. Unlike a cold probe, if `leader_pid` has already
/// exited and been reaped by PID 1 while a descendant is still shutting down, this delegates to
/// `probe_live_group_members` on Linux (handling unreaped zombie descendants and verifying
/// `start_ticks`) rather than aborting with `Unknown` or timing out on zombies.
pub(super) fn probe_verified_cancelling_group(record: &PersistedProcessRecord) -> RestartProbe {
    #[cfg(target_os = "linux")]
    if let Some(expected) = record.start_ticks {
        if let Some((state, proc_pgrp, actual)) = read_linux_proc_stat(record.leader_pid) {
            if actual != expected || proc_pgrp != record.pgid {
                return match signal_process_group(record.pgid, "0") {
                    Some(false) => RestartProbe::Exited,
                    Some(true) => RestartProbe::PidReused,
                    None => RestartProbe::Unknown(format!(
                        "failed to probe process group {} during kill verification",
                        record.pgid
                    )),
                };
            }
            if matches!(state, 'Z' | 'X') {
                return probe_live_group_members(record.pgid, expected);
            }
            return RestartProbe::Running;
        }
        return match signal_process_group(record.pgid, "0") {
            Some(false) => RestartProbe::Exited,
            Some(true) => probe_live_group_members(record.pgid, expected),
            None => RestartProbe::Unknown(format!(
                "unable to verify persisted process group {} termination",
                record.pgid
            )),
        };
    }

    match signal_process_group(record.pgid, "0") {
        Some(false) => RestartProbe::Exited,
        Some(true) => RestartProbe::Running,
        None => RestartProbe::Unknown(format!(
            "unable to verify persisted process group {} termination",
            record.pgid
        )),
    }
}

/// Classifies the exit status and `LC_ALL=C` stderr of `kill -<sig> -<pgid>` with strict
/// fail-closed semantics:
/// - `Some(true)` only when exit code is `0` (signal delivered / process group alive).
/// - `Some(false)` only when exit code is `1` and stderr positively confirms `No such process`
///   (`ESRCH`), never treating `EPERM`, signal termination, or shell errors as confirmed exit.
/// - `None` (`Unknown`) for all other error cases.
pub(crate) fn classify_kill_output(code: Option<i32>, stderr: &str) -> Option<bool> {
    match code {
        Some(0) => Some(true),
        Some(1) if stderr.to_ascii_lowercase().contains("no such process") => Some(false),
        _ => None,
    }
}

#[cfg(unix)]
pub(super) fn signal_process_group(pgid: u32, signal: &'static str) -> Option<bool> {
    if pgid == 0 {
        return None;
    }
    let script = match signal {
        "0" => "kill -0 \"-$1\"",
        "TERM" => "kill -TERM \"-$1\"",
        "KILL" => "kill -KILL \"-$1\"",
        _ => return None,
    };
    let output = Command::new("/bin/sh")
        .args(["-c", script, "_", &pgid.to_string()])
        .env("LC_ALL", "C")
        .env("LANG", "C")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .output()
        .ok()?;
    let stderr = String::from_utf8_lossy(&output.stderr);
    classify_kill_output(output.status.code(), &stderr)
}

#[cfg(not(unix))]
pub(super) fn signal_process_group(_pgid: u32, _signal: &'static str) -> Option<bool> {
    None
}
