//! Attaching a harness to a transient systemd scope.
//!
//! The harness is still started directly. Once it has a pid, a scope unit is
//! requested for that pid when a systemd manager is reachable. If the request
//! fails, the harness keeps its own process group and is stopped by signals as
//! before. Scopes are an enhancement, never a requirement for supervision.
//!
//! All manager calls are best effort: they log nothing here and return failure
//! to the caller, which decides whether to continue with the process group.

use std::path::Path;
use std::process::{Command, Stdio};

/// A transient scope that owns a harness process.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScopeInfo {
    /// The generated systemd unit name.
    pub unit: String,
    /// Whether the unit belongs to the user manager rather than the system manager.
    pub user: bool,
}

/// True when a systemd manager looks reachable.
pub fn available() -> bool {
    if Path::new("/run/systemd/system").is_dir() {
        return true;
    }
    std::env::var_os("XDG_RUNTIME_DIR")
        .is_some_and(|dir| Path::new(&dir).join("systemd").join("private").exists())
}

fn user_manager() -> bool {
    !Path::new("/run/systemd/system").is_dir()
        && std::env::var_os("XDG_RUNTIME_DIR")
            .is_some_and(|dir| Path::new(&dir).join("systemd").join("private").exists())
}

fn unit_name(pid: u32) -> String {
    format!("lu-harness-{pid}")
}

fn command(info: &ScopeInfo, action: &[&str]) -> Command {
    let mut command = Command::new("systemctl");
    if info.user {
        command.arg("--user");
    }
    command.args(action).arg(&info.unit);
    command.stdin(Stdio::null());
    command.stdout(Stdio::null());
    command.stderr(Stdio::null());
    command
}

/// Asks systemd to move `pid` into a new transient scope.
///
/// Returns `None` when no manager is reachable or the request is refused. The
/// caller must keep using process-group signals when this returns `None`.
pub fn attach(pid: u32) -> Option<ScopeInfo> {
    if !available() {
        return None;
    }
    let info = ScopeInfo {
        unit: unit_name(pid),
        user: user_manager(),
    };
    let mut command = Command::new("systemd-run");
    if info.user {
        command.arg("--user");
    }
    command.args(["--scope", "--no-block", "--collect"]);
    command.arg(format!("--unit={}", info.unit));
    command.arg(format!("--pid={pid}"));
    command.stdin(Stdio::null());
    command.stdout(Stdio::null());
    command.stderr(Stdio::null());
    if command.status().ok()?.success() {
        Some(info)
    } else {
        None
    }
}

/// Stops the scope. Called from a detached thread so callers never block on a
/// manager that may be slow or unavailable.
pub fn stop(info: &ScopeInfo) {
    let info = info.clone();
    std::thread::spawn(move || {
        let _ = command(&info, &["stop"]).status();
    });
}

/// Whether the scope unit is still active. Used once before adopting a harness.
pub fn active(info: &ScopeInfo) -> bool {
    command(info, &["is-active", "--quiet"])
        .status()
        .is_ok_and(|status| status.success())
}

/// The scope's main pid, used to reject adoption after pid reuse.
pub fn main_pid(info: &ScopeInfo) -> Option<u32> {
    let mut command = Command::new("systemctl");
    if info.user {
        command.arg("--user");
    }
    command
        .args(["show", "--property=MainPID", "--value"])
        .arg(&info.unit);
    let output = command.output().ok()?;
    if !output.status.success() {
        return None;
    }
    String::from_utf8(output.stdout).ok()?.trim().parse().ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unit_names_are_derived_from_the_pid() {
        assert_eq!(unit_name(42), "lu-harness-42");
    }

    #[test]
    fn unavailable_managers_do_not_attach() {
        // The test host has no systemd manager; the function must fail closed.
        if !available() {
            assert_eq!(attach(std::process::id()), None);
        }
    }
}
