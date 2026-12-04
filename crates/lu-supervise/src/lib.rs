//! Harness supervision: a child in its own process group or transient systemd
//! scope, timeouts, idle-output timeout, SIGTERM then SIGKILL, capped output.
//!
//! The child is started directly, never through a shell, with an explicit
//! environment. It runs in its own process group so that stopping it ends the
//! whole tree, not just the direct child; a transient scope is added when a
//! systemd manager is reachable. Output is handed over as raw bytes and is never
//! decoded or trimmed here; the caller is responsible for treating it as
//! untrusted.
//!
//! The implementation is Unix-specific: it relies on process groups and signals.
//! On other targets the crate is empty.
//!
//! A process group does not contain a child that calls `setsid` or `setpgid`, and
//! a scope is best effort. Callers that need containment still run the agent
//! under a service manager that ends the whole control group on stop.
#![cfg(unix)]

mod command;
mod harness;
mod limits;
mod output;
mod running;
mod scope;

pub use command::CommandSpec;
pub use harness::{harness_command, HarnessCommandContext, InvalidArgument, CONTEXT_WARNING};
pub use limits::Limits;
pub use output::{OutputChunk, Stream};
pub use running::{process_alive, process_identity, stop_orphan, Outcome, Running, Supervisor};
pub use scope::{active as scope_active, main_pid as scope_main_pid, ScopeInfo};
