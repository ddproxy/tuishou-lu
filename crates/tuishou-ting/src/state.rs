//! Local record of the one harness this agent is running.
//!
//! The file lives beside the agent's work directory, never inside it, so startup
//! workspace cleanup cannot remove it. It contains no credentials: only the job
//! spec, the assigned choices, dependency apply results and the process record
//! needed to re-adopt a still-running harness.

use std::fs::{self, DirBuilder, OpenOptions};
use std::io;
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use lu_proto::{JobId, JobSpec};
use lu_supervise::ScopeInfo;
use serde::{Deserialize, Serialize};

use crate::AppliedInput;

/// The scope recorded for a harness, as local state only.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct SavedScope {
    pub(crate) unit: String,
    pub(crate) user: bool,
}

impl SavedScope {
    pub(crate) fn from_scope(scope: &ScopeInfo) -> Self {
        Self {
            unit: scope.unit.clone(),
            user: scope.user,
        }
    }

    pub(crate) fn to_scope(&self) -> ScopeInfo {
        ScopeInfo {
            unit: self.unit.clone(),
            user: self.user,
        }
    }
}

/// Everything needed to re-adopt a harness without a wire or store-schema change.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct SavedRun {
    pub(crate) job_id: String,
    pub(crate) epoch: u64,
    pub(crate) spec: JobSpec,
    pub(crate) model: Option<String>,
    pub(crate) provider: Option<String>,
    pub(crate) applied_inputs: Vec<AppliedInput>,
    /// Whole milliseconds since the Unix epoch when the harness was spawned.
    pub(crate) started_millis: u64,
    pub(crate) cwd: PathBuf,
    pub(crate) task_file: PathBuf,
    pub(crate) log_file: PathBuf,
    pub(crate) offset: u64,
    pub(crate) pid: u32,
    pub(crate) pgid: u32,
    /// From `process_identity`; absent in records that cannot prove which process `pid` is.
    #[serde(default)]
    pub(crate) identity: Option<String>,
    pub(crate) scope: Option<SavedScope>,
}

impl SavedRun {
    pub(crate) fn job_id(&self) -> Option<JobId> {
        JobId::parse(&self.job_id).ok()
    }

    pub(crate) fn elapsed(&self) -> Duration {
        let now = now_millis();
        Duration::from_millis(now.saturating_sub(self.started_millis))
    }
}

/// Reads and writes harness state under the agent's state directory.
#[derive(Debug, Clone)]
pub(crate) struct StateStore {
    root: PathBuf,
}

impl StateStore {
    pub(crate) fn new(work_dir: &Path) -> Self {
        let root = work_dir
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or(work_dir)
            .join("harness-state");
        Self { root }
    }

    pub(crate) fn prepare(&self) -> io::Result<()> {
        let mut builder = DirBuilder::new();
        builder.recursive(true).mode(0o700).create(&self.root)?;
        let meta = fs::symlink_metadata(&self.root)?;
        if meta.file_type().is_symlink() || !meta.is_dir() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "harness state path is not a real directory",
            ));
        }
        Ok(())
    }

    pub(crate) fn log_path(&self, job_id: &JobId) -> PathBuf {
        self.root.join(format!("{}.log", job_id.as_str()))
    }

    fn state_path(&self, job_id: &JobId) -> PathBuf {
        self.root.join(format!("{}.json", job_id.as_str()))
    }

    pub(crate) fn save(&self, run: &SavedRun) -> io::Result<()> {
        let Some(job_id) = run.job_id() else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid job id in harness state",
            ));
        };
        let path = self.state_path(&job_id);
        let bytes = serde_json::to_vec(run)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
        atomic_write(&path, &bytes)
    }

    pub(crate) fn load_all(&self) -> Vec<SavedRun> {
        let Ok(entries) = fs::read_dir(&self.root) else {
            return Vec::new();
        };
        let mut runs = Vec::new();
        for entry in entries.flatten() {
            let path = entry.path();
            if path.extension().and_then(|ext| ext.to_str()) != Some("json") {
                continue;
            }
            let Ok(run) = serde_json::from_slice::<SavedRun>(&fs::read(&path).unwrap_or_default())
            else {
                continue;
            };
            if run.job_id().is_some() {
                runs.push(run);
            }
        }
        runs.sort_by(|a, b| a.job_id.cmp(&b.job_id));
        runs
    }

    pub(crate) fn remove(&self, job_id: &JobId) {
        let _ = fs::remove_file(self.state_path(job_id));
        let _ = fs::remove_file(self.log_path(job_id));
        let mut status = self.log_path(job_id);
        status.set_extension("status");
        let _ = fs::remove_file(status);
    }
}

/// Deletes a run's state when the job ends, unless a test detaches it to
/// simulate an agent that stops without completing the harness.
pub(crate) struct StateGuard {
    store: StateStore,
    job_id: JobId,
    armed: bool,
}

impl StateGuard {
    pub(crate) fn new(store: StateStore, job_id: JobId) -> Self {
        Self {
            store,
            job_id,
            armed: true,
        }
    }

    pub(crate) fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for StateGuard {
    fn drop(&mut self) {
        if self.armed {
            self.store.remove(&self.job_id);
        }
    }
}

fn now_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_millis() as u64)
}

fn atomic_write(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let unique = now_millis();
    let temp = path.with_extension(format!("json.tmp-{unique}-{id}", id = std::process::id()));
    let mut options = OpenOptions::new();
    options.create_new(true).write(true).mode(0o600);
    let mut file = options.open(&temp)?;
    use std::io::Write;
    file.write_all(bytes)?;
    file.sync_all()?;
    drop(file);
    fs::rename(&temp, path)?;
    if let Some(parent) = path.parent() {
        let _ = fs::set_permissions(parent, fs::Permissions::from_mode(0o700));
    }
    Ok(())
}
