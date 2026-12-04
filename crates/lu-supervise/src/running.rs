use std::io::ErrorKind;
use std::os::unix::fs::DirBuilderExt;
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::ExitStatus;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rustix::process::{kill_process_group, Pid, Signal};
use tokio::fs::File as AsyncFile;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use tokio::process::{Child, ChildStderr, ChildStdin, ChildStdout};
use tokio::sync::{mpsc, oneshot, Notify};
use tokio::task::JoinHandle;

use crate::command::{build, open_log, CommandSpec};
use crate::limits::Limits;
use crate::output::{OutputChunk, OutputState, Stream, MAX_CHUNK};

/// Output buffered between a pipe reader and a slow consumer. Small on purpose:
/// it bounds memory, and the reader waits when it is full.
const CHANNEL_CAPACITY: usize = 16;

/// How often an adopted run checks whether the harness is still alive.
const ADOPT_POLL: Duration = Duration::from_millis(100);

/// How long a pipe reader may remain after its run ends before it is aborted.
const READER_DRAIN: Duration = Duration::from_millis(500);

/// How long a log file tailer may make no progress after its run ends.
const FILE_STALL: Duration = Duration::from_secs(30);

/// Records a file-backed harness's exit status from a process that outlives its supervisor.
/// Signals are caught, not ignored, so the harness still receives their default action.
const RECORDER: &str = r#"trap : HUP INT TERM
status=$1
limit=$2
shift 2
record() { printf '%s' "$1" >"$status.tmp" && command -p mv -f "$status.tmp" "$status"; }
command -v "$1" >/dev/null || { record "spawn-failed $1 was not found"; exit 127; }
{
  trap : HUP INT TERM
  started=$(command -p date +%s)
  if command -p timeout --foreground 30 true 2>/dev/null; then
    command -p timeout --foreground -k 10 "$limit" "$@"
  else
    "$@"
  fi
  code=$?
  ran=$(($(command -p date +%s) - started))
  case $code in
    124 | 137) [ "$ran" -ge "$limit" ] && record wall-timeout || record "exited $code" ;;
    *) record "exited $code" ;;
  esac
  # Ends whatever the harness left behind when no supervisor is there to do it.
  (command -p sleep 30; kill -s KILL 0) >/dev/null 2>&1 &
} 2>&1 | { trap '' HUP INT TERM; command -p cat; }"#;

/// How far past the supervisor's own wall timeout the recorder's backstop fires.
const BACKSTOP_MARGIN: Duration = Duration::from_secs(60);

fn recorded(spec: &CommandSpec, limits: &Limits) -> CommandSpec {
    let Some(log) = &spec.log_file else {
        return spec.clone();
    };
    let mut wrapped = spec.clone();
    wrapped.program = PathBuf::from("/bin/sh");
    wrapped.args = vec!["-c".into(), RECORDER.into(), "lu-harness".into()];
    wrapped.args.push(status_path(log).into_os_string());
    let backstop = limits.wall_timeout.saturating_add(BACKSTOP_MARGIN);
    wrapped.args.push(backstop.as_secs().to_string().into());
    wrapped.args.push(spec.program.clone().into_os_string());
    wrapped.args.extend(spec.args.iter().cloned());
    wrapped
}

/// How a supervised process ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome {
    /// The process exited normally with this code.
    Exited(i32),
    /// The process was killed by this signal.
    Signalled(i32),
    /// The wall-clock timeout fired.
    WallTimeout,
    /// The process produced no output for the idle-output timeout.
    IdleTimeout,
    /// [`Running::stop`] was called and the group was ended.
    Stopped,
    /// More than [`Limits::max_output_bytes`] was produced.
    OutputLimit,
    /// The process could not be started (or reaped) at all.
    SpawnFailed(String),
}

/// Starts and supervises harness processes.
pub struct Supervisor;

impl Supervisor {
    /// Starts `spec` under `limits` in its own process group.
    ///
    /// A spawn failure is not an error here: it is reported by the returned
    /// [`Running::wait`] as [`Outcome::SpawnFailed`]. When `spec` names a log
    /// file, a `/bin/sh` recorder pipes output there (so `>/dev/stderr` cannot truncate it)
    /// and saves the exit status for adoption, where a signal death reads as `128 + n`.
    pub fn spawn(spec: CommandSpec, limits: Limits) -> Running {
        let stdin_bytes = spec.stdin.clone();
        let (stdout, stderr) = match open_log(&spec) {
            Ok(stdio) => stdio,
            Err(error) => return failed(error.to_string()),
        };
        if let Some(log) = &spec.log_file {
            let _ = std::fs::remove_file(status_path(log));
        }
        let mut command = build(&recorded(&spec, &limits), stdout, stderr);
        let (out_tx, out_rx) = mpsc::channel::<OutputChunk>(CHANNEL_CAPACITY);
        let control = Arc::new(Control::default());

        match command.spawn() {
            Ok(mut child) => {
                let pid = child.id();
                let pgid = pid
                    .and_then(|id| i32::try_from(id).ok())
                    .and_then(Pid::from_raw);
                let stdout = child.stdout.take();
                let stderr = child.stderr.take();
                let stdin = child.stdin.take();
                let (trip_tx, trip_rx) = mpsc::unbounded_channel();
                let (outcome_tx, outcome_rx) = oneshot::channel();
                match (pid, pgid) {
                    (Some(pid), Some(pgid)) => {
                        let max_output_bytes = limits.max_output_bytes;
                        let log_file = spec.log_file.clone();
                        let log_path = log_file.clone();
                        let status_file = log_file.as_deref().map(status_path);
                        let log_offset = Arc::new(AtomicU64::new(0));
                        let done = Arc::new(AtomicBool::new(false));
                        let job = Job {
                            child,
                            pid,
                            pgid,
                            limits,
                            control: Arc::clone(&control),
                            state: Arc::new(OutputState::new(max_output_bytes)),
                            out_tx,
                            trip_tx,
                            trip_rx,
                            outcome_tx,
                            stdout,
                            stderr,
                            stdin,
                            stdin_bytes,
                            log_file,
                            log_path,
                            status_file,
                            log_offset: Arc::clone(&log_offset),
                            done: Arc::clone(&done),
                        };
                        tokio::spawn(supervise(job));
                        Running {
                            out_rx: Some(out_rx),
                            outcome_rx: Some(outcome_rx),
                            outcome: None,
                            control,
                            pid: Some(pid),
                            pgid: Some(pgid),
                            log_file: spec.log_file,
                            finished: false,
                            detached: false,
                        }
                    }
                    _ => {
                        // No pid means no process group to signal; treat it as a failure.
                        drop(child);
                        let _ = outcome_tx
                            .send(Outcome::SpawnFailed("spawned child has no pid".to_owned()));
                        Running {
                            out_rx: Some(out_rx),
                            outcome_rx: Some(outcome_rx),
                            outcome: None,
                            control,
                            pid: None,
                            pgid: None,
                            log_file: None,
                            finished: false,
                            detached: false,
                        }
                    }
                }
            }
            Err(error) => failed(error.to_string()),
        }
    }

    /// Re-adopts a harness started by an earlier supervisor.
    ///
    /// The caller must first prove that the job's epoch is still current and that `identity`,
    /// from [`process_identity`], names the recorded harness. The
    /// adopted handle tails `log_file` from the start, so the caller can resume an
    /// upload exactly, and watches `pid` and `pgid`. Its final status comes from the
    /// sidecar the harness recorder writes.
    pub fn adopt(
        pid: u32,
        pgid: u32,
        identity: String,
        log_file: PathBuf,
        limits: Limits,
    ) -> Running {
        let (out_tx, out_rx) = mpsc::channel::<OutputChunk>(CHANNEL_CAPACITY);
        let control = Arc::new(Control::default());
        let (trip_tx, trip_rx) = mpsc::unbounded_channel();
        let (outcome_tx, outcome_rx) = oneshot::channel();
        let log_offset = Arc::new(AtomicU64::new(0));
        let done = Arc::new(AtomicBool::new(false));
        let max_output_bytes = limits.max_output_bytes;
        let task = Adopted {
            pid,
            pgid,
            identity,
            status_file: status_path(&log_file),
            log_file: log_file.clone(),
            limits,
            control: Arc::clone(&control),
            state: Arc::new(OutputState::new(max_output_bytes)),
            out_tx,
            trip_tx,
            trip_rx,
            outcome_tx,
            log_offset,
            done,
        };
        tokio::spawn(watch_adopted(task));
        Running {
            out_rx: Some(out_rx),
            outcome_rx: Some(outcome_rx),
            outcome: None,
            control,
            pid: Some(pid),
            pgid: u32_to_pid(pgid),
            log_file: Some(log_file),
            finished: false,
            detached: false,
        }
    }
}

fn failed(message: String) -> Running {
    let (_out_tx, out_rx) = mpsc::channel(1);
    Running {
        out_rx: Some(out_rx),
        outcome_rx: None,
        outcome: Some(Outcome::SpawnFailed(message)),
        control: Arc::new(Control::default()),
        pid: None,
        pgid: None,
        log_file: None,
        finished: false,
        detached: false,
    }
}

fn u32_to_pid(id: u32) -> Option<Pid> {
    i32::try_from(id).ok().and_then(Pid::from_raw)
}

/// A handle to a running child.
pub struct Running {
    out_rx: Option<mpsc::Receiver<OutputChunk>>,
    outcome_rx: Option<oneshot::Receiver<Outcome>>,
    outcome: Option<Outcome>,
    control: Arc<Control>,
    pid: Option<u32>,
    pgid: Option<Pid>,
    log_file: Option<PathBuf>,
    finished: bool,
    detached: bool,
}

impl Running {
    /// Takes the merged output stream.
    ///
    /// The first call returns the receiver; later calls return a closed one. If
    /// the receiver is dropped, output is discarded and supervision continues.
    pub fn output(&mut self) -> mpsc::Receiver<OutputChunk> {
        match self.out_rx.take() {
            Some(receiver) => receiver,
            None => closed_channel(),
        }
    }

    /// The harness process id, or `None` when it never started.
    pub fn pid(&self) -> Option<u32> {
        self.pid
    }

    /// The process group id the harness runs in, or `None` when it never started.
    pub fn process_group(&self) -> Option<u32> {
        self.pgid
            .and_then(|pgid| u32::try_from(pgid.as_raw_pid()).ok())
    }

    /// The file-backed output path, when this run can be re-adopted.
    pub fn log_file(&self) -> Option<&Path> {
        self.log_file.as_deref()
    }

    /// Asks the supervisor to end the process group: terminate signal,
    /// grace period, then forced-stop signal.
    pub fn stop(&self) {
        if self.control.reaped.load(Ordering::SeqCst) {
            return;
        }
        self.control.stop.notify_one();
    }

    /// Leaves the harness running when this handle is dropped. Used to simulate
    /// an agent that exits without stopping its harness.
    #[doc(hidden)]
    pub fn detach(&mut self) {
        self.detached = true;
    }

    /// Reports whether the supervisor has reaped the direct child and finished
    /// its own final cleanup.
    #[cfg(test)]
    pub(crate) fn reaped(&self) -> bool {
        self.control.reaped.load(Ordering::SeqCst)
    }

    /// Waits for the run to end. The result is cached, so later calls return it again.
    ///
    /// Waiting without having taken [`Running::output`] discards the output: an unread stream
    /// would fill, stall the pipe readers, and the output and idle limits could never trip.
    pub async fn wait(&mut self) -> Outcome {
        if let Some(outcome) = &self.outcome {
            return outcome.clone();
        }
        drop(self.out_rx.take());
        let outcome = match self.outcome_rx.take() {
            Some(receiver) => receiver.await.unwrap_or_else(|_| {
                Outcome::SpawnFailed("supervisor ended without a result".to_owned())
            }),
            None => Outcome::SpawnFailed("supervisor result already taken".to_owned()),
        };
        self.finished = true;
        self.outcome = Some(outcome.clone());
        outcome
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        // Dropping without waiting must not leave the group running. The
        // supervisor normally does this, but it may already be gone. Once the
        // child has been reaped and the run is over, never signal the group:
        // the process id could have been recycled.
        if self.detached || self.finished || self.control.reaped.load(Ordering::SeqCst) {
            return;
        }
        if let Some(pgid) = self.pgid {
            let _ = kill_process_group(pgid, Signal::KILL);
        }
    }
}

fn closed_channel() -> mpsc::Receiver<OutputChunk> {
    let (tx, rx) = mpsc::channel(1);
    drop(tx);
    rx
}

#[derive(Default)]
struct Control {
    stop: Notify,
    reaped: AtomicBool,
}

/// A reason to end the run that is not the process exiting on its own.
enum Trip {
    Idle,
    OutputLimit,
}

/// The owned state of one supervised run.
struct Job {
    child: Child,
    pid: u32,
    pgid: Pid,
    limits: Limits,
    control: Arc<Control>,
    state: Arc<OutputState>,
    out_tx: mpsc::Sender<OutputChunk>,
    trip_tx: mpsc::UnboundedSender<Trip>,
    trip_rx: mpsc::UnboundedReceiver<Trip>,
    outcome_tx: oneshot::Sender<Outcome>,
    stdout: Option<ChildStdout>,
    stderr: Option<ChildStderr>,
    stdin: Option<ChildStdin>,
    stdin_bytes: Option<Vec<u8>>,
    log_file: Option<PathBuf>,
    log_path: Option<PathBuf>,
    status_file: Option<PathBuf>,
    log_offset: Arc<AtomicU64>,
    done: Arc<AtomicBool>,
}

/// The state of a harness adopted from an earlier supervisor.
struct Adopted {
    pid: u32,
    pgid: u32,
    identity: String,
    status_file: PathBuf,
    log_file: PathBuf,
    limits: Limits,
    control: Arc<Control>,
    state: Arc<OutputState>,
    out_tx: mpsc::Sender<OutputChunk>,
    trip_tx: mpsc::UnboundedSender<Trip>,
    trip_rx: mpsc::UnboundedReceiver<Trip>,
    outcome_tx: oneshot::Sender<Outcome>,
    log_offset: Arc<AtomicU64>,
    done: Arc<AtomicBool>,
}

/// How the wait loop ended.
enum Finish {
    /// The direct child was reaped.
    Status(std::io::Result<ExitStatus>),
    /// The adopted process is gone and its sidecar is available.
    Gone,
    /// Something else asked us to end the run.
    Reason(Outcome),
}

async fn supervise(job: Job) {
    let Job {
        mut child,
        pid: _pid,
        pgid,
        limits,
        control,
        state,
        out_tx,
        trip_tx,
        mut trip_rx,
        outcome_tx,
        stdout,
        stderr,
        stdin,
        stdin_bytes,
        log_file,
        log_path,
        status_file,
        log_offset,
        done,
    } = job;

    let mut readers = Vec::new();
    let mut tailer = None;
    if let (Some(mut pipe), Some(bytes)) = (stdin, stdin_bytes) {
        readers.push(tokio::spawn(async move {
            let _ = pipe.write_all(&bytes).await;
            let _ = pipe.shutdown().await;
        }));
    }
    if let Some(path) = log_file {
        tailer = Some(tokio::spawn(pump_file(
            path,
            out_tx.clone(),
            Arc::clone(&state),
            trip_tx.clone(),
            Arc::clone(&log_offset),
            Arc::clone(&done),
        )));
    } else {
        if let Some(stdout) = stdout {
            readers.push(tokio::spawn(pump(
                stdout,
                Stream::Stdout,
                out_tx.clone(),
                Arc::clone(&state),
                trip_tx.clone(),
            )));
        }
        if let Some(stderr) = stderr {
            readers.push(tokio::spawn(pump(
                stderr,
                Stream::Stderr,
                out_tx.clone(),
                Arc::clone(&state),
                trip_tx.clone(),
            )));
        }
    }
    // Close the output channel once the readers finish.
    drop(out_tx);

    let idle_task = limits
        .idle_output_timeout
        .map(|idle| tokio::spawn(watch_idle(idle, Arc::clone(&state), trip_tx.clone())));
    // Keep one trip sender alive so `trip_rx.recv()` never returns `None` while
    // a pipe can still close: a child that closes stdout is not a stop request.
    let _trip_keepalive = trip_tx;

    let wall = tokio::time::sleep(limits.wall_timeout);
    tokio::pin!(wall);

    let finish = tokio::select! {
        status = wait_harness(&mut child, status_file.as_deref(), pgid) => Finish::Status(status),
        () = &mut wall => Finish::Reason(Outcome::WallTimeout),
        () = control.stop.notified() => Finish::Reason(Outcome::Stopped),
        trip = trip_rx.recv() => Finish::Reason(match trip {
            Some(Trip::Idle) => Outcome::IdleTimeout,
            Some(Trip::OutputLimit) => Outcome::OutputLimit,
            None => Outcome::Stopped,
        }),
    };

    let outcome = match finish {
        Finish::Status(status) => {
            // The direct child is gone; end any descendant still in the group.
            let _ = kill_process_group(pgid, Signal::KILL);
            let outcome = match status_file.as_deref() {
                Some(path) => read_status(path).unwrap_or_else(|| unrecorded(status)),
                None => status_to_outcome(status),
            };
            // A short-lived harness can write a large file and exit before the tailer
            // reads the excess. The file is authoritative for the output cap.
            let outcome = if file_over_limit(log_path.as_deref(), limits.max_output_bytes) {
                Outcome::OutputLimit
            } else {
                outcome
            };
            write_status(status_file.as_deref(), &outcome);
            // A group that is already empty and a recycled id is the one residual
            // window; it is accepted because there is no group state to prove emptiness.
            control.reaped.store(true, Ordering::SeqCst);
            outcome
        }
        Finish::Reason(reason) => {
            let _ = kill_process_group(pgid, Signal::TERM);
            if tokio::time::timeout(limits.grace, child.wait())
                .await
                .is_err()
            {
                let _ = kill_process_group(pgid, Signal::KILL);
                let _ = child.wait().await;
            }
            // Descendants that ignored the terminate signal are ended now.
            let _ = kill_process_group(pgid, Signal::KILL);
            write_status(status_file.as_deref(), &reason);
            // A group that is already empty and a recycled id is the one residual
            // window; it is accepted because there is no group state to prove emptiness.
            control.reaped.store(true, Ordering::SeqCst);
            reason
        }
        Finish::Gone => unreachable!("a spawned run cannot report Gone"),
    };

    finish_readers(readers, Arc::clone(&done)).await;
    if let Some(tailer) = tailer {
        drain_tail(tailer, &log_offset, &done).await;
    }
    if let Some(idle) = idle_task {
        idle.abort();
        let _ = idle.await;
    }
    let _ = outcome_tx.send(outcome);
}

/// The recorder also waits on anything holding the output pipe, so stragglers get only a
/// short drain once the harness's status appears.
async fn wait_harness(
    child: &mut Child,
    status_file: Option<&Path>,
    pgid: Pid,
) -> std::io::Result<ExitStatus> {
    let Some(status_file) = status_file else {
        return child.wait().await;
    };
    loop {
        tokio::select! {
            status = child.wait() => return status,
            () = tokio::time::sleep(ADOPT_POLL) => {}
        }
        if status_file.exists() {
            if let Ok(status) = tokio::time::timeout(READER_DRAIN, child.wait()).await {
                return status;
            }
            let _ = kill_process_group(pgid, Signal::KILL);
            return child.wait().await;
        }
    }
}

async fn watch_adopted(task: Adopted) {
    let Adopted {
        pid,
        pgid,
        identity,
        status_file,
        log_file,
        limits,
        control,
        state,
        out_tx,
        trip_tx,
        mut trip_rx,
        outcome_tx,
        log_offset,
        done,
    } = task;
    if pid == 0 || pgid == 0 || !(is_running(pid, &identity) || status_file.exists()) {
        let _ = outcome_tx.send(Outcome::SpawnFailed(
            "adopted harness has no live process".to_owned(),
        ));
        return;
    }
    let tailer = tokio::spawn(pump_file(
        log_file.clone(),
        out_tx.clone(),
        Arc::clone(&state),
        trip_tx.clone(),
        Arc::clone(&log_offset),
        Arc::clone(&done),
    ));
    drop(out_tx);
    let idle_task = limits
        .idle_output_timeout
        .map(|idle| tokio::spawn(watch_idle(idle, Arc::clone(&state), trip_tx.clone())));
    let _trip_keepalive = trip_tx;

    let wall = tokio::time::sleep(limits.wall_timeout);
    tokio::pin!(wall);
    let mut poll = tokio::time::interval(ADOPT_POLL);
    poll.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    poll.tick().await;

    let finish = loop {
        tokio::select! {
            biased;
            () = &mut wall => break Finish::Reason(Outcome::WallTimeout),
            () = control.stop.notified() => break Finish::Reason(Outcome::Stopped),
            trip = trip_rx.recv() => break Finish::Reason(match trip {
                Some(Trip::Idle) => Outcome::IdleTimeout,
                Some(Trip::OutputLimit) => Outcome::OutputLimit,
                None => Outcome::Stopped,
            }),
            _ = poll.tick() => {
                if status_file.exists() || !is_running(pid, &identity) {
                    break Finish::Gone;
                }
            }
        }
    };

    let outcome = match finish {
        Finish::Status(_) => unreachable!("an adopted run has no child status"),
        Finish::Gone => {
            // The recorder may still be copying the last of the output.
            wait_for_exit(pid, READER_DRAIN).await;
            // Without a status the verdict is unknown, which is the node's failure, not the job's.
            let outcome = read_status(&status_file).unwrap_or_else(|| {
                Outcome::SpawnFailed("adopted harness left no exit status".to_owned())
            });
            if file_over_limit(Some(&log_file), limits.max_output_bytes) {
                Outcome::OutputLimit
            } else {
                outcome
            }
        }
        Finish::Reason(reason) => {
            if owns_group(pgid, &identity) {
                signal_group(pgid, Signal::TERM);
            }
            wait_for_exit(pid, limits.grace).await;
            if owns_group(pgid, &identity) {
                signal_group(pgid, Signal::KILL);
            }
            reason
        }
    };
    if owns_group(pgid, &identity) {
        signal_group(pgid, Signal::KILL);
    }
    control.reaped.store(true, Ordering::SeqCst);
    drain_tail(tailer, &log_offset, &done).await;
    if let Some(idle) = idle_task {
        idle.abort();
        let _ = idle.await;
    }
    let _ = outcome_tx.send(outcome);
}

async fn wait_for_exit(pid: u32, grace: Duration) {
    let wait = async {
        while process_alive(pid) {
            tokio::time::sleep(ADOPT_POLL).await;
        }
    };
    let _ = tokio::time::timeout(grace, wait).await;
}

pub fn process_alive(pid: u32) -> bool {
    pid != 0 && Path::new("/proc").join(pid.to_string()).exists()
}

/// Tells a process apart from a later one given the same pid, including after a reboot.
pub fn process_identity(pid: u32) -> Option<String> {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    // The command name may hold spaces; the start time is the 20th field after it.
    let (_, fields) = stat.rsplit_once(')')?;
    let started = fields.split_whitespace().nth(19)?;
    Some(format!("{}:{started}", boot_id()?))
}

fn boot_id() -> Option<String> {
    let id = std::fs::read_to_string("/proc/sys/kernel/random/boot_id").ok()?;
    Some(id.trim().to_owned())
}

/// Whether signalling `pgid` still reaches the group led by the identified process. A pid is not
/// reused while its group has members, so a missing leader in the same boot still qualifies.
fn owns_group(pgid: u32, identity: &str) -> bool {
    let same_boot = boot_id().is_some_and(|boot| {
        identity
            .split_once(':')
            .is_some_and(|(recorded, _)| recorded == boot)
    });
    same_boot && process_identity(pgid).is_none_or(|now| now == identity)
}

fn is_running(pid: u32, identity: &str) -> bool {
    process_identity(pid).is_some_and(|now| now == identity)
}

/// Whether the harness that logs to `log_file` has recorded how it ended.
pub fn exit_recorded(log_file: &Path) -> bool {
    read_status(&status_path(log_file)).is_some()
}

/// Stops a harness recorded in stale state, without adopting it.
/// The process group is signalled only when `identity` shows it is still the recorded one.
pub fn stop_orphan(pgid: u32, identity: Option<&str>) {
    if identity.is_some_and(|identity| owns_group(pgid, identity)) {
        signal_group(pgid, Signal::KILL);
    }
}

fn signal_group(pgid: u32, signal: Signal) {
    if let Some(pgid) = u32_to_pid(pgid) {
        let _ = kill_process_group(pgid, signal);
    }
}

async fn finish_readers(readers: Vec<JoinHandle<()>>, done: Arc<AtomicBool>) {
    done.store(true, Ordering::SeqCst);
    for mut reader in readers {
        if tokio::time::timeout(READER_DRAIN, &mut reader)
            .await
            .is_err()
        {
            reader.abort();
        }
    }
}

/// Lets a tailer reach the end of a finished log, however slowly its consumer takes it.
async fn drain_tail(mut tailer: JoinHandle<()>, offset: &AtomicU64, done: &AtomicBool) {
    done.store(true, Ordering::SeqCst);
    loop {
        let before = offset.load(Ordering::Relaxed);
        if tokio::time::timeout(FILE_STALL, &mut tailer).await.is_ok() {
            return;
        }
        if offset.load(Ordering::Relaxed) == before {
            tailer.abort();
            return;
        }
    }
}

/// Reads one pipe, forwarding chunks, and trips the output limit when exceeded.
async fn pump<R>(
    mut reader: R,
    stream: Stream,
    tx: mpsc::Sender<OutputChunk>,
    state: Arc<OutputState>,
    trip: mpsc::UnboundedSender<Trip>,
) where
    R: AsyncRead + Unpin,
{
    let mut buffer = vec![0u8; MAX_CHUNK];
    loop {
        let read = match reader.read(&mut buffer).await {
            Ok(0) => break,
            Ok(read) => read,
            Err(error) if error.kind() == ErrorKind::Interrupted => continue,
            Err(_) => break,
        };
        if state.record(read) > state.limit {
            let _ = trip.send(Trip::OutputLimit);
            break;
        }
        if state.discarding.load(Ordering::Relaxed) {
            continue;
        }
        let Some(bytes) = buffer.get(..read) else {
            break;
        };
        let chunk = OutputChunk {
            stream,
            bytes: bytes.to_vec(),
        };
        // A full channel blocks the read, so the child is not ended for a slow
        // consumer, but memory stays bounded.
        if tx.send(chunk).await.is_err() {
            state.discarding.store(true, Ordering::Relaxed);
        }
    }
}

/// Tails a file, forwarding chunks and tracking how far it has read.
async fn pump_file(
    path: PathBuf,
    tx: mpsc::Sender<OutputChunk>,
    state: Arc<OutputState>,
    trip: mpsc::UnboundedSender<Trip>,
    offset: Arc<AtomicU64>,
    done: Arc<AtomicBool>,
) {
    let Ok(mut file) = AsyncFile::open(&path).await else {
        return;
    };
    let mut buffer = vec![0u8; MAX_CHUNK];
    loop {
        // Sampled before the read, so bytes written just ahead of the exit are not missed.
        let finished = done.load(Ordering::SeqCst);
        let read = match file.read(&mut buffer).await {
            Ok(0) => {
                if finished {
                    break;
                }
                tokio::time::sleep(ADOPT_POLL).await;
                continue;
            }
            Ok(read) => read,
            Err(error) if error.kind() == ErrorKind::Interrupted => continue,
            Err(_) => break,
        };
        offset.fetch_add(read as u64, Ordering::Relaxed);
        if state.record(read) > state.limit {
            let _ = trip.send(Trip::OutputLimit);
            break;
        }
        if state.discarding.load(Ordering::Relaxed) {
            continue;
        }
        let Some(bytes) = buffer.get(..read) else {
            break;
        };
        let chunk = OutputChunk {
            stream: Stream::Stdout,
            bytes: bytes.to_vec(),
        };
        if tx.send(chunk).await.is_err() {
            state.discarding.store(true, Ordering::Relaxed);
        }
    }
}

/// Trips the idle-output timeout when no output arrives for `idle`.
async fn watch_idle(idle: Duration, state: Arc<OutputState>, trip: mpsc::UnboundedSender<Trip>) {
    loop {
        let deadline = state.last_output() + idle;
        let wait = deadline.saturating_duration_since(std::time::Instant::now());
        if wait.is_zero() {
            let _ = trip.send(Trip::Idle);
            return;
        }
        tokio::time::sleep(wait).await;
    }
}

fn status_path(log_file: &Path) -> PathBuf {
    let mut path = log_file.to_path_buf();
    path.set_extension("status");
    path
}

/// The log file is authoritative for the output cap: a fast harness can fill it
/// before the tailer reads the excess.
fn file_over_limit(path: Option<&Path>, limit: u64) -> bool {
    path.and_then(|path| std::fs::metadata(path).ok())
        .is_some_and(|meta| meta.len() > limit)
}

fn write_status(path: Option<&Path>, outcome: &Outcome) {
    let Some(path) = path else {
        return;
    };
    let text = match outcome {
        Outcome::Exited(code) => format!("exited {code}"),
        Outcome::Signalled(signal) => format!("signalled {signal}"),
        Outcome::WallTimeout => "wall-timeout".to_owned(),
        Outcome::IdleTimeout => "idle-timeout".to_owned(),
        Outcome::Stopped => "stopped".to_owned(),
        Outcome::OutputLimit => "output-limit".to_owned(),
        Outcome::SpawnFailed(message) => format!("spawn-failed {message}"),
    };
    if let Some(parent) = path.parent() {
        let _ = std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(parent);
    }
    let unique = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_nanos() as u64);
    let temp = path.with_extension(format!("status.tmp-{unique}"));
    if std::fs::write(&temp, text.as_bytes()).is_ok() {
        let _ = std::fs::rename(&temp, path);
    }
}

/// A recorder that exits without saving a status has only the copier's exit code, never the
/// harness's.
fn unrecorded(status: std::io::Result<ExitStatus>) -> Outcome {
    if status.as_ref().is_ok_and(|status| status.code().is_some()) {
        return Outcome::SpawnFailed("the harness exit status was not recorded".to_owned());
    }
    status_to_outcome(status)
}

fn read_status(path: &Path) -> Option<Outcome> {
    let text = std::fs::read_to_string(path).ok()?;
    let text = text.trim();
    let outcome = if let Some(code) = text.strip_prefix("exited ") {
        Outcome::Exited(code.parse().ok()?)
    } else if let Some(signal) = text.strip_prefix("signalled ") {
        Outcome::Signalled(signal.parse().ok()?)
    } else if let Some(message) = text.strip_prefix("spawn-failed ") {
        Outcome::SpawnFailed(message.to_owned())
    } else {
        match text {
            "wall-timeout" => Outcome::WallTimeout,
            "idle-timeout" => Outcome::IdleTimeout,
            "stopped" => Outcome::Stopped,
            "output-limit" => Outcome::OutputLimit,
            _ => return None,
        }
    };
    Some(outcome)
}

fn status_to_outcome(status: std::io::Result<ExitStatus>) -> Outcome {
    match status {
        Ok(status) => match (status.code(), status.signal()) {
            (Some(code), _) => Outcome::Exited(code),
            (None, Some(signal)) => Outcome::Signalled(signal),
            (None, None) => Outcome::Exited(-1),
        },
        Err(error) => Outcome::SpawnFailed(error.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::Supervisor;
    use crate::{CommandSpec, Limits};

    fn limits() -> Limits {
        Limits {
            wall_timeout: Duration::from_secs(30),
            idle_output_timeout: None,
            max_output_bytes: 64 * 1024 * 1024,
            grace: Duration::from_millis(200),
        }
    }

    fn sh(script: &str) -> CommandSpec {
        CommandSpec::new("sh").arg("-c").arg(script)
    }

    #[tokio::test]
    async fn a_run_that_ends_by_itself_is_reaped_before_drop_without_wait() {
        let run = Supervisor::spawn(sh("exit 0"), limits());
        tokio::time::timeout(Duration::from_secs(5), async {
            while !run.reaped() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("run should be reaped");
        assert!(run.reaped());
        drop(run);
    }

    #[tokio::test]
    async fn a_run_dropped_while_still_running_is_not_reaped() {
        let run = Supervisor::spawn(sh("sleep 300"), limits());
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!run.reaped());
        drop(run);
    }
}
