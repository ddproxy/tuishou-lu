//! Log streaming. The output reader never waits on the controller: chunks go through a bounded
//! queue and a separate uploader owns retries, offsets, and stale-epoch detection.

use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Duration;

use lu_client::{ApiError, Controller};
use lu_proto::{JobId, LogChunk, MAX_LOG_BYTES, MAX_LOG_CHUNK_BYTES};
use tokio::sync::{mpsc, oneshot};
use tracing::{debug, warn};

use crate::UploadFault;

/// Output kept for the completion summary.
pub struct Tail {
    bytes: Vec<u8>,
    cap: usize,
}

impl Tail {
    pub fn new(cap: usize) -> Self {
        Self {
            bytes: Vec::new(),
            cap,
        }
    }

    pub fn push(&mut self, chunk: &[u8]) {
        self.bytes.extend_from_slice(chunk);
        if self.bytes.len() > self.cap {
            let excess = self.bytes.len() - self.cap;
            self.bytes.drain(..excess);
        }
    }

    pub fn text(&self) -> String {
        String::from_utf8_lossy(&self.bytes).into_owned()
    }

    pub fn summary(&self) -> String {
        let text = self.text();
        let mut lines: Vec<&str> = text.lines().rev().take(12).collect();
        lines.reverse();
        crate::summarise(&lines.join("\n"))
    }
}

/// Splits arbitrary bytes into valid UTF-8 strings no larger than one log chunk. Invalid bytes
/// become replacement characters.
pub fn split_lossy(bytes: &[u8]) -> Vec<String> {
    let text = String::from_utf8_lossy(bytes);
    let mut rest = text.as_ref();
    let mut out = Vec::new();
    while !rest.is_empty() {
        let mut end = rest.len().min(MAX_LOG_CHUNK_BYTES);
        while end > 0 && !rest.is_char_boundary(end) {
            end -= 1;
        }
        if end == 0 {
            break;
        }
        out.push(rest[..end].to_owned());
        rest = &rest[end..];
    }
    out
}

/// Log pieces that do not depend on read boundaries, so a replay after a restart matches the
/// first upload.
#[derive(Debug, Default)]
pub struct LossyStream {
    partial: Vec<u8>,
}

impl LossyStream {
    pub fn push(&mut self, bytes: &[u8]) -> Vec<Vec<u8>> {
        self.partial.extend_from_slice(bytes);
        let rest = self
            .partial
            .split_off(self.partial.len() - unfinished(&self.partial));
        Self::pieces(&std::mem::replace(&mut self.partial, rest))
    }

    /// Releases a character the stream ended in the middle of.
    pub fn finish(&mut self) -> Vec<Vec<u8>> {
        Self::pieces(&std::mem::take(&mut self.partial))
    }

    fn pieces(bytes: &[u8]) -> Vec<Vec<u8>> {
        split_lossy(bytes)
            .into_iter()
            .map(String::into_bytes)
            .collect()
    }
}

/// How many trailing bytes may be the start of a character still being read.
fn unfinished(bytes: &[u8]) -> usize {
    for (back, byte) in bytes.iter().rev().take(3).enumerate() {
        if byte & 0xC0 != 0x80 {
            let width = match byte {
                0xF0.. => 4,
                0xE0.. => 3,
                0xC0.. => 2,
                _ => 1,
            };
            return if width > back + 1 { back + 1 } else { 0 };
        }
    }
    0
}

/// Queues pieces for upload, joining small ones so a slow controller costs fewer requests.
pub fn queue(pending: &mut VecDeque<Vec<u8>>, pieces: Vec<Vec<u8>>) {
    for piece in pieces {
        match pending.back_mut() {
            Some(last) if last.len() + piece.len() <= MAX_LOG_CHUNK_BYTES => {
                last.extend_from_slice(&piece);
            }
            _ => pending.push_back(piece),
        }
    }
}

/// How long one piece may be refused with transient errors before it is given up.
const MAX_PIECE_OUTAGE: Duration = Duration::from_secs(600);

/// What the uploader finally did. A fault is also sent on the live channel so a running job can
/// stop before the harness exits.
pub struct LogUpload {
    pub fault: Option<UploadFault>,
}

pub async fn upload_loop(
    controller: Arc<dyn Controller>,
    job_id: JobId,
    epoch: u64,
    mut rx: mpsc::Receiver<Vec<u8>>,
    mut stop: oneshot::Receiver<()>,
    fault_tx: mpsc::Sender<UploadFault>,
) -> LogUpload {
    let mut offset = 0u64;
    // Bytes the controller already holds, as after a restart that replays the log from its start.
    let mut stored = 0u64;
    let mut stopping = false;
    loop {
        let item = if stopping {
            rx.try_recv().ok()
        } else {
            tokio::select! {
                biased;
                _ = &mut stop => {
                    stopping = true;
                    continue;
                }
                item = rx.recv() => match item {
                    Some(item) => Some(item),
                    None => {
                        stopping = true;
                        continue;
                    }
                },
            }
        };
        let Some(mut item) = item else {
            break;
        };
        let skip = usize::try_from(stored).map_or(item.len(), |stored| stored.min(item.len()));
        item.drain(..skip);
        stored -= skip as u64;
        if item.is_empty() {
            continue;
        }
        match send_one(&controller, &job_id, epoch, offset, item).await {
            Ok(Sent { next, ahead, fault }) => {
                offset = next;
                stored = ahead;
                if let Some(fault) = fault {
                    let _ = fault_tx.send(fault).await;
                    return LogUpload { fault: Some(fault) };
                }
            }
            Err(fault) => {
                let _ = fault_tx.send(fault).await;
                return LogUpload { fault: Some(fault) };
            }
        }
    }
    LogUpload { fault: None }
}

struct Sent {
    next: u64,
    /// Bytes past this piece that the controller already stores.
    ahead: u64,
    fault: Option<UploadFault>,
}

/// Uploads one piece, resuming at the controller's stored length on a conflict. The wire chunk's
/// `seq` carries the byte offset because the controller's raw log route requires one.
async fn send_one(
    controller: &Arc<dyn Controller>,
    job_id: &JobId,
    epoch: u64,
    mut offset: u64,
    bytes: Vec<u8>,
) -> Result<Sent, UploadFault> {
    let mut data = String::from_utf8_lossy(&bytes).into_owned();
    let mut attempts = 0u32;
    let mut outages = 0u32;
    let began = tokio::time::Instant::now();
    loop {
        if offset >= MAX_LOG_BYTES || data.is_empty() {
            return Ok(Sent {
                next: offset,
                ahead: 0,
                fault: None,
            });
        }
        let room = usize::try_from(MAX_LOG_BYTES - offset).unwrap_or(usize::MAX);
        if data.len() > room {
            let mut end = room;
            while end > 0 && !data.is_char_boundary(end) {
                end -= 1;
            }
            data.truncate(end);
        }
        if data.is_empty() {
            return Ok(Sent {
                next: offset,
                ahead: 0,
                fault: None,
            });
        }
        let chunk = LogChunk {
            job_id: job_id.clone(),
            epoch,
            seq: offset,
            data: data.clone(),
        };
        match controller.append_log_len(&chunk).await {
            Ok(stored_len) => {
                return Ok(Sent {
                    next: stored_len,
                    ahead: 0,
                    fault: None,
                });
            }
            Err(ApiError::Conflict { length }) => {
                attempts = attempts.saturating_add(1);
                if length > offset {
                    let skip = length - offset;
                    let mut skip = usize::try_from(skip).unwrap_or(data.len());
                    if skip >= data.len() {
                        return Ok(Sent {
                            next: length,
                            ahead: (skip - data.len()) as u64,
                            fault: None,
                        });
                    }
                    while skip < data.len() && !data.is_char_boundary(skip) {
                        skip += 1;
                    }
                    data = data[skip..].to_owned();
                    offset = length;
                } else if length < offset {
                    // The controller lost part of the stream. Resume there rather than replay in
                    // the wrong place; the earlier prefix is already gone.
                    offset = length;
                }
                if attempts >= 8 {
                    debug!(job = %job_id, "giving up on a log chunk after repeated conflicts");
                    return Ok(Sent {
                        next: offset,
                        ahead: 0,
                        fault: None,
                    });
                }
            }
            Err(error) => match fault_of(&error) {
                Some(fault) => return Err(fault),
                // A skipped piece leaves a hole no replay can line up with, so only a very
                // long outage of the log route gives one up.
                None if error.is_transient() && began.elapsed() < MAX_PIECE_OUTAGE => {
                    outages = outages.saturating_add(1);
                    if outages == 6 {
                        warn!(job = %job_id, error = %error.message(), "log upload is waiting on the controller");
                    }
                    tokio::time::sleep(Duration::from_millis(200u64 << outages.min(4))).await;
                }
                None => {
                    warn!(
                        job = %job_id,
                        error = %error.message(),
                        "dropping a log chunk the controller refused"
                    );
                    return Ok(Sent {
                        next: offset,
                        ahead: 0,
                        fault: None,
                    });
                }
            },
        }
    }
}

fn fault_of(error: &ApiError) -> Option<UploadFault> {
    match error {
        ApiError::StaleEpoch => Some(UploadFault::Stale),
        ApiError::Unauthorized => Some(UploadFault::Unauthorized),
        ApiError::Forbidden => Some(UploadFault::Forbidden),
        _ => None,
    }
}
