use serde_json::Value;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::broadcast;

const RING_CAPACITY: usize = 1024;
const BROADCAST_CAPACITY: usize = 1024;

#[derive(Debug, Clone)]
pub struct StoredEvent {
    pub id: u64,
    pub event: String,
    pub data: String,
}

pub struct EventSubscription {
    pub replay: Vec<Arc<StoredEvent>>,
    pub rx: broadcast::Receiver<Arc<StoredEvent>>,
    /// The id the next publish will use, captured with the replay snapshot.
    pub next_id: u64,
    /// Kept by the response stream so the slot lasts as long as the connection.
    pub(crate) permit: SubscriberPermit,
}

pub(crate) struct SubscriberPermit {
    count: Arc<AtomicUsize>,
}

impl Drop for SubscriberPermit {
    fn drop(&mut self) {
        self.count.fetch_sub(1, Ordering::SeqCst);
    }
}

pub struct EventBus {
    ring: Mutex<VecDeque<Arc<StoredEvent>>>,
    next_id: AtomicU64,
    tx: broadcast::Sender<Arc<StoredEvent>>,
    subscribers: Arc<AtomicUsize>,
    max_subscribers: usize,
}

impl EventBus {
    pub fn new(max_subscribers: usize) -> Self {
        let (tx, _) = broadcast::channel(BROADCAST_CAPACITY);
        Self {
            ring: Mutex::new(VecDeque::with_capacity(RING_CAPACITY)),
            next_id: AtomicU64::new(first_id()),
            tx,
            subscribers: Arc::new(AtomicUsize::new(0)),
            max_subscribers: max_subscribers.max(1),
        }
    }

    pub fn publish(&self, event: &str, data: Value) -> u64 {
        let data = data.to_string();
        // One lock covers id, ring and broadcast, so both are observed in id order.
        let mut ring = self.ring.lock().unwrap_or_else(|e| e.into_inner());
        let id = self.next_id.fetch_add(1, Ordering::SeqCst);
        let stored = Arc::new(StoredEvent {
            id,
            event: event.to_owned(),
            data,
        });
        if ring.len() == RING_CAPACITY {
            ring.pop_front();
        }
        ring.push_back(Arc::clone(&stored));
        let _ = self.tx.send(stored);
        id
    }

    pub fn subscribe(&self, last_event_id: Option<u64>) -> Option<EventSubscription> {
        loop {
            let cur = self.subscribers.load(Ordering::SeqCst);
            if cur >= self.max_subscribers {
                return None;
            }
            if self
                .subscribers
                .compare_exchange(cur, cur + 1, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
            {
                break;
            }
        }
        // Subscribing under the publish lock puts each event in the replay or the stream, not both.
        let (rx, replay, next_id) = {
            let ring = self.ring.lock().unwrap_or_else(|e| e.into_inner());
            let replay = match last_event_id {
                Some(last) => ring.iter().filter(|e| e.id > last).cloned().collect(),
                None => ring.iter().cloned().collect(),
            };
            // Read under the same lock so the run's id range matches the replay snapshot.
            let next_id = self.next_id.load(Ordering::SeqCst);
            (self.tx.subscribe(), replay, next_id)
        };
        Some(EventSubscription {
            replay,
            rx,
            next_id,
            permit: SubscriberPermit {
                count: Arc::clone(&self.subscribers),
            },
        })
    }

    pub fn subscriber_count(&self) -> usize {
        self.subscribers.load(Ordering::SeqCst)
    }
}

/// Starts each run above every id an earlier run issued, so a resume across a restart shows a gap.
fn first_id() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(1, |since| (since.as_millis() as u64).saturating_mul(1000))
}

pub fn parse_last_event_id(headers: &axum::http::HeaderMap) -> Option<u64> {
    headers
        .get("last-event-id")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<u64>().ok())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn concurrent_publishes_are_replayed_and_streamed_once_in_id_order() {
        for _ in 0..50 {
            let bus = Arc::new(EventBus::new(4));
            let writers: Vec<_> = (0..4)
                .map(|_| {
                    let bus = Arc::clone(&bus);
                    std::thread::spawn(move || {
                        for _ in 0..50 {
                            bus.publish("job", Value::Null);
                        }
                    })
                })
                .collect();
            let mut sub = bus.subscribe(None).expect("a subscriber slot");
            for writer in writers {
                writer.join().expect("writer");
            }
            let mut seen: Vec<u64> = sub.replay.iter().map(|e| e.id).collect();
            while let Ok(event) = sub.rx.try_recv() {
                seen.push(event.id);
            }
            let first = sub.next_id.min(seen[0]);
            assert_eq!(seen, (first..first + 200).collect::<Vec<u64>>());
        }
    }
}
