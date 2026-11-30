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
    _permit: SubscriberPermit,
}

struct SubscriberPermit {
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
            next_id: AtomicU64::new(1),
            tx,
            subscribers: Arc::new(AtomicUsize::new(0)),
            max_subscribers: max_subscribers.max(1),
        }
    }

    pub fn publish(&self, event: &str, data: Value) -> u64 {
        let id = self.next_id.fetch_add(1, Ordering::SeqCst);
        let stored = Arc::new(StoredEvent {
            id,
            event: event.to_owned(),
            data: data.to_string(),
        });
        {
            let mut ring = self.ring.lock().unwrap_or_else(|e| e.into_inner());
            if ring.len() == RING_CAPACITY {
                ring.pop_front();
            }
            ring.push_back(Arc::clone(&stored));
        }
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
        let rx = self.tx.subscribe();
        let replay = {
            let ring = self.ring.lock().unwrap_or_else(|e| e.into_inner());
            match last_event_id {
                Some(last) => ring.iter().filter(|e| e.id > last).cloned().collect(),
                None => ring.iter().cloned().collect(),
            }
        };
        Some(EventSubscription {
            replay,
            rx,
            _permit: SubscriberPermit {
                count: Arc::clone(&self.subscribers),
            },
        })
    }

    pub fn subscriber_count(&self) -> usize {
        self.subscribers.load(Ordering::SeqCst)
    }

    pub fn oldest_id(&self) -> Option<u64> {
        let ring = self.ring.lock().unwrap_or_else(|e| e.into_inner());
        ring.front().map(|e| e.id)
    }
}

pub fn parse_last_event_id(headers: &axum::http::HeaderMap) -> Option<u64> {
    headers
        .get("last-event-id")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<u64>().ok())
}
