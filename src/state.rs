//! Shared application state: coin arbitration, subscription registry, and the
//! upstream/downstream connection bookkeeping.

use std::collections::HashSet;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use axum::extract::ws::Utf8Bytes;
use dashmap::DashMap;
use tokio::sync::mpsc;

use crate::stats::SourceStats;

/// An upstream data connection (one per configured endpoint).
pub struct Source {
    pub id: usize,
    pub url: String,
    pub stats: SourceStats,
    /// Coins to (re)subscribe to on the upstream socket. The connection task
    /// owns the receiving half.
    pub ctrl_tx: mpsc::UnboundedSender<String>,
}

/// A connected downstream client.
pub struct Client {
    pub id: u64,
    pub ip: String,
    /// Outbound queue drained by the client's writer task. Bounded so a slow
    /// client cannot stall the hot path; overflow is dropped and counted.
    pub tx: mpsc::Sender<Utf8Bytes>,
    pub subscriptions: Mutex<HashSet<String>>,
    pub bytes_sent: AtomicU64,
    pub dropped: AtomicU64,
    pub connected_at: Instant,
}

/// Per-coin arbitration state and the set of clients subscribed to it.
pub struct CoinEntry {
    /// Newest `time` seen for this coin across all sources.
    pub last_time: u64,
    /// When `last_time` was first observed (used to measure how late other
    /// sources are for the same tick).
    pub last_seen_at: Instant,
    /// Whether we have already subscribed to this coin on the upstream sources.
    pub upstream_subscribed: bool,
    pub subscribers: Vec<Arc<Client>>,
}

impl Default for CoinEntry {
    fn default() -> Self {
        Self {
            last_time: 0,
            last_seen_at: Instant::now(),
            upstream_subscribed: false,
            subscribers: Vec::new(),
        }
    }
}

pub struct AppState {
    pub sources: Vec<Arc<Source>>,
    pub coins: DashMap<String, CoinEntry>,
    pub clients: DashMap<u64, Arc<Client>>,
    pub next_client_id: AtomicU64,
}

/// How many pending messages we buffer per client before dropping.
const CLIENT_QUEUE: usize = 2048;

impl AppState {
    pub fn new(sources: Vec<Arc<Source>>) -> Self {
        Self {
            sources,
            coins: DashMap::new(),
            clients: DashMap::new(),
            next_client_id: AtomicU64::new(1),
        }
    }

    /// Register a new client and return its handle together with the receiver
    /// its writer task should drain.
    pub fn register_client(&self, ip: String) -> (Arc<Client>, mpsc::Receiver<Utf8Bytes>) {
        let (tx, rx) = mpsc::channel(CLIENT_QUEUE);
        let id = self.next_client_id.fetch_add(1, Relaxed);
        let client = Arc::new(Client {
            id,
            ip,
            tx,
            subscriptions: Mutex::new(HashSet::new()),
            bytes_sent: AtomicU64::new(0),
            dropped: AtomicU64::new(0),
            connected_at: Instant::now(),
        });
        self.clients.insert(id, client.clone());
        (client, rx)
    }

    /// Subscribe a client to a coin. On the first ever subscription to a coin,
    /// fan the subscription out to every upstream source.
    pub fn subscribe(&self, client: &Arc<Client>, coin: &str) {
        client.subscriptions.lock().unwrap().insert(coin.to_string());

        let mut entry = self.coins.entry(coin.to_string()).or_default();
        if !entry.subscribers.iter().any(|c| c.id == client.id) {
            entry.subscribers.push(client.clone());
        }
        let need_upstream = !entry.upstream_subscribed;
        if need_upstream {
            entry.upstream_subscribed = true;
        }
        drop(entry);

        if need_upstream {
            tracing::info!(coin, "new coin, subscribing on all sources");
            for src in &self.sources {
                let _ = src.ctrl_tx.send(coin.to_string());
            }
        }
    }

    /// Handle a fresh update for `coin` at logical time `time` arriving from
    /// `src`. Applies newest-wins arbitration and, on a win, fans the raw
    /// payload out to subscribers.
    pub fn on_update(&self, src: &Source, coin: &str, time: u64, payload: Utf8Bytes) {
        let now = Instant::now();
        let mut entry = self.coins.entry(coin.to_string()).or_default();

        if time > entry.last_time {
            entry.last_time = time;
            entry.last_seen_at = now;
            src.stats.wins.fetch_add(1, Relaxed);
            // Clone the (cheap) Arc handles so we can release the shard lock
            // before touching per-client channels.
            let subscribers: Vec<Arc<Client>> = entry.subscribers.clone();
            drop(entry);
            for client in subscribers {
                if client.tx.try_send(payload.clone()).is_err() {
                    client.dropped.fetch_add(1, Relaxed);
                }
            }
        } else if time == entry.last_time {
            let delay = now.saturating_duration_since(entry.last_seen_at);
            drop(entry);
            src.stats.record_delay(delay);
        } else {
            drop(entry);
            src.stats.stale.fetch_add(1, Relaxed);
        }
    }

    /// List coins currently subscribed upstream (used to re-subscribe a source
    /// after it reconnects).
    pub fn subscribed_coins(&self) -> Vec<String> {
        self.coins
            .iter()
            .filter(|e| e.upstream_subscribed)
            .map(|e| e.key().clone())
            .collect()
    }

    /// Remove a client and detach it from every coin it was subscribed to.
    pub fn cleanup_client(&self, client: &Arc<Client>) {
        self.clients.remove(&client.id);
        let coins: Vec<String> = client
            .subscriptions
            .lock()
            .unwrap()
            .iter()
            .cloned()
            .collect();
        for coin in coins {
            if let Some(mut entry) = self.coins.get_mut(&coin) {
                entry.subscribers.retain(|c| c.id != client.id);
            }
        }
    }
}
