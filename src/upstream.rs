//! Upstream data-source connections: connect, (re)subscribe, ingest updates,
//! and reconnect with backoff.

use std::sync::atomic::Ordering::Relaxed;
use std::sync::Arc;
use std::time::Duration;

use axum::extract::ws::Utf8Bytes;
use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use tokio::sync::mpsc;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message as TMessage;

use crate::state::{AppState, Source};

const RECONNECT_MIN: Duration = Duration::from_millis(250);
const RECONNECT_MAX: Duration = Duration::from_secs(10);

/// Build the Hyperliquid l2Book subscribe request for a coin.
pub fn subscribe_json(coin: &str) -> String {
    format!(
        r#"{{"method":"subscribe","subscription":{{"type":"l2Book","coin":"{coin}"}}}}"#,
        coin = coin
    )
}

/// Run the lifecycle loop for a single upstream source until the process exits.
pub async fn run(state: Arc<AppState>, src: Arc<Source>, mut ctrl_rx: mpsc::UnboundedReceiver<String>) {
    let mut backoff = RECONNECT_MIN;
    loop {
        match connect_async(src.url.as_str()).await {
            Ok((ws, _resp)) => {
                backoff = RECONNECT_MIN;
                src.stats.connected.store(true, Relaxed);
                tracing::info!(source = src.id, url = %src.url, "connected");

                let (mut write, mut read) = ws.split();

                // Re-subscribe to everything we currently care about.
                for coin in state.subscribed_coins() {
                    let _ = write.send(TMessage::Text(subscribe_json(&coin).into())).await;
                }

                loop {
                    tokio::select! {
                        incoming = read.next() => match incoming {
                            Some(Ok(TMessage::Text(text))) => {
                                src.stats.packets.fetch_add(1, Relaxed);
                                handle_text(&state, &src, text.as_str());
                            }
                            Some(Ok(TMessage::Binary(_))) => {
                                src.stats.packets.fetch_add(1, Relaxed);
                            }
                            Some(Ok(TMessage::Ping(p))) => {
                                let _ = write.send(TMessage::Pong(p)).await;
                            }
                            Some(Ok(TMessage::Close(_))) | None => break,
                            Some(Ok(_)) => {}
                            Some(Err(e)) => {
                                tracing::warn!(source = src.id, error = %e, "read error");
                                break;
                            }
                        },
                        Some(coin) = ctrl_rx.recv() => {
                            let _ = write.send(TMessage::Text(subscribe_json(&coin).into())).await;
                        }
                    }
                }

                src.stats.connected.store(false, Relaxed);
                src.stats.disconnects.fetch_add(1, Relaxed);
                tracing::warn!(source = src.id, "disconnected");
            }
            Err(e) => {
                tracing::warn!(source = src.id, url = %src.url, error = %e, "connect failed");
            }
        }

        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(RECONNECT_MAX);
    }
}

/// Parse an upstream text frame and, if it is an l2Book update, apply it.
fn handle_text(state: &AppState, src: &Source, text: &str) {
    #[derive(Deserialize)]
    struct Incoming<'a> {
        channel: &'a str,
        #[serde(borrow)]
        data: IncomingData<'a>,
    }
    #[derive(Deserialize)]
    struct IncomingData<'a> {
        #[serde(default)]
        coin: Option<&'a str>,
        #[serde(default)]
        time: Option<u64>,
    }

    let parsed: Incoming = match serde_json::from_str(text) {
        Ok(v) => v,
        Err(_) => return, // non-conforming frame (e.g. subscriptionResponse); ignore
    };
    if parsed.channel != "l2Book" {
        return;
    }
    if let (Some(coin), Some(time)) = (parsed.data.coin, parsed.data.time) {
        state.on_update(src, coin, time, Utf8Bytes::from(text));
    }
}
