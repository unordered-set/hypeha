//! Downstream client websocket handling: accept subscriptions and stream out
//! arbitrated updates.

use std::net::SocketAddr;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::Arc;

use axum::extract::ws::{Message, Utf8Bytes, WebSocket};
use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;

use crate::state::{AppState, Client};

/// Drive a single client connection: spawn a writer draining its queue and read
/// subscription requests until the socket closes.
pub async fn handle_socket(socket: WebSocket, state: Arc<AppState>, addr: SocketAddr) {
    let (client, mut rx) = state.register_client(addr.ip().to_string());
    tracing::info!(client = client.id, ip = %client.ip, "client connected");

    let (mut sender, mut receiver) = socket.split();

    // Writer: drain the outbound queue to the socket, tallying bytes sent.
    let wclient = client.clone();
    let mut writer = tokio::spawn(async move {
        while let Some(msg) = rx.recv().await {
            let n = msg.as_str().len() as u64;
            if sender.send(Message::Text(msg)).await.is_err() {
                break;
            }
            wclient.bytes_sent.fetch_add(n, Relaxed);
        }
    });

    // Reader: handle incoming subscription requests.
    let rstate = state.clone();
    let rclient = client.clone();
    let mut reader = tokio::spawn(async move {
        while let Some(Ok(msg)) = receiver.next().await {
            match msg {
                Message::Text(text) => handle_request(&rstate, &rclient, text.as_str()),
                Message::Close(_) => break,
                _ => {}
            }
        }
    });

    tokio::select! {
        _ = &mut writer => reader.abort(),
        _ = &mut reader => writer.abort(),
    }

    state.cleanup_client(&client);
    tracing::info!(client = client.id, "client disconnected");
}

/// Parse and act on a client request frame.
fn handle_request(state: &AppState, client: &Arc<Client>, text: &str) {
    #[derive(Deserialize)]
    struct Request {
        method: String,
        subscription: Subscription,
    }
    #[derive(Deserialize)]
    struct Subscription {
        #[serde(rename = "type")]
        typ: String,
        coin: String,
    }

    let req: Request = match serde_json::from_str(text) {
        Ok(v) => v,
        Err(_) => return,
    };
    if req.method != "subscribe" || req.subscription.typ != "l2Book" {
        return;
    }

    state.subscribe(client, &req.subscription.coin);

    // Acknowledge in the same shape a Hyperliquid node would.
    let ack = format!(
        r#"{{"channel":"subscriptionResponse","data":{{"method":"subscribe","subscription":{{"type":"l2Book","coin":"{coin}"}}}}}}"#,
        coin = req.subscription.coin
    );
    let _ = client.tx.try_send(Utf8Bytes::from(ack));
}
