//! WSARB — websocket arbitration proxy for multiple Hyperliquid l2Book sources.
//!
//! Connects to several upstream sources, subscribes to a coin on all of them
//! when the first client asks for it, keeps only the newest update per coin
//! (by its `time` field), and fans that update out to subscribed clients.

mod client;
mod state;
mod stats;
mod upstream;

use std::sync::Arc;

use axum::extract::connect_info::ConnectInfo;
use axum::extract::{State, WebSocketUpgrade};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{any, get};
use axum::Router;
use clap::Parser;
use std::net::SocketAddr;
use tokio::sync::mpsc;

use state::{AppState, Source};
use stats::SourceStats;

#[derive(Parser)]
#[command(name = "wsarb", about = "Websocket arbitration proxy for Hyperliquid sources")]
struct Args {
    /// Upstream websocket endpoint(s), e.g. -s ws://localhost:48001 ws://localhost:48002
    #[arg(short = 's', long = "source", required = true, num_args = 1..)]
    sources: Vec<String>,

    /// Address to serve clients (path /ws) and the stats page (path /).
    #[arg(short, long, default_value = "0.0.0.0:8080")]
    listen: String,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_max_level(tracing::Level::INFO)
        .init();

    let args = Args::parse();

    // Build one Source per endpoint, each with a control channel for
    // subscribe requests handled by its connection task.
    let mut sources = Vec::with_capacity(args.sources.len());
    let mut receivers = Vec::with_capacity(args.sources.len());
    for (id, url) in args.sources.iter().enumerate() {
        let (ctrl_tx, ctrl_rx) = mpsc::unbounded_channel();
        sources.push(Arc::new(Source {
            id,
            url: url.clone(),
            stats: SourceStats::default(),
            ctrl_tx,
        }));
        receivers.push(ctrl_rx);
    }

    let state = Arc::new(AppState::new(sources));

    for (src, ctrl_rx) in state.sources.iter().cloned().zip(receivers) {
        let state = state.clone();
        tokio::spawn(upstream::run(state, src, ctrl_rx));
    }

    let app = Router::new()
        .route("/", get(stats_page))
        .route("/stats", get(stats_page))
        .route("/ws", any(ws_handler))
        .with_state(state);

    let listener = tokio::net::TcpListener::bind(&args.listen).await?;
    tracing::info!(listen = %args.listen, "wsarb listening (ws: /ws, stats: /)");
    axum::serve(
        listener,
        app.into_make_service_with_connect_info::<SocketAddr>(),
    )
    .await?;
    Ok(())
}

async fn stats_page(State(state): State<Arc<AppState>>) -> Html<String> {
    Html(stats::render_page(&state))
}

async fn ws_handler(
    ws: WebSocketUpgrade,
    State(state): State<Arc<AppState>>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
) -> Response {
    ws.on_upgrade(move |socket| client::handle_socket(socket, state, addr))
        .into_response()
}
