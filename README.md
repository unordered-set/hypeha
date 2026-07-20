# WSARB

Websocket **arb**itration proxy for Hyperliquid `l2Book` feeds. It fans a single
downstream client base out across several redundant upstream sources, keeping
only the newest update per coin and dropping anything stale — so clients see the
lowest-latency stream available even when individual sources lag or drop.

## How it works

- Connects to every configured upstream source on startup and idles.
- Clients connect over websocket (`/ws`) and send Hyperliquid subscribe frames:
  ```json
  {"method":"subscribe","subscription":{"type":"l2Book","coin":"BTC"}}
  ```
- The first subscription to a new coin triggers a subscribe on **all** sources.
- Each incoming update is arbitrated by its `time` field: newer than the stored
  value wins (state updated + fanned out to subscribers); equal is a duplicate
  from a slower source (recorded for latency stats, not forwarded); older is
  stale (dropped).
- Sources reconnect automatically with capped exponential backoff. A dead source
  never blocks the service (HA); on reconnect it re-subscribes to all live coins.

## Run

```sh
cargo run --release -- \
  --source ws://localhost:48001/ws ws://localhost:48002/ws \
  --listen 0.0.0.0:8080
```

- `-s, --source <URL>...` — one or more upstream websocket endpoints (required).
- `-l, --listen <ADDR>` — bind address for clients and stats (default `0.0.0.0:8080`).

## Endpoints

- `GET /ws` — client websocket (subscribe to coins, receive `l2Book` updates).
- `GET /` or `/stats` — auto-refreshing HTML stats page:
  - **Per source:** up/down, packets, disconnects, wins (delivered a tick
    first), duplicates (slower), stale, average lateness, and a delay histogram
    versus the fastest source.
  - **Per client:** IP, subscribed coins, traffic sent, dropped frames, age.

## Layout

| File | Responsibility |
|------|----------------|
| `src/main.rs` | CLI, wiring, axum server (client ws + stats routes) |
| `src/state.rs` | Shared state, subscription registry, arbitration (`on_update`) |
| `src/upstream.rs` | Per-source connect / (re)subscribe / reconnect loop |
| `src/client.rs` | Downstream client socket handling |
| `src/stats.rs` | Stats counters, delay histogram, HTML rendering |
