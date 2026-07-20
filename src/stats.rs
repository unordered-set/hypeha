//! Per-source and per-client statistics, plus the HTML stats page renderer.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::time::Duration;

/// Upper edges (exclusive, microseconds) of the delay histogram buckets. A
/// delay `d` falls into the first bucket whose edge is greater than `d`; delays
/// at or above the last edge land in the overflow bucket.
pub const BUCKET_EDGES_US: [u64; 10] =
    [500, 1_000, 2_000, 5_000, 10_000, 20_000, 50_000, 100_000, 200_000, 500_000];
pub const NUM_BUCKETS: usize = BUCKET_EDGES_US.len() + 1;

const BUCKET_LABELS: [&str; NUM_BUCKETS] = [
    "<0.5ms", "<1ms", "<2ms", "<5ms", "<10ms", "<20ms", "<50ms", "<100ms", "<200ms", "<500ms",
    ">=500ms",
];

/// Statistics for a single upstream data connection.
#[derive(Default)]
pub struct SourceStats {
    /// Whether the connection is currently established.
    pub connected: AtomicBool,
    /// Total messages received from this source.
    pub packets: AtomicU64,
    /// Number of times the connection dropped after having been established.
    pub disconnects: AtomicU64,
    /// Times this source delivered a fresh update (a newer `time`) first.
    pub wins: AtomicU64,
    /// Updates that arrived after another source already delivered the same
    /// `time` (i.e. this source was slower for that tick).
    pub duplicates: AtomicU64,
    /// Updates dropped because their `time` was older than the current state.
    pub stale: AtomicU64,
    /// Running sum of "how late" this source was (microseconds) across duplicates.
    delay_sum_us: AtomicU64,
    delay_count: AtomicU64,
    hist: [AtomicU64; NUM_BUCKETS],
}

impl SourceStats {
    /// Record how far behind the fastest source this connection was for a tick
    /// it lost.
    pub fn record_delay(&self, d: Duration) {
        let us = d.as_micros() as u64;
        self.duplicates.fetch_add(1, Relaxed);
        self.delay_sum_us.fetch_add(us, Relaxed);
        self.delay_count.fetch_add(1, Relaxed);
        let idx = BUCKET_EDGES_US
            .iter()
            .position(|&edge| us < edge)
            .unwrap_or(NUM_BUCKETS - 1);
        self.hist[idx].fetch_add(1, Relaxed);
    }

    /// Average lateness (microseconds) over the ticks this source lost.
    pub fn avg_delay_us(&self) -> f64 {
        let n = self.delay_count.load(Relaxed);
        if n == 0 {
            0.0
        } else {
            self.delay_sum_us.load(Relaxed) as f64 / n as f64
        }
    }

    fn hist_row_html(&self) -> String {
        let mut cells = String::new();
        for (i, label) in BUCKET_LABELS.iter().enumerate() {
            let v = self.hist[i].load(Relaxed);
            if v > 0 {
                cells.push_str(&format!("<span class=b>{label}:{v}</span> "));
            }
        }
        if cells.is_empty() {
            "&mdash;".to_string()
        } else {
            cells
        }
    }
}

/// Render the HTML stats page from a snapshot of the shared state.
pub fn render_page(state: &crate::state::AppState) -> String {
    let mut src_rows = String::new();
    for src in &state.sources {
        let s = &src.stats;
        let connected = s.connected.load(Relaxed);
        let wins = s.wins.load(Relaxed);
        let dups = s.duplicates.load(Relaxed);
        src_rows.push_str(&format!(
            "<tr>\
             <td>{id}</td>\
             <td>{url}</td>\
             <td class={cls}>{state_txt}</td>\
             <td>{packets}</td>\
             <td>{disc}</td>\
             <td>{wins}</td>\
             <td>{dups}</td>\
             <td>{stale}</td>\
             <td>{avg:.1}</td>\
             <td>{hist}</td>\
             </tr>",
            id = src.id,
            url = html_escape(&src.url),
            cls = if connected { "up" } else { "down" },
            state_txt = if connected { "UP" } else { "DOWN" },
            packets = s.packets.load(Relaxed),
            disc = s.disconnects.load(Relaxed),
            wins = wins,
            dups = dups,
            stale = s.stale.load(Relaxed),
            avg = s.avg_delay_us() / 1000.0,
            hist = s.hist_row_html(),
        ));
    }

    let mut client_rows = String::new();
    let mut client_count = 0u64;
    for entry in state.clients.iter() {
        let c = entry.value();
        client_count += 1;
        let mut coins: Vec<String> = c.subscriptions.lock().unwrap().iter().cloned().collect();
        coins.sort();
        client_rows.push_str(&format!(
            "<tr><td>{id}</td><td>{ip}</td><td>{coins}</td><td>{bytes}</td><td>{dropped}</td><td>{age}s</td></tr>",
            id = c.id,
            ip = html_escape(&c.ip),
            coins = if coins.is_empty() { "&mdash;".to_string() } else { html_escape(&coins.join(", ")) },
            bytes = fmt_bytes(c.bytes_sent.load(Relaxed)),
            dropped = c.dropped.load(Relaxed),
            age = c.connected_at.elapsed().as_secs(),
        ));
    }

    let mut coins: Vec<String> = state
        .coins
        .iter()
        .filter(|e| e.upstream_subscribed)
        .map(|e| e.key().clone())
        .collect();
    coins.sort();

    format!(
        r#"<!doctype html><html><head><meta charset=utf-8>
<meta http-equiv=refresh content=2>
<title>WSARB stats</title>
<style>
body{{font:13px/1.4 monospace;margin:1.5em;color:#ddd;background:#111}}
h2{{margin:1.2em 0 .4em}}
table{{border-collapse:collapse;width:100%}}
th,td{{border:1px solid #333;padding:3px 7px;text-align:left}}
th{{background:#1c1c1c}}
.up{{color:#4caf50;font-weight:bold}}
.down{{color:#e53935;font-weight:bold}}
.b{{color:#8ab4f8;white-space:nowrap}}
.sum{{color:#999}}
</style></head><body>
<h1>WSARB</h1>
<p class=sum>{nsources} sources &middot; {nclients} clients &middot; {ncoins} coins subscribed upstream: {coinlist}</p>

<h2>Data connections</h2>
<table>
<tr><th>#</th><th>endpoint</th><th>state</th><th>packets</th><th>disconnects</th>
<th>first (wins)</th><th>slower (dups)</th><th>stale</th><th>avg delay when slower (ms)</th><th>delay histogram</th></tr>
{src_rows}
</table>

<h2>Client connections</h2>
<table>
<tr><th>id</th><th>ip</th><th>coins</th><th>traffic sent</th><th>dropped</th><th>age</th></tr>
{client_rows}
</table>
</body></html>"#,
        nsources = state.sources.len(),
        nclients = client_count,
        ncoins = coins.len(),
        coinlist = if coins.is_empty() { "&mdash;".to_string() } else { html_escape(&coins.join(", ")) },
        src_rows = src_rows,
        client_rows = if client_rows.is_empty() { "<tr><td colspan=6 class=sum>no clients</td></tr>".to_string() } else { client_rows },
    )
}

fn fmt_bytes(n: u64) -> String {
    const UNITS: [&str; 5] = ["B", "KiB", "MiB", "GiB", "TiB"];
    let mut v = n as f64;
    let mut u = 0;
    while v >= 1024.0 && u < UNITS.len() - 1 {
        v /= 1024.0;
        u += 1;
    }
    if u == 0 {
        format!("{n} B")
    } else {
        format!("{v:.2} {}", UNITS[u])
    }
}

fn html_escape(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}
