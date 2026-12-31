//! Server-rendered Fleet Console: one self-contained HTML page (inline CSS and SVG, no external
//! assets). All telemetry text is HTML-escaped here, and every size is a decimal unit.

use crate::batch_view::{BatchHostState, BatchHostView, BatchView};
use crate::macserve_view::{format_age_short, CiJobView, MacserveViewSnapshot};
use crate::receipts::WeekSummary;
use crate::web::{
    NodeHistorySeries, WebDiskEntry, WebHistoryResponse, WebNode, WebQueueEntry, WebService,
    WebStateResponse,
};
use chrono::{DateTime, TimeZone, Utc};
use std::fmt::Write as _;

/// A snapshot older than this is shown as stale.
const STALE_AFTER_SECS: i64 = 45;
const UTIL_BINS: usize = 24;
const MAX_SLOT_DOTS: usize = 32;
const MAX_RECENT_CALLERS: usize = 6;

/// Append formatted text to a `String` (writing to a `String` cannot fail).
macro_rules! w {
    ($out:expr, $($arg:tt)*) => {{
        let _ = write!($out, $($arg)*);
    }};
}

/// Everything one render needs. `live` pages refresh themselves from the server; a static
/// snapshot (the `dashboard.html` file) reloads on a timer instead.
pub struct ConsoleView<'a> {
    pub state: &'a WebStateResponse,
    pub history: Option<&'a WebHistoryResponse>,
    pub hours: u32,
    pub now_epoch: i64,
    pub live: bool,
}

/// Escape text for HTML element content and quoted attribute values.
pub fn esc(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len() + 8);
    for c in raw.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&#39;"),
            c if c.is_control() => out.push(' '),
            c => out.push(c),
        }
    }
    out
}

/// Format a size given in decimal GB as `MB`, `GB`, or `TB` (1 GB = 1000 MB; never binary units).
pub fn fmt_gb(gb: f64) -> String {
    if !gb.is_finite() || gb < 0.0 {
        return "—".into();
    }
    if gb == 0.0 {
        return "0 GB".into();
    }
    let mb = (gb * 1000.0).round();
    if mb < 1000.0 {
        format!("{mb:.0} MB")
    } else if gb < 999.95 {
        format!("{gb:.1} GB")
    } else {
        format!("{:.2} TB", gb / 1000.0)
    }
}

/// Compact duration: `45s`, `12m 30s`, `3h 05m`, `2d 4h`.
pub fn fmt_duration(secs: i64) -> String {
    let s = secs.max(0);
    if s < 60 {
        format!("{s}s")
    } else if s < 3600 {
        format!("{}m {:02}s", s / 60, s % 60)
    } else if s < 86_400 {
        format!("{}h {:02}m", s / 3600, (s % 3600) / 60)
    } else {
        format!("{}d {}h", s / 86_400, (s % 86_400) / 3600)
    }
}

fn fmt_count(n: f64) -> String {
    if !n.is_finite() || n < 0.0 {
        "0".into()
    } else if n >= 1e9 {
        format!("{:.2}B", n / 1e9)
    } else if n >= 1e6 {
        format!("{:.2}M", n / 1e6)
    } else if n >= 1e3 {
        format!("{:.1}K", n / 1e3)
    } else {
        format!("{n:.0}")
    }
}

fn fmt_ms(ms: f64) -> String {
    if !ms.is_finite() || ms <= 0.0 {
        "—".into()
    } else if ms >= 1000.0 {
        format!("{:.1}s", ms / 1000.0)
    } else if ms < 1.0 {
        format!("{ms:.1}ms")
    } else {
        format!("{ms:.0}ms")
    }
}

fn pct(value: f64) -> f64 {
    if value.is_finite() {
        value.clamp(0.0, 100.0)
    } else {
        0.0
    }
}

fn window_label(hours: u32) -> String {
    if hours >= 48 && hours.is_multiple_of(24) {
        format!("{}d", hours / 24)
    } else {
        format!("{hours}h")
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OwnerKind {
    Offline,
    Lease,
    External,
    Resident,
    Free,
}

impl OwnerKind {
    fn pill_class(self) -> &'static str {
        match self {
            OwnerKind::Offline => "pill-rose",
            OwnerKind::Lease => "pill-blue",
            OwnerKind::External => "pill-amber",
            OwnerKind::Resident => "pill-indigo",
            OwnerKind::Free => "pill-green",
        }
    }
}

/// Who holds a machine right now: the lease owner, then unleased external work, then a resident
/// model service, else free.
pub fn node_owner(n: &WebNode) -> (OwnerKind, String) {
    if !n.reachable {
        return (OwnerKind::Offline, "offline".into());
    }
    if let Some(lease) = &n.active_lease {
        let owner = lease.owner.trim();
        let label = if owner.is_empty() { "leased" } else { owner };
        return (OwnerKind::Lease, label.to_string());
    }
    if n.external_manual_busy {
        (OwnerKind::External, "external/manual".into())
    } else if n.has_resident_service {
        (OwnerKind::Resident, "resident service".into())
    } else {
        (OwnerKind::Free, "free".into())
    }
}

// ---------------------------------------------------------------------------
// Inline SVG: sparkline and utilization bars
// ---------------------------------------------------------------------------

fn series_points(values: &[Option<f64>], width: f64, top: f64, height: f64) -> Vec<(f64, f64)> {
    let n = values.len();
    values
        .iter()
        .enumerate()
        .filter_map(|(i, v)| {
            let v = v.filter(|x| x.is_finite())?;
            let x = if n > 1 {
                i as f64 / (n - 1) as f64 * width
            } else {
                width
            };
            Some((x, top + (1.0 - pct(v) / 100.0) * height))
        })
        .collect()
}

fn path_d(points: &[(f64, f64)]) -> String {
    let mut d = String::with_capacity(points.len() * 12);
    for (i, (x, y)) in points.iter().enumerate() {
        w!(d, "{}{x:.1},{y:.1}", if i == 0 { 'M' } else { 'L' });
    }
    d
}

/// GPU % (solid, filled) and RAM % (dashed) trend lines. `gradient_id` must be unique per page.
fn sparkline_svg(gpu: &[Option<f64>], ram_pct: &[Option<f64>], gradient_id: &str) -> String {
    const W: f64 = 280.0;
    const TOP: f64 = 4.0;
    const H: f64 = 38.0;
    let mut svg = String::from(
        r#"<svg class="spark" viewBox="0 0 280 46" preserveAspectRatio="none" role="img" aria-label="GPU and RAM trend">"#,
    );
    let gpu_pts = series_points(gpu, W, TOP, H);
    let ram_pts = series_points(ram_pct, W, TOP, H);
    if gpu_pts.len() < 2 && ram_pts.len() < 2 {
        svg.push_str(r#"<line class="spark-empty" x1="0" y1="23" x2="280" y2="23"/></svg>"#);
        return svg;
    }
    w!(
        svg,
        r##"<defs><linearGradient id="{gradient_id}" x1="0" y1="0" x2="0" y2="1"><stop offset="0%" stop-color="#22c55e" stop-opacity="0.28"/><stop offset="100%" stop-color="#22c55e" stop-opacity="0"/></linearGradient></defs>"##
    );
    svg.push_str(r#"<line class="spark-guide" x1="0" y1="23" x2="280" y2="23"/>"#);
    if ram_pts.len() >= 2 {
        w!(svg, r#"<path class="spark-ram" d="{}"/>"#, path_d(&ram_pts));
    }
    if let (Some(first), Some(last)) = (gpu_pts.first(), gpu_pts.last()) {
        if gpu_pts.len() >= 2 {
            let line = path_d(&gpu_pts);
            let base = TOP + H;
            w!(
                svg,
                r#"<path d="{line}L{:.1},{base:.1}L{:.1},{base:.1}Z" fill="url(#{gradient_id})"/>"#,
                last.0,
                first.0
            );
            w!(svg, r#"<path class="spark-gpu" d="{line}"/>"#);
        }
    }
    svg.push_str("</svg>");
    svg
}

/// Average GPU % per time bin across the history window; `None` where no sample landed.
fn utilization_bins(series: &NodeHistorySeries, since: i64, until: i64) -> Vec<Option<f64>> {
    let span = (until - since).max(1) as f64;
    let mut sums = [(0.0f64, 0u32); UTIL_BINS];
    for (t, value) in series.t.iter().zip(series.gpu.iter()) {
        let Some(v) = value.filter(|x| x.is_finite()) else {
            continue;
        };
        let pos = ((*t - since) as f64 / span * UTIL_BINS as f64).floor();
        let bin = (pos.max(0.0) as usize).min(UTIL_BINS - 1);
        sums[bin].0 += pct(v);
        sums[bin].1 += 1;
    }
    sums.iter()
        .map(|(sum, count)| (*count > 0).then(|| sum / f64::from(*count)))
        .collect()
}

/// One bar per time bin, taller and brighter the busier the GPU was.
fn utilization_bars_svg(bins: &[Option<f64>]) -> String {
    const H: f64 = 28.0;
    let mut svg = String::from(
        r#"<svg class="bars" viewBox="0 0 240 28" preserveAspectRatio="none" role="img" aria-label="GPU load over time">"#,
    );
    for (i, bin) in bins.iter().enumerate() {
        let x = i as f64 * 10.0 + 1.0;
        match bin {
            Some(v) => {
                let class = if *v >= 70.0 {
                    "bar-hot"
                } else if *v >= 25.0 {
                    "bar-mid"
                } else {
                    "bar-low"
                };
                let h = (v / 100.0 * H).max(2.0);
                w!(
                    svg,
                    r#"<rect class="{class}" x="{x:.0}" y="{:.1}" width="8" height="{h:.1}" rx="1.5"/>"#,
                    H - h
                );
            }
            None => w!(
                svg,
                r#"<rect class="bar-none" x="{x:.0}" y="26" width="8" height="2" rx="1"/>"#
            ),
        }
    }
    svg.push_str("</svg>");
    svg
}

// ---------------------------------------------------------------------------
// Sections
// ---------------------------------------------------------------------------

fn meter(class: &str, percent: f64) -> String {
    format!(
        r#"<div class="meter {class}"><i style="width:{:.1}%"></i></div>"#,
        pct(percent)
    )
}

fn tile(label: &str, value: &str, unit: &str, value_class: &str, extra: &str) -> String {
    format!(
        r#"<div class="tile"><div class="tile-lbl">{label}</div><div class="tile-val num {value_class}">{value}<small>{unit}</small></div>{extra}</div>"#
    )
}

fn render_node(
    out: &mut String,
    index: usize,
    node: &WebNode,
    view: &ConsoleView<'_>,
    busy_24h: Option<f64>,
) {
    let (kind, owner) = node_owner(node);
    out.push_str(r#"<article class="card">"#);
    out.push_str(r#"<div class="card-hd"><div>"#);
    out.push_str(r#"<div class="card-name">"#);
    if let Some(short) = node.short_name.as_deref().filter(|s| !s.is_empty()) {
        w!(out, r#"<span class="tag">{}</span> "#, esc(short));
    }
    w!(out, "{}</div>", esc(&node.name));
    let role = if node.role.is_empty() {
        "Compute node"
    } else {
        &node.role
    };
    w!(out, r#"<div class="card-sub">{}</div></div>"#, esc(role));
    w!(
        out,
        r#"<span class="pill {}">{}</span></div>"#,
        kind.pill_class(),
        esc(&owner)
    );

    out.push_str(r#"<div class="tiles">"#);
    let dash = || "—".to_string();
    let gpu = node.gpu_util_pct.filter(|_| node.reachable);
    out.push_str(&tile(
        "GPU",
        &gpu.map_or_else(dash, |v| format!("{:.0}", pct(v))),
        if gpu.is_some() { "%" } else { "" },
        "",
        &meter("meter-gpu", gpu.unwrap_or(0.0)),
    ));
    let power = node.gpu_power_w.filter(|v| node.reachable && v.is_finite());
    out.push_str(&tile(
        "Power",
        &power.map_or_else(dash, |v| format!("{v:.0}")),
        if power.is_some() { " W" } else { "" },
        "",
        "",
    ));
    let temp = node.gpu_temp_c.filter(|v| node.reachable && v.is_finite());
    let temp_class = match temp {
        Some(t) if t >= 85.0 => "hot",
        Some(t) if t >= 75.0 => "warm",
        _ => "",
    };
    out.push_str(&tile(
        "Temp",
        &temp.map_or_else(dash, |v| format!("{v:.0}")),
        if temp.is_some() { " °C" } else { "" },
        temp_class,
        "",
    ));
    out.push_str("</div>");

    let ram = match (node.ram_total_gb, node.ram_used_gb) {
        (Some(total), Some(used)) if node.reachable && total > 0.0 => {
            let free = node.ram_available_gb.unwrap_or((total - used).max(0.0));
            Some((free, total, used / total * 100.0))
        }
        _ => None,
    };
    out.push_str(r#"<div class="ram"><div class="row"><span class="lbl">RAM free</span>"#);
    match ram {
        Some((free, total, used_pct)) => {
            let tight = if free < 4.0 {
                "crit"
            } else if free < 12.0 {
                "tight"
            } else {
                ""
            };
            w!(
                out,
                r#"<span class="num"><strong class="{tight}">{}</strong> <span class="muted">of {}</span></span></div>"#,
                fmt_gb(free),
                fmt_gb(total)
            );
            out.push_str(&meter(&format!("meter-ram {tight}"), used_pct));
        }
        None => {
            out.push_str(r#"<span class="muted">no data</span></div>"#);
            out.push_str(&meter("meter-ram", 0.0));
        }
    }
    out.push_str("</div>");

    out.push_str(r#"<div class="chips">"#);
    if let Some(lease) = &node.active_lease {
        w!(
            out,
            r#"<span class="chip chip-blue">Lease {} · {}"#,
            esc(&owner),
            lease.gpu_mode.as_str()
        );
        if lease.ram_gb > 0.0 {
            w!(out, " · {}", fmt_gb(lease.ram_gb));
        }
        if lease.waiting_tickets > 0 {
            w!(out, " · +{} queued", lease.waiting_tickets);
        }
        out.push_str("</span>");
    }
    if node.external_manual_busy {
        let reason = node
            .external_manual_reason
            .as_deref()
            .unwrap_or("external/manual GPU busy");
        w!(
            out,
            r#"<span class="chip chip-amber">{}</span>"#,
            esc(reason)
        );
    }
    if node.has_resident_service && kind != OwnerKind::Resident {
        out.push_str(r#"<span class="chip">resident service</span>"#);
    }
    if let (Some(used), Some(total)) = (
        node.gpu_vram_used_gb
            .filter(|v| node.reachable && v.is_finite()),
        node.gpu_vram_total_gb
            .filter(|v| node.reachable && v.is_finite() && *v > 0.0),
    ) {
        w!(
            out,
            r#"<span class="chip num">VRAM {} / {}</span>"#,
            fmt_gb(used),
            fmt_gb(total)
        );
    }
    if let Some(metal) = node.metal_alloc_gb.filter(|_| node.reachable) {
        w!(
            out,
            r#"<span class="chip num">Metal {}</span>"#,
            fmt_gb(metal)
        );
    }
    for note in &node.notes {
        w!(out, r#"<span class="chip chip-rose">{}</span>"#, esc(note));
    }
    out.push_str("</div>");

    out.push_str(r#"<div class="util">"#);
    if let Some(busy) = busy_24h {
        w!(
            out,
            r#"<div class="row"><span class="lbl">Busy, last 24h</span><span class="num">{:.0}%</span></div>"#,
            pct(busy)
        );
        out.push_str(&meter("meter-busy", busy));
    }
    let win = window_label(view.hours);
    let series = view
        .history
        .and_then(|h| h.nodes.get(&node.name).map(|s| (h, s)));
    match series {
        Some((hist, series)) if series.t.len() >= 2 => {
            let seen: Vec<f64> = series
                .gpu
                .iter()
                .filter_map(|v| v.filter(|x| x.is_finite()))
                .map(pct)
                .collect();
            let summary = if seen.is_empty() {
                "no GPU samples".to_string()
            } else {
                let avg = seen.iter().sum::<f64>() / seen.len() as f64;
                let peak = seen.iter().copied().fold(0.0, f64::max);
                format!("avg {avg:.0}% · peak {peak:.0}%")
            };
            w!(
                out,
                r#"<div class="row"><span class="lbl">GPU load, last {win}</span><span class="num muted">{summary}</span></div>"#
            );
            out.push_str(&utilization_bars_svg(&utilization_bins(
                series,
                hist.since_epoch,
                hist.until_epoch,
            )));
            let total = series.ram_total.or(node.ram_total_gb).unwrap_or(0.0);
            let ram_pct: Vec<Option<f64>> = series
                .ram
                .iter()
                .map(|v| v.filter(|_| total > 0.0).map(|used| used / total * 100.0))
                .collect();
            out.push_str(&sparkline_svg(&series.gpu, &ram_pct, &format!("sg{index}")));
            out.push_str(
                r#"<div class="legend"><span><i class="sw sw-gpu"></i>GPU %</span><span><i class="sw sw-ram"></i>RAM %</span></div>"#,
            );
        }
        _ => {
            w!(
                out,
                r#"<div class="row"><span class="lbl">GPU load, last {win}</span><span class="muted">collecting</span></div>"#
            );
            out.push_str(&utilization_bars_svg(&[None; UTIL_BINS]));
        }
    }
    out.push_str("</div></article>");
}

fn render_service(out: &mut String, svc: &WebService) {
    let title = svc.model_id.as_deref().unwrap_or(&svc.name);
    out.push_str(r#"<article class="card"><div class="card-hd"><div>"#);
    w!(out, r#"<div class="card-name">{}</div>"#, esc(title));
    w!(
        out,
        r#"<div class="card-sub num">{} · {} · :{}</div></div>"#,
        esc(&svc.name),
        esc(&svc.node),
        svc.port
    );
    w!(
        out,
        r#"<span class="pill {}">{}</span></div>"#,
        if svc.healthy {
            "pill-green"
        } else {
            "pill-rose"
        },
        if svc.healthy { "Healthy" } else { "Down" }
    );

    let gw = svc.gateway.as_ref();
    let cap = gw
        .map_or(svc.max_batch_size.unwrap_or(1), |g| g.max_in_flight)
        .max(1);
    let (p0, p1, p2) = gw.map_or((0, 0, 0), |g| {
        (
            g.active_by_priority.p0,
            g.active_by_priority.p1,
            g.active_by_priority.p2,
        )
    });
    let direct = if gw.is_some() { 0 } else { svc.running };
    let active = gw.map_or(direct, |g| g.active_total);
    let queued = gw.map_or(svc.waiting, |g| g.queued_total);
    out.push_str(r#"<div class="slots"><div class="dots">"#);
    for i in 0..cap.min(MAX_SLOT_DOTS) {
        let class = if i < p0 {
            " p0"
        } else if i < p0 + p1 {
            " p1"
        } else if i < p0 + p1 + p2 {
            " p2"
        } else if i < direct {
            " direct"
        } else {
            ""
        };
        w!(out, r#"<i class="dot-slot{class}"></i>"#);
    }
    w!(out, r#"</div><span class="num">{active} / {cap} slots"#);
    if queued > 0 {
        w!(
            out,
            r#" <span class="pill pill-amber">{queued} queued</span>"#
        );
    }
    out.push_str("</span></div>");

    out.push_str(r#"<div class="stats">"#);
    let cache = svc
        .cache_hit_pct
        .map_or_else(|| "—".to_string(), |p| format!("{:.0}%", pct(p)));
    let ttft = gw.filter(|g| g.ttft_ms.samples > 0).map_or_else(
        || "—".to_string(),
        |g| format!("{} / {}", fmt_ms(g.ttft_ms.p50), fmt_ms(g.ttft_ms.p95)),
    );
    let (third_label, third) = if svc.decode_tok_s > 0.0 {
        ("Decode", format!("{:.1} tok/s", svc.decode_tok_s))
    } else if let Some(g) = gw {
        ("Requests", fmt_count(g.requests_total as f64))
    } else {
        ("Decode", "idle".to_string())
    };
    for (label, value) in [
        ("Cache hit", cache),
        ("TTFT p50 / p95", ttft),
        (third_label, third),
    ] {
        w!(
            out,
            r#"<div><div class="tile-lbl">{label}</div><div class="stat-val num">{value}</div></div>"#
        );
    }
    out.push_str("</div>");

    out.push_str(r#"<div class="chips">"#);
    if let Some(mem) = svc.memory_active_gb {
        w!(
            out,
            r#"<span class="chip num">Model RAM {}</span>"#,
            fmt_gb(mem)
        );
    }
    let mut any_caller = false;
    if let Some(g) = gw {
        for caller in &g.active_callers {
            let prio = caller.priority.as_lower();
            w!(
                out,
                r#"<span class="chip live-{prio}">{} · {} · {}</span>"#,
                esc(&caller.caller),
                caller.priority.as_str(),
                fmt_ms(caller.elapsed_ms as f64)
            );
            any_caller = true;
        }
        for recent in g
            .recent_callers
            .iter()
            .filter(|r| !r.caller.is_empty())
            .take(MAX_RECENT_CALLERS)
        {
            w!(
                out,
                r#"<span class="chip">{} · {} req</span>"#,
                esc(&recent.caller),
                fmt_count(recent.requests as f64)
            );
            any_caller = true;
        }
    }
    if !any_caller {
        w!(
            out,
            r#"<span class="chip muted">{}</span>"#,
            if svc.healthy {
                "Idle, no active callers"
            } else {
                "Service not answering"
            }
        );
    }
    out.push_str("</div></article>");
}

fn render_queue_row(out: &mut String, entry: &WebQueueEntry, now: i64, live: bool) {
    let (class, label) = match entry.state.as_str() {
        "active" => ("pill-blue", "Active"),
        "queued" => ("pill-amber", "Queued"),
        "orphaned" => ("pill-rose", "Restarting"),
        _ => ("pill-slate", "Unknown"),
    };
    w!(
        out,
        r#"<div class="q-row"><div class="q-left"><span class="pill {class}">{label}</span><strong>{}</strong>"#,
        esc(if entry.owner.is_empty() {
            "unknown"
        } else {
            &entry.owner
        })
    );
    if !entry.targets.is_empty() {
        w!(
            out,
            r#"<span class="chip num">{}</span>"#,
            esc(&entry.targets.join(", "))
        );
    }
    out.push_str(r#"</div><div class="q-right num">"#);
    if !entry.priority.is_empty() {
        w!(
            out,
            r#"<span class="pill pill-slate">{}</span>"#,
            esc(&entry.priority)
        );
    }
    w!(out, "<span>GPU {}</span>", entry.gpu_mode.as_str());
    if entry.ram_gb > 0.0 {
        w!(out, "<span>{}</span>", fmt_gb(entry.ram_gb));
    }
    if let Some(age) = entry.age_secs {
        let (before, after) = if entry.state == "active" {
            ("submitted ", " ago")
        } else {
            ("waiting ", "")
        };
        let since = now - age;
        let tick = if live {
            format!(r#" data-since="{since}""#)
        } else {
            String::new()
        };
        w!(
            out,
            r#"<span class="muted">{before}<span{tick}>{}</span>{after}</span>"#,
            fmt_duration(age)
        );
    }
    out.push_str("</div></div>");
}

fn render_ci_job_row(out: &mut String, state_tag: &str, job: &CiJobView) {
    out.push_str(r#"<div class="q-row"><div class="q-left">"#);
    w!(out, r#"<span class="tag">{}</span>"#, esc(state_tag));
    w!(out, r#"<strong>{}</strong>"#, esc(&job.repo));
    if let Some(pr) = job.pr {
        w!(out, r#"<span class="muted num">#{pr}</span>"#);
    }
    w!(out, r#"<span class="muted">{}</span>"#, esc(&job.kind));
    if let Some(shard) = job.shard.as_deref() {
        w!(out, r#"<span class="tag">{}</span>"#, esc(shard));
    }
    out.push_str(r#"</div><div class="q-right num">"#);
    if let Some(age) = job.age_secs {
        w!(out, "<span>{}</span>", format_age_short(age));
    }
    out.push_str("</div></div>");
}

fn render_macserve_section(out: &mut String, ci: &MacserveViewSnapshot, now: i64) {
    const MAX_WAITING_ROWS: usize = 25;
    let right_summary = if !ci.is_ok() {
        "unknown".to_string()
    } else {
        let mut s = format!("{} running · {} waiting", ci.running_count, ci.queued_count);
        if ci.queued_count > 0 {
            if let Some(w) = ci.oldest_wait_s {
                s.push_str(&format!(" · oldest {}", format_age_short(w as i64)));
            }
        }
        s
    };
    section_head(out, "CI on this Mac", &right_summary);
    out.push_str(r#"<section class="card q-list" aria-label="CI on this Mac">"#);

    if !ci.is_ok() {
        let msg = ci.format_unknown_line();
        w!(
            out,
            r#"<div class="muted empty"><i class="dot dot-amber"></i>{}</div>"#,
            esc(&msg)
        );
        out.push_str("</section>");
        return;
    }

    let status_dot = if ci.paused {
        "dot-amber"
    } else if ci.running_count > 0 {
        "dot-green"
    } else {
        ""
    };
    let status_label = if let Some(reason) = ci.pause_reason.as_deref() {
        format!("paused ({reason})")
    } else if ci.running_count > 0 {
        format!("{} running", ci.running_count)
    } else {
        "0 running".to_string()
    };
    let wait_label = if ci.queued_count > 0 {
        match ci.oldest_wait_s {
            Some(w) => format!(
                "{} waiting (oldest {})",
                ci.queued_count,
                format_age_short(w as i64)
            ),
            None => format!("{} waiting", ci.queued_count),
        }
    } else {
        "0 waiting".to_string()
    };
    let img_block = ci.format_image_block(now);
    let excl_win = ci.format_exclusive_window(now);
    let linux_slot = if ci.linux_slot_held { "held" } else { "open" };

    out.push_str(r#"<div class="stats">"#);
    w!(
        out,
        r#"<div><div class="tile-lbl">CI queue</div><div class="stat-val"><i class="dot {status_dot}"></i> {} · {}</div></div>"#,
        esc(&status_label),
        esc(&wait_label)
    );
    w!(
        out,
        r#"<div><div class="tile-lbl">Next image block</div><div class="stat-val num">{}</div></div>"#,
        esc(&img_block)
    );
    w!(
        out,
        r#"<div><div class="tile-lbl">Exclusive window</div><div class="stat-val num">{} · Linux slot {}</div></div>"#,
        esc(&excl_win),
        esc(linux_slot)
    );
    out.push_str("</div>");

    if ci.running.is_empty() && ci.queued.is_empty() {
        out.push_str(
            r#"<div class="muted empty"><i class="dot dot-green"></i>0 running, 0 waiting</div>"#,
        );
    } else {
        for job in &ci.running {
            render_ci_job_row(out, "running", job);
        }
        for job in ci.queued.iter().take(MAX_WAITING_ROWS) {
            render_ci_job_row(out, "waiting", job);
        }
        if ci.queued.len() > MAX_WAITING_ROWS {
            let extra = ci.queued.len() - MAX_WAITING_ROWS;
            w!(
                out,
                r#"<div class="muted" style="font-size:12px;padding:4px 2px">+ {extra} more waiting</div>"#
            );
        }
    }
    out.push_str("</section>");
}

/// `2.5 of 12 CPUs`; a part that was not sent reads as unknown, never as 0.
fn used_of(used: Option<f64>, total: Option<f64>, unit: &str) -> String {
    let short = |v: f64| {
        let rounded = (v * 10.0).round() / 10.0;
        format!("{rounded}")
    };
    match (used, total) {
        (Some(used), Some(total)) => format!("{} of {} {unit}", short(used), short(total)),
        (None, Some(total)) => format!("{} {unit}, use unknown", short(total)),
        (Some(used), None) => format!("{} {unit} used", short(used)),
        (None, None) => format!("{unit} unknown"),
    }
}

fn render_batch_host(out: &mut String, host: &BatchHostView) {
    let (dot, state) = match host.state {
        BatchHostState::Open => ("dot-green", "open"),
        BatchHostState::Closed => ("dot-amber", "closed for new jobs"),
        BatchHostState::Unknown => ("dot-amber", "unknown"),
    };
    w!(
        out,
        r#"<div class="q-row"><div class="q-left"><strong>{}</strong><span class="muted"><i class="dot {dot}"></i> {state}{}</span></div><div class="q-right num">"#,
        esc(&host.name),
        host.reason
            .as_deref()
            .map_or_else(String::new, |r| format!(": {}", esc(r)))
    );
    if host.state == BatchHostState::Unknown {
        let seen = host.age_secs.map_or_else(
            || "no usable reading".into(),
            |age| format!("last seen {} ago", format_age_short(age)),
        );
        w!(out, r#"<span class="muted">{seen}</span>"#);
    } else {
        w!(
            out,
            "<span>{} · {}</span>",
            used_of(host.cpus_used, host.cpus_total, "CPUs"),
            used_of(host.mem_used_gb, host.mem_total_gb, "GB")
        );
        let mut jobs = host
            .jobs_running
            .map_or_else(|| "jobs unknown".into(), |n| format!("{n} running"));
        // Not every scheduler records waiting jobs; then the page says nothing about them.
        if let Some(n) = host.jobs_waiting {
            jobs.push_str(&format!(" · {n} waiting"));
        }
        w!(out, r#"<span class="muted">{jobs}</span>"#);
    }
    out.push_str("</div></div>");
}

fn render_batch_section(out: &mut String, batch: &BatchView) {
    section_head(out, "Batch servers", "managed by fleetup's router");
    out.push_str(r#"<section class="card q-list" aria-label="Batch servers">"#);
    if batch.ok && !batch.hosts.is_empty() {
        for host in &batch.hosts {
            render_batch_host(out, host);
        }
    } else {
        let seen = match batch.age_secs {
            Some(age) if !batch.ok => format!("last seen {} ago", format_age_short(age)),
            _ => "no data".into(),
        };
        w!(
            out,
            r#"<div class="muted empty"><i class="dot dot-amber"></i>unknown ({seen})</div>"#
        );
    }
    out.push_str(
        r#"<div class="muted empty">Numbers are the share for batch jobs, not the whole server. Keel books nothing on these servers.</div></section>"#,
    );
}

/// One line about this account's `keel run` calls of the last 7 days. Jobs from `keel enqueue`
/// leave no receipt, so the line says which runs it means.
fn render_week_line(out: &mut String, week: &WeekSummary) {
    let label = match week
        .from_epoch
        .and_then(|at| DateTime::from_timestamp(at, 0))
    {
        Some(from) if !week.full_week => format!("Since {}", from.format("%-d %b")),
        _ => "Last 7 days".into(),
    };
    let text = if !week.readable {
        "run records unknown".to_string()
    } else if week.runs == 0 && week.unreadable == 0 {
        "no direct runs recorded (queued jobs are not counted)".to_string()
    } else {
        let mut text = format!(
            "{} direct run{} · {} waited over a minute",
            week.runs,
            if week.runs == 1 { "" } else { "s" },
            week.long_waits
        );
        if week.long_waits > 0 {
            text.push_str(&format!(
                " (longest {})",
                format_age_short(week.longest_wait_secs)
            ));
        }
        text.push_str(&format!(" · {} refused or timed out", week.refused));
        if week.undecided > 0 {
            text.push_str(&format!(" · {} still waiting or cut off", week.undecided));
        }
        if week.unreadable > 0 {
            text.push_str(&format!(" · {} records damaged", week.unreadable));
        }
        text
    };
    w!(out, r#"<div class="muted empty num">{label}: {text}</div>"#);
}

fn render_disk(out: &mut String, disk: &WebDiskEntry) {
    let used_pct = if disk.total_gb > 0.0 {
        disk.used_gb / disk.total_gb * 100.0
    } else {
        0.0
    };
    let level = if used_pct >= 90.0 {
        "crit"
    } else if used_pct >= 80.0 {
        "tight"
    } else {
        ""
    };
    w!(
        out,
        r#"<div class="card"><div class="row"><span class="lbl">{}</span><span class="num">{} free <span class="muted">of {}</span></span></div>{}</div>"#,
        esc(&disk.label),
        fmt_gb(disk.free_gb),
        fmt_gb(disk.total_gb),
        meter(&format!("meter-ram {level}"), used_pct)
    );
}

fn section_head(out: &mut String, title: &str, meta: &str) {
    w!(
        out,
        r#"<div class="sec-hd"><h2>{title}</h2><span class="muted num">{meta}</span></div>"#
    );
}

/// Render the whole console document.
pub fn render_console(view: &ConsoleView<'_>) -> String {
    let st = view.state;
    let now = view.now_epoch;
    let snapshot_age = (st.timestamp_epoch > 0).then(|| (now - st.timestamp_epoch).max(0));
    let mut out = String::with_capacity(48 * 1024);

    out.push_str("<!DOCTYPE html>\n<html lang=\"en\">\n<head>\n<meta charset=\"utf-8\">\n");
    out.push_str(
        "<meta name=\"viewport\" content=\"width=device-width,initial-scale=1,viewport-fit=cover\">\n<meta name=\"color-scheme\" content=\"dark\">\n",
    );
    if view.live {
        out.push_str("<noscript><meta http-equiv=\"refresh\" content=\"15\"></noscript>\n");
    } else {
        out.push_str("<meta http-equiv=\"refresh\" content=\"30\">\n");
    }
    out.push_str("<title>Keel Fleet Console</title>\n<style>");
    out.push_str(CONSOLE_CSS);
    out.push_str("</style>\n</head>\n<body>\n");
    w!(
        out,
        r#"<div id="app" data-rendered="{now}" data-snapshot="{}">"#,
        st.timestamp_epoch
    );

    // Header: brand, freshness, pause window, history range.
    out.push_str(r#"<header class="top"><div class="top-in"><div class="brand">"#);
    out.push_str(LOGO_SVG);
    out.push_str(r#"<span class="wordmark">KEEL</span><span class="sub">Fleet Console</span>"#);
    if !view.live {
        let when = Utc
            .timestamp_opt(st.timestamp_epoch, 0)
            .single()
            .filter(|_| st.timestamp_epoch > 0)
            .map(|t| t.format("%Y-%m-%d %H:%M UTC").to_string());
        w!(
            out,
            r#"<span class="pill pill-slate"><i class="dot"></i>Snapshot{}</span>"#,
            when.map(|t| format!(" · {t}")).unwrap_or_default()
        );
    } else {
        match snapshot_age {
            Some(age) => {
                let stale = age > STALE_AFTER_SECS;
                w!(
                    out,
                    r#"<span id="live" class="pill {}"><i class="dot{}"></i><span id="live-word">{}</span> · <span data-since="{}">{}</span> ago</span>"#,
                    if stale { "pill-amber" } else { "pill-green" },
                    if stale { "" } else { " pulse" },
                    if stale { "Stale" } else { "Live" },
                    st.timestamp_epoch,
                    fmt_duration(age)
                );
            }
            None => out.push_str(
                r#"<span id="live" class="pill pill-slate"><i class="dot"></i><span id="live-word">Waiting for telemetry</span></span>"#,
            ),
        }
    }
    out.push_str(r#"</div><div class="controls">"#);
    let window_name = if st.pause_window_label.is_empty() {
        "Pause window".to_string()
    } else {
        format!("{} window", st.pause_window_label)
    };
    let window_open = st.pause_window == "open";
    if st.pause_window != "none" && !st.pause_window.is_empty() {
        let class = match st.pause_window.as_str() {
            "open" => "pill-green",
            "unknown" => "pill-amber",
            _ => "pill-slate",
        };
        w!(
            out,
            r#"<span class="pill {class}">{} · {}</span>"#,
            esc(&window_name),
            esc(&st.pause_window)
        );
    }
    if view.live {
        out.push_str(r#"<nav class="seg" aria-label="History range">"#);
        for hours in [6u32, 24, 168] {
            w!(
                out,
                r#"<a href="?hours={hours}"{}>{}</a>"#,
                if hours == view.hours {
                    r#" class="on""#
                } else {
                    ""
                },
                window_label(hours)
            );
        }
        out.push_str("</nav>");
    }
    out.push_str("</div></div></header>\n<main class=\"wrap\">");

    // Banners.
    if window_open {
        out.push_str(r#"<div class="banner banner-green"><i class="dot pulse"></i><span>"#);
        w!(out, "{} is open", esc(&window_name));
        match st.pause_window_until_epoch {
            Some(until) if until > now => w!(
                out,
                r#" · closes in <strong class="num" data-until="{until}">{}</strong>"#,
                fmt_duration(until - now)
            ),
            Some(_) => out.push_str(" · closing now"),
            None => out.push_str(" · no closing time published"),
        }
        out.push_str("</span></div>");
    }
    let external: Vec<&str> = st
        .nodes
        .iter()
        .filter(|n| n.external_manual_busy)
        .map(|n| n.name.as_str())
        .collect();
    if !external.is_empty() {
        w!(
            out,
            r#"<div class="banner" role="alert"><i class="dot dot-amber"></i><span>External/manual GPU work on {} · queued jobs wait for it</span></div>"#,
            esc(&external.join(", "))
        );
    }

    // Summary tiles.
    let online: Vec<&WebNode> = st.nodes.iter().filter(|n| n.reachable).collect();
    let free_ram: f64 = online.iter().filter_map(|n| n.ram_available_gb).sum();
    let total_ram: f64 = online.iter().filter_map(|n| n.ram_total_gb).sum();
    let used_pct = if total_ram > 0.0 {
        (total_ram - free_ram) / total_ram * 100.0
    } else {
        0.0
    };
    let mut owners: Vec<&str> = Vec::new();
    for lease in st.nodes.iter().filter_map(|n| n.active_lease.as_ref()) {
        if !owners.contains(&lease.owner.as_str()) {
            owners.push(&lease.owner);
        }
    }
    let leased = st.nodes.iter().filter(|n| n.active_lease.is_some()).count();
    let waiting = st
        .queue
        .iter()
        .filter(|q| q.state != "active")
        .count()
        .max(st.queue_total);
    let healthy = st.services.iter().filter(|s| s.healthy).count();
    let (mut streams, mut stream_cap, mut stream_queue) = (0usize, 0usize, 0usize);
    for svc in &st.services {
        match &svc.gateway {
            Some(g) => {
                streams += g.active_total;
                stream_cap += g.max_in_flight;
                stream_queue += g.queued_total;
            }
            None => {
                streams += svc.running;
                stream_cap += svc.max_batch_size.unwrap_or(1);
                stream_queue += svc.waiting;
            }
        }
    }
    let wi = &st.worth_it_24h;
    out.push_str(r#"<section class="kpis" aria-label="Fleet summary">"#);
    w!(
        out,
        r#"<div class="kpi"><div class="kpi-lbl">Free RAM</div><div class="kpi-val num">{}</div><div class="kpi-sub">of {} · {}/{} machines online</div>{}</div>"#,
        fmt_gb(free_ram),
        fmt_gb(total_ram),
        online.len(),
        st.nodes.len(),
        meter("meter-ram", used_pct)
    );
    w!(
        out,
        r#"<div class="kpi"><div class="kpi-lbl">GPU leases</div><div class="kpi-val num">{leased} active</div><div class="kpi-sub">{}{waiting} waiting</div></div>"#,
        if owners.is_empty() {
            String::new()
        } else {
            format!("{} · ", esc(&owners.join(", ")))
        }
    );
    w!(
        out,
        r#"<div class="kpi"><div class="kpi-lbl">Model streams</div><div class="kpi-val num">{streams} / {stream_cap}</div><div class="kpi-sub">{stream_queue} queued · {healthy}/{} services healthy</div></div>"#,
        st.services.len()
    );
    let mut value_parts = Vec::new();
    if let Some(cache) = wi.cache_hit_pct_24h {
        value_parts.push(format!("{:.0}% cache hits", pct(cache)));
    }
    if wi.total_idle_ram_gb_hours_24h > 0.0 {
        value_parts.push(format!(
            "{} GB·h idle model RAM",
            fmt_count(wi.total_idle_ram_gb_hours_24h)
        ));
    }
    if value_parts.is_empty() {
        value_parts.push(format!("{:.0}h of telemetry", wi.coverage_hours.max(0.0)));
    }
    w!(
        out,
        r#"<div class="kpi"><div class="kpi-lbl">Tokens, last 24h</div><div class="kpi-val num">{}</div><div class="kpi-sub">{}</div></div>"#,
        wi.tokens_24h
            .map_or_else(|| "not measured".into(), |n| fmt_count(n as f64)),
        value_parts.join(" · ")
    );
    out.push_str("</section>");

    // Machines.
    section_head(
        &mut out,
        "Machines",
        &format!("{}/{} online", online.len(), st.nodes.len()),
    );
    out.push_str(r#"<section class="grid" aria-label="Machines">"#);
    for (index, node) in st.nodes.iter().enumerate() {
        let busy = wi
            .by_node
            .iter()
            .find(|score| score.node == node.name)
            .map(|score| score.useful_pct_24h);
        render_node(&mut out, index, node, view, busy);
    }
    out.push_str("</section>");

    // Leases and queue: what holds each machine now (from telemetry), then every queue ticket
    // that is not one of those leases.
    let mut rows = String::new();
    let mut shown = vec![false; st.queue.len()];
    let mut active_rows = 0usize;
    for node in &st.nodes {
        let Some(lease) = &node.active_lease else {
            continue;
        };
        let ticket = st.queue.iter().position(|q| {
            q.state == "active"
                && q.targets
                    .iter()
                    .any(|t| *t == node.lock_target || *t == node.name)
        });
        if let Some(i) = ticket {
            shown[i] = true;
        }
        let ticket = ticket.map(|i| &st.queue[i]);
        render_queue_row(
            &mut rows,
            &WebQueueEntry {
                state: "active".into(),
                priority: ticket.map(|q| q.priority.clone()).unwrap_or_default(),
                targets: vec![node.name.clone()],
                gpu_mode: lease.gpu_mode,
                ram_gb: lease.ram_gb,
                owner: lease.owner.clone(),
                age_secs: ticket.and_then(|q| q.age_secs),
            },
            now,
            view.live,
        );
        active_rows += 1;
    }
    let mut waiting_rows = 0usize;
    for (entry, _) in st.queue.iter().zip(&shown).filter(|(_, shown)| !**shown) {
        if entry.state == "active" {
            active_rows += 1;
        } else {
            waiting_rows += 1;
        }
        render_queue_row(&mut rows, entry, now, view.live);
    }
    section_head(
        &mut out,
        "Leases &amp; queue",
        &format!("{active_rows} active · {waiting_rows} waiting"),
    );
    out.push_str(r#"<section class="card q-list" aria-label="Leases and queue">"#);
    if rows.is_empty() {
        out.push_str(
            r#"<div class="muted empty"><i class="dot dot-green"></i>No active leases, nothing queued</div>"#,
        );
    }
    out.push_str(&rows);
    if let Some(week) = &st.week {
        render_week_line(&mut out, week);
    }
    out.push_str("</section>");

    // CI on this Mac (read-only macserve view, when configured).
    if let Some(ci) = &st.macserve {
        render_macserve_section(&mut out, ci, now);
    }

    // Servers booked by another scheduler (read-only, when configured).
    if let Some(batch) = &st.batch {
        render_batch_section(&mut out, batch);
    }

    // Services.
    if !st.services.is_empty() {
        section_head(
            &mut out,
            "Model services",
            &format!("{healthy}/{} healthy", st.services.len()),
        );
        out.push_str(r#"<div class="health" aria-label="Service health">"#);
        for svc in &st.services {
            w!(
                out,
                r#"<span class="chip {}"><i class="dot {}"></i><span class="num">:{}</span> {} · {}</span>"#,
                if svc.healthy { "chip-ok" } else { "chip-rose" },
                if svc.healthy { "dot-green" } else { "dot-rose" },
                svc.port,
                esc(&svc.name),
                if svc.healthy { "up" } else { "down" }
            );
        }
        out.push_str(r#"</div><section class="grid" aria-label="Model services">"#);
        for svc in &st.services {
            render_service(&mut out, svc);
        }
        out.push_str("</section>");
    }

    // Disks.
    if !st.disks.is_empty() {
        section_head(&mut out, "Disks", &format!("{} volumes", st.disks.len()));
        out.push_str(r#"<section class="grid" aria-label="Disks">"#);
        for disk in &st.disks {
            render_disk(&mut out, disk);
        }
        out.push_str("</section>");
    }

    out.push_str(
        r#"<footer class="foot"><span>Keel · read-only · sizes in decimal GB · zero prompt logging</span>"#,
    );
    if let Some(rendered) = Utc.timestamp_opt(now, 0).single() {
        w!(
            out,
            r#"<span class="num">page built {}</span>"#,
            rendered.format("%H:%M:%S UTC")
        );
    }
    out.push_str("</footer></main></div>\n");
    if view.live {
        out.push_str("<script>");
        out.push_str(CONSOLE_JS);
        out.push_str("</script>\n");
    }
    out.push_str("</body>\n</html>\n");
    out
}

const LOGO_SVG: &str = r##"<svg class="logo" width="26" height="26" viewBox="0 0 26 26" fill="none" aria-hidden="true"><rect x="0.5" y="0.5" width="25" height="25" rx="7" fill="#141c2b" stroke="#2a3446"/><path d="M7.5 16.5L13 7.5L18.5 16.5H7.5Z" stroke="#38bdf8" stroke-width="1.6" stroke-linejoin="round"/><path d="M13 7.5V18.5" stroke="#818cf8" stroke-width="1.4" stroke-linecap="round"/></svg>"##;

/// Live refresh: re-fetch this page, swap in the freshly rendered `#app`, and tick the
/// countdown and age labels between refreshes. Text is only ever set through `textContent`.
const CONSOLE_JS: &str = r#"(function(){
'use strict';
var app=document.getElementById('app');
if(!app||!window.fetch||!window.DOMParser)return;
var skew=Number(app.getAttribute('data-rendered'))-Date.now()/1000;
var fails=0,refreshTimer=null,tickTimer=null;
function pad(n){return n<10?'0'+n:''+n;}
function span(s){
  s=Math.max(0,Math.round(s));
  if(s<60)return s+'s';
  if(s<3600)return Math.floor(s/60)+'m '+pad(s%60)+'s';
  if(s<86400)return Math.floor(s/3600)+'h '+pad(Math.floor(s%3600/60))+'m';
  return Math.floor(s/86400)+'d '+Math.floor(s%86400/3600)+'h';
}
function tick(){
  var now=Date.now()/1000+skew,i,els=document.querySelectorAll('[data-until]');
  for(i=0;i<els.length;i++){
    var left=Number(els[i].getAttribute('data-until'))-now;
    els[i].textContent=left>0?span(left):'0s';
  }
  els=document.querySelectorAll('[data-since]');
  for(i=0;i<els.length;i++){
    els[i].textContent=span(now-Number(els[i].getAttribute('data-since')));
  }
  var live=document.getElementById('live'),word=document.getElementById('live-word');
  var snap=Number(app.getAttribute('data-snapshot'));
  if(!live||!word||!snap)return;
  var age=now-snap;
  if(fails>=2){live.className='pill pill-rose';word.textContent='Offline';}
  else if(age>45){live.className='pill pill-amber';word.textContent='Stale';}
  else{live.className='pill pill-green';word.textContent='Live';}
}
function refresh(){
  fetch(location.pathname+location.search,{cache:'no-store'}).then(function(r){
    if(!r.ok)throw new Error('HTTP '+r.status);
    return r.text();
  }).then(function(html){
    var fresh=new DOMParser().parseFromString(html,'text/html').getElementById('app');
    if(!fresh)throw new Error('no app');
    skew=Number(fresh.getAttribute('data-rendered'))-Date.now()/1000;
    app.setAttribute('data-snapshot',fresh.getAttribute('data-snapshot'));
    var kids=[];
    while(fresh.firstChild){kids.push(document.adoptNode(fresh.removeChild(fresh.firstChild)));}
    app.replaceChildren.apply(app,kids);
    fails=0;tick();
  }).catch(function(){fails++;tick();});
}
function start(){
  stop();
  refreshTimer=setInterval(refresh,5000);
  tickTimer=setInterval(tick,1000);
}
function stop(){
  if(refreshTimer){clearInterval(refreshTimer);refreshTimer=null;}
  if(tickTimer){clearInterval(tickTimer);tickTimer=null;}
}
document.addEventListener('visibilitychange',function(){
  if(document.visibilityState==='hidden'){stop();}else{refresh();start();}
});
tick();start();
})();"#;

const CONSOLE_CSS: &str = r#"
:root{--bg:#0b0e14;--surface:#141923;--surface-2:#1a2130;--border:rgba(255,255,255,.08);--border-2:rgba(255,255,255,.14);--fg:#f0f4f8;--fg-2:#a0aec0;--muted:#6b7a90;--green:#22c55e;--blue:#38bdf8;--amber:#f59e0b;--rose:#f43f5e;--indigo:#818cf8;--r:14px;--sans:-apple-system,BlinkMacSystemFont,"SF Pro Text","Segoe UI",system-ui,sans-serif;--mono:"SF Mono",ui-monospace,SFMono-Regular,Menlo,Consolas,monospace}
*,*::before,*::after{box-sizing:border-box}
html,body{margin:0;padding:0;background:var(--bg);color:var(--fg);font-family:var(--sans);font-size:14px;line-height:1.45;-webkit-font-smoothing:antialiased;-webkit-text-size-adjust:100%}
body{min-height:100vh;padding-bottom:calc(24px + env(safe-area-inset-bottom,0px))}
h2{margin:0;font-size:12px;font-weight:700;letter-spacing:.08em;text-transform:uppercase;color:var(--fg-2)}
a{color:inherit;text-decoration:none}
strong{font-weight:650}
small{font-size:.6em;font-weight:600;color:var(--fg-2)}
.num{font-family:var(--mono);font-variant-numeric:tabular-nums}
.muted{color:var(--muted)}
.top{position:sticky;top:0;z-index:30;background:rgba(11,14,20,.86);-webkit-backdrop-filter:blur(14px);backdrop-filter:blur(14px);border-bottom:1px solid var(--border);padding-top:env(safe-area-inset-top,0px)}
.top-in{max-width:1120px;margin:0 auto;padding:10px 14px;display:flex;flex-wrap:wrap;align-items:center;justify-content:space-between;gap:8px}
.brand,.controls{display:flex;align-items:center;gap:8px;flex-wrap:wrap;min-width:0}
.logo{flex-shrink:0}
.wordmark{font-size:15px;font-weight:700;letter-spacing:.12em}
.sub{font-size:12px;color:var(--muted);font-weight:600}
.wrap{max-width:1120px;margin:0 auto;padding:14px}
.pill{display:inline-flex;align-items:center;gap:6px;padding:4px 9px;border-radius:999px;font-size:11.5px;font-weight:650;border:1px solid transparent;white-space:nowrap;max-width:100%;overflow:hidden;text-overflow:ellipsis}
.pill-green{background:rgba(34,197,94,.13);color:#4ade80;border-color:rgba(34,197,94,.24)}
.pill-blue{background:rgba(56,189,248,.13);color:#7dd3fc;border-color:rgba(56,189,248,.24)}
.pill-amber{background:rgba(245,158,11,.14);color:#fbbf24;border-color:rgba(245,158,11,.28)}
.pill-rose{background:rgba(244,63,94,.14);color:#fb7185;border-color:rgba(244,63,94,.28)}
.pill-indigo{background:rgba(129,140,248,.14);color:#a5b4fc;border-color:rgba(129,140,248,.26)}
.pill-slate{background:rgba(148,163,184,.12);color:#cbd5e1;border-color:rgba(148,163,184,.2)}
.dot{width:7px;height:7px;border-radius:50%;flex-shrink:0;background:currentColor;display:inline-block}
.dot-green{background:var(--green)}.dot-amber{background:var(--amber)}.dot-rose{background:var(--rose)}
.pulse{animation:pulse 2.2s infinite}
@keyframes pulse{0%{box-shadow:0 0 0 0 rgba(34,197,94,.55)}70%{box-shadow:0 0 0 6px rgba(34,197,94,0)}100%{box-shadow:0 0 0 0 rgba(34,197,94,0)}}
.seg{display:inline-flex;background:var(--surface);border:1px solid var(--border);border-radius:9px;padding:2px;gap:2px}
.seg a{font-family:var(--mono);font-size:11.5px;font-weight:600;color:var(--fg-2);padding:5px 10px;border-radius:7px}
.seg a.on{background:var(--surface-2);color:var(--fg);box-shadow:inset 0 0 0 1px var(--border-2)}
.banner{display:flex;align-items:center;gap:10px;padding:10px 13px;border-radius:10px;margin-bottom:12px;background:rgba(245,158,11,.11);border:1px solid rgba(245,158,11,.32);color:#fcd34d;font-size:13px;font-weight:500}
.banner-green{background:rgba(34,197,94,.1);border-color:rgba(34,197,94,.3);color:#86efac}
.kpis{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:10px}
.kpi{background:var(--surface);border:1px solid var(--border);border-radius:var(--r);padding:12px 13px;min-height:92px;display:flex;flex-direction:column;justify-content:space-between}
.kpi-lbl,.tile-lbl{font-size:10.5px;font-weight:650;color:var(--muted);letter-spacing:.05em;text-transform:uppercase}
.kpi-val{font-size:21px;font-weight:700;letter-spacing:-.02em;margin:4px 0 3px;line-height:1.15}
.kpi-sub{font-size:11.5px;color:var(--muted);line-height:1.35}
.sec-hd{display:flex;align-items:center;justify-content:space-between;gap:8px;margin:20px 0 9px;font-size:12px}
.grid{display:grid;grid-template-columns:minmax(0,1fr);gap:12px}
@media(min-width:860px){.kpis{grid-template-columns:repeat(4,minmax(0,1fr));gap:12px}.grid{grid-template-columns:repeat(2,minmax(0,1fr))}}
.card{background:var(--surface);border:1px solid var(--border);border-radius:var(--r);padding:14px 15px;min-width:0}
.card-hd{display:flex;flex-wrap:wrap;align-items:flex-start;justify-content:space-between;gap:10px;margin-bottom:12px}
.card-hd>div{flex:1 1 55%;min-width:0}.card-hd .pill{white-space:normal}
.card-name{font-size:15px;font-weight:650;letter-spacing:-.01em;word-break:break-word}
.card-sub{font-size:12px;color:var(--muted);margin-top:1px;word-break:break-word}
.tag{display:inline-block;font-family:var(--mono);font-size:10.5px;font-weight:700;letter-spacing:.06em;padding:1px 6px;border-radius:5px;background:var(--surface-2);border:1px solid var(--border-2);color:var(--fg-2);vertical-align:1px}
.tiles{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:8px;margin-bottom:11px}
.tile{background:rgba(255,255,255,.028);border:1px solid var(--border);border-radius:10px;padding:8px 10px;min-width:0}
.tile-val{font-size:20px;font-weight:700;letter-spacing:-.02em;line-height:1.2;margin-top:2px}
.tile-val.warm{color:#fbbf24}.tile-val.hot{color:#fb7185}
.row{display:flex;align-items:baseline;justify-content:space-between;gap:8px;font-size:12px;margin-bottom:5px}
.lbl{color:var(--fg-2);font-weight:500}
.tight{color:#fbbf24}.crit{color:#fb7185}
.meter{height:6px;border-radius:99px;background:rgba(255,255,255,.07);overflow:hidden;margin-top:6px}
.meter i{display:block;height:100%;border-radius:99px;background:linear-gradient(90deg,var(--blue),var(--indigo))}
.meter-gpu i{background:linear-gradient(90deg,#16a34a,#4ade80)}
.meter-busy i{background:linear-gradient(90deg,#0ea5e9,#22c55e)}
.meter.tight i{background:linear-gradient(90deg,#f59e0b,#f97316)}
.meter.crit i{background:linear-gradient(90deg,#f43f5e,#fb7185)}
.ram{margin-bottom:11px}.ram .meter{height:8px;margin-top:0}
.chips,.health{display:flex;flex-wrap:wrap;gap:6px;margin-bottom:10px}
.chip{display:inline-flex;align-items:center;gap:5px;padding:3px 8px;border-radius:7px;background:var(--surface-2);border:1px solid var(--border);font-size:11.5px;color:var(--fg-2);max-width:100%;word-break:break-word}
.chip-blue{background:rgba(56,189,248,.12);border-color:rgba(56,189,248,.26);color:#bae6fd}
.chip-amber{background:rgba(245,158,11,.13);border-color:rgba(245,158,11,.3);color:#fcd34d}
.chip-rose{background:rgba(244,63,94,.13);border-color:rgba(244,63,94,.3);color:#fda4af}
.chip-ok{background:rgba(34,197,94,.1);border-color:rgba(34,197,94,.26);color:#bbf7d0}
.live-p0{background:rgba(34,197,94,.12);border-color:rgba(34,197,94,.28);color:#dcfce7}
.live-p1{background:rgba(56,189,248,.12);border-color:rgba(56,189,248,.28);color:#e0f2fe}
.live-p2{background:rgba(245,158,11,.12);border-color:rgba(245,158,11,.28);color:#fef3c7}
.util{margin-top:4px;padding-top:10px;border-top:1px solid var(--border)}
.util .meter{margin:0 0 10px}
.bars{display:block;width:100%;height:28px;margin-bottom:6px}
.bar-low{fill:#334155}.bar-mid{fill:#0ea5e9}.bar-hot{fill:#22c55e}.bar-none{fill:rgba(255,255,255,.1)}
.spark{display:block;width:100%;height:44px}
.spark-gpu{fill:none;stroke:#22c55e;stroke-width:1.75;stroke-linecap:round;stroke-linejoin:round;vector-effect:non-scaling-stroke}
.spark-ram{fill:none;stroke:rgba(56,189,248,.7);stroke-width:1.4;stroke-dasharray:3 2.5;vector-effect:non-scaling-stroke}
.spark-guide{stroke:rgba(255,255,255,.06);stroke-width:1}
.spark-empty{stroke:rgba(255,255,255,.1);stroke-width:1;stroke-dasharray:3 4}
.legend{display:flex;gap:12px;font-size:11px;color:var(--muted);margin-top:3px}
.sw{display:inline-block;width:10px;height:2px;border-radius:2px;margin-right:4px;vertical-align:middle}
.sw-gpu{background:#22c55e}.sw-ram{background:#38bdf8}
.slots{display:flex;align-items:center;justify-content:space-between;gap:10px;flex-wrap:wrap;margin:2px 0 11px;font-size:12px}
.dots{display:flex;gap:5px;flex-wrap:wrap}
.dot-slot{display:inline-block;width:16px;height:9px;border-radius:4px;background:rgba(255,255,255,.09);border:1px solid rgba(255,255,255,.08)}
.dot-slot.p0{background:var(--green);border-color:rgba(74,222,128,.6)}
.dot-slot.p1{background:var(--blue);border-color:rgba(125,211,252,.6)}
.dot-slot.p2{background:var(--amber);border-color:rgba(251,191,36,.6)}
.dot-slot.direct{background:var(--indigo);border-color:rgba(165,180,252,.6)}
.stats{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:8px;padding:9px 10px;border-radius:10px;background:rgba(255,255,255,.025);border:1px solid var(--border);margin-bottom:10px}
.stat-val{font-size:13px;font-weight:600;margin-top:2px}
.q-list{display:flex;flex-direction:column;gap:8px}
.q-row{display:flex;flex-wrap:wrap;align-items:center;justify-content:space-between;gap:8px;padding:9px 11px;border-radius:10px;background:var(--surface-2);border:1px solid var(--border)}
.q-left,.q-right{display:flex;align-items:center;gap:8px;flex-wrap:wrap;min-width:0}
.q-right{font-size:12px;color:var(--fg-2)}
.empty{display:flex;align-items:center;gap:8px;font-size:13px;padding:4px 2px}
.foot{margin-top:24px;padding-top:13px;border-top:1px solid var(--border);display:flex;flex-wrap:wrap;justify-content:space-between;gap:8px;font-size:11.5px;color:var(--muted)}
"#;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::gateway::{LatencyPercentiles, PriorityCounts};
    use crate::queue::GpuMode;
    use crate::telemetry::{WorthItNodeScore, WorthItSummary};
    use crate::web::{WebActiveCaller, WebCallerSummary, WebGatewayStats, WebNodeLease};
    use std::collections::BTreeMap;

    const NOW: i64 = 1_796_123_724;
    const XSS: &str = r#"</span><script>alert(1)</script><img src=x onerror="alert(2)">'&"#;

    fn node(name: &str, short: &str) -> WebNode {
        WebNode {
            name: name.into(),
            short_name: Some(short.into()),
            role: "Linux GPU · Worker".into(),
            reachable: true,
            ram_total_gb: Some(130.66),
            ram_used_gb: Some(55.13),
            ram_available_gb: Some(75.53),
            gpu_util_pct: Some(93.0),
            gpu_temp_c: Some(69.0),
            gpu_power_w: Some(45.27),
            gpu_vram_used_gb: None,
            gpu_vram_total_gb: None,
            cpu: None,
            metal_alloc_gb: None,
            has_resident_service: false,
            external_manual_busy: false,
            external_manual_reason: None,
            active_lease: None,
            notes: Vec::new(),
            owner: String::new(),
            lock_target: name.into(),
        }
    }

    fn lease(owner: &str) -> WebNodeLease {
        WebNodeLease {
            owner: owner.into(),
            gpu_mode: GpuMode::Exclusive,
            ram_gb: 48.0,
            waiting_tickets: 1,
        }
    }

    fn service(name: &str, port: u16, healthy: bool) -> WebService {
        WebService {
            name: name.into(),
            node: "gpu-node-2".into(),
            port,
            healthy,
            model_id: Some("llama-70b-fp8".into()),
            max_batch_size: Some(4),
            running: 2,
            waiting: 0,
            decode_tok_s: 56.5,
            prefill_tok_s: 0.0,
            cache_hit_pct: Some(58.9),
            memory_active_gb: Some(113.08),
            gateway: Some(WebGatewayStats {
                uptime_secs: 360_260,
                max_in_flight: 4,
                p0_reserved_lanes: 1,
                effective_p2_cap: 2,
                active_total: 2,
                active_by_priority: PriorityCounts {
                    p0: 0,
                    p1: 0,
                    p2: 2,
                },
                active_large_prefills: 0,
                queued_total: 4,
                queued_by_priority: PriorityCounts::default(),
                active_callers: vec![WebActiveCaller {
                    caller: "client-a/batch".into(),
                    priority: crate::config::Priority::P2,
                    elapsed_ms: 18_461,
                    large_prefill: false,
                }],
                recent_callers: vec![WebCallerSummary {
                    caller: "worker-c/eval".into(),
                    requests: 6674,
                    active: 0,
                    avg_ttft_ms: 25_030.6,
                }],
                requests_total: 8897,
                completed_ok: 724,
                errors_5xx: 0,
                rejected_429: 0,
                rejected_503: 0,
                ttft_ms: LatencyPercentiles {
                    p50: 9867.3,
                    p95: 28_434.3,
                    samples: 512,
                },
                wait_ms: LatencyPercentiles::default(),
                last_p0_activity_secs_ago: None,
            }),
        }
    }

    fn fleet() -> WebStateResponse {
        let mut mac = node("mac-workstation", "MAC");
        mac.ram_total_gb = Some(274.88);
        mac.ram_used_gb = Some(156.76);
        mac.ram_available_gb = Some(118.12);
        mac.gpu_temp_c = None;
        mac.gpu_power_w = None;
        mac.metal_alloc_gb = Some(115.91);
        mac.active_lease = Some(lease("worker-a"));
        let mut top = node("gpu-node-1", "GPU1");
        top.active_lease = Some(lease("worker-b"));
        let mut middle = node("gpu-node-2", "GPU2");
        middle.has_resident_service = true;
        middle.gpu_temp_c = Some(85.0);
        middle.ram_available_gb = Some(7.55);
        let bottom = node("gpu-node-3", "GPU3");
        WebStateResponse {
            timestamp_utc: "2026-12-01T11:15:24Z".into(),
            timestamp_epoch: NOW - 6,
            server_epoch: NOW,
            pause_window: "closed".into(),
            pause_window_until_epoch: None,
            pause_window_label: "Nightly batch".into(),
            nodes: vec![mac, top, middle, bottom],
            services: vec![
                service("cluster-llm", 8888, true),
                service("mac-llm", 8082, true),
                service("mac-tts", 18_794, false),
            ],
            queue_total: 1,
            queue: vec![
                WebQueueEntry {
                    state: "active".into(),
                    priority: "P1".into(),
                    targets: vec!["gpu-node-1".into()],
                    gpu_mode: GpuMode::Exclusive,
                    ram_gb: 48.0,
                    owner: "worker-b".into(),
                    age_secs: Some(780),
                },
                WebQueueEntry {
                    state: "queued".into(),
                    priority: "P2".into(),
                    targets: vec!["gpu-node-1".into()],
                    gpu_mode: GpuMode::Exclusive,
                    ram_gb: 0.0,
                    owner: "worker-a".into(),
                    age_secs: Some(95),
                },
                WebQueueEntry {
                    state: "orphaned".into(),
                    priority: "P2".into(),
                    targets: vec!["gpu-node-3".into()],
                    gpu_mode: GpuMode::Shared,
                    ram_gb: 0.5,
                    owner: "worker-c".into(),
                    age_secs: None,
                },
            ],
            worth_it_24h: WorthItSummary {
                window_hours: 24.0,
                coverage_hours: 24.0,
                tokens_24h: Some(865_664),
                cache_hit_pct_24h: Some(81.0),
                total_idle_ram_gb_hours_24h: 2487.4,
                tokens_per_kwh: None,
                by_node: vec![WorthItNodeScore {
                    node: "mac-workstation".into(),
                    useful_pct_24h: 52.7,
                    idle_ram_gb_hours_24h: 0.0,
                    avg_power_w_24h: None,
                    coverage_hours: 24.0,
                    samples_24h: 5760,
                }],
            },
            disks: vec![WebDiskEntry {
                label: "Fleet SSD".into(),
                used_gb: 1420.5,
                total_gb: 4000.0,
                free_gb: 2579.5,
            }],
            macserve: None,
            batch: None,
            week: None,
        }
    }

    fn history(names: &[&str]) -> WebHistoryResponse {
        let since = NOW - 24 * 3600;
        let mut nodes = BTreeMap::new();
        for name in names {
            let t: Vec<i64> = (0..96).map(|i| since + i * 900).collect();
            nodes.insert(
                (*name).to_string(),
                NodeHistorySeries {
                    ram: t.iter().map(|_| Some(60.0)).collect(),
                    ram_total: Some(130.66),
                    gpu: (0..96)
                        .map(|i| (i % 7 != 0).then_some((i * 3 % 100) as f64))
                        .collect(),
                    watts: None,
                    temp: None,
                    t,
                },
            );
        }
        WebHistoryResponse {
            hours: 24,
            bucket_secs: 864,
            since_epoch: since,
            until_epoch: NOW,
            nodes,
            services: BTreeMap::new(),
        }
    }

    fn render(state: &WebStateResponse, hist: Option<&WebHistoryResponse>, live: bool) -> String {
        render_console(&ConsoleView {
            state,
            history: hist,
            hours: 24,
            now_epoch: NOW,
            live,
        })
    }

    const VOID: &[&str] = &["meta", "br", "hr", "img", "input", "link"];

    /// Strict well-formedness check: every tag closes in order, every attribute value is
    /// double-quoted, and no raw `<` or `>` appears in text.
    fn assert_well_formed(html: &str) {
        let doc = html
            .strip_prefix("<!DOCTYPE html>")
            .expect("document must start with the HTML5 doctype");
        let mut stack: Vec<String> = Vec::new();
        let mut rest = doc;
        while let Some(open) = rest.find('<') {
            let text = &rest[..open];
            assert!(!text.contains('>'), "stray '>' in text: {text:?}");
            let close = rest[open..]
                .find('>')
                .map(|i| open + i)
                .expect("unterminated tag");
            let tag = &rest[open + 1..close];
            assert!(!tag.contains('<'), "stray '<' inside tag: {tag:?}");
            rest = &rest[close + 1..];
            if let Some(name) = tag.strip_prefix('/') {
                let top = stack
                    .pop()
                    .unwrap_or_else(|| panic!("unexpected </{name}>"));
                assert_eq!(top, name, "mismatched closing tag");
                continue;
            }
            let self_closing = tag.ends_with('/');
            let body = tag.trim_end_matches('/');
            let (name, attrs) = body.split_once(' ').unwrap_or((body, ""));
            assert!(
                !name.is_empty() && name.chars().all(|c| c.is_ascii_alphanumeric()),
                "bad tag name: {tag:?}"
            );
            let mut attrs = attrs.trim();
            while !attrs.is_empty() {
                let eq = attrs
                    .find('=')
                    .unwrap_or_else(|| panic!("attribute without a value in <{tag}>"));
                let key = &attrs[..eq];
                assert!(
                    key.chars().all(|c| c.is_ascii_alphanumeric() || c == '-'),
                    "bad attribute name {key:?} in <{tag}>"
                );
                let value = attrs[eq + 1..]
                    .strip_prefix('"')
                    .unwrap_or_else(|| panic!("unquoted attribute {key} in <{tag}>"));
                let end = value
                    .find('"')
                    .unwrap_or_else(|| panic!("unterminated attribute {key} in <{tag}>"));
                attrs = value[end + 1..].trim_start();
            }
            if matches!(name, "script" | "style") {
                let closing = format!("</{name}>");
                let end = rest
                    .find(&closing)
                    .unwrap_or_else(|| panic!("unterminated <{name}>"));
                rest = &rest[end + closing.len()..];
            } else if !self_closing && !VOID.contains(&name) {
                stack.push(name.to_string());
            }
        }
        assert!(rest.trim().is_empty(), "trailing text: {rest:?}");
        assert!(stack.is_empty(), "unclosed tags: {stack:?}");
    }

    #[test]
    fn page_is_well_formed_html_in_every_mode() {
        let state = fleet();
        let hist = history(&["mac-workstation", "gpu-node-1", "gpu-node-2", "gpu-node-3"]);
        for (hist, live) in [
            (Some(&hist), true),
            (Some(&hist), false),
            (None, true),
            (None, false),
        ] {
            assert_well_formed(&render(&state, hist, live));
        }
        let mut empty = fleet();
        empty.nodes.clear();
        empty.services.clear();
        empty.queue.clear();
        empty.disks.clear();
        empty.timestamp_epoch = 0;
        assert_well_formed(&render(&empty, None, true));
    }

    #[test]
    fn hostile_telemetry_text_is_escaped_everywhere_it_is_shown() {
        let mut state = fleet();
        state.pause_window = "open".into();
        state.pause_window_until_epoch = Some(NOW + 60);
        state.pause_window_label = XSS.into();
        let n = &mut state.nodes[0];
        n.name = XSS.into();
        n.short_name = Some(XSS.into());
        n.role = XSS.into();
        n.external_manual_busy = true;
        n.external_manual_reason = Some(XSS.into());
        n.notes = vec![XSS.into()];
        n.active_lease = Some(lease(XSS));
        let s = &mut state.services[0];
        s.name = XSS.into();
        s.node = XSS.into();
        s.model_id = Some(XSS.into());
        let gw = s.gateway.as_mut().unwrap();
        gw.active_callers[0].caller = XSS.into();
        gw.recent_callers[0].caller = XSS.into();
        let q = &mut state.queue[0];
        q.owner = XSS.into();
        q.priority = XSS.into();
        q.targets = vec![XSS.into()];
        state.queue[1].state = XSS.into();
        state.disks[0].label = XSS.into();

        let mut hist = history(&["gpu-node-1"]);
        let series = hist.nodes.remove("gpu-node-1").unwrap();
        hist.nodes.insert(XSS.into(), series);

        for live in [true, false] {
            let html = render(&state, Some(&hist), live);
            assert_well_formed(&html);
            assert!(!html.contains("<script>alert"), "script tag injected");
            assert!(!html.contains("<img"), "element injected");
            assert!(!html.contains("onerror=\""), "event handler injected");
            assert!(html.contains("&lt;script&gt;alert(1)&lt;/script&gt;"));
            assert!(html.contains("onerror=&quot;alert(2)&quot;"));
            let scripts = html.matches("<script").count();
            assert_eq!(scripts, usize::from(live), "only the console's own script");
        }
    }

    #[test]
    fn escaping_covers_every_html_metacharacter() {
        assert_eq!(
            esc("<a href=\"x\" onclick='y'>&amp;</a>"),
            "&lt;a href=&quot;x&quot; onclick=&#39;y&#39;&gt;&amp;amp;&lt;/a&gt;"
        );
        assert_eq!(esc("line\nbreak\u{0}null\ttab"), "line break null tab");
        assert_eq!(esc("plain · 85 °C"), "plain · 85 °C");
    }

    #[test]
    fn sizes_are_decimal_units_never_binary() {
        assert_eq!(fmt_gb(0.0), "0 GB");
        assert_eq!(fmt_gb(0.0004), "0 MB");
        assert_eq!(fmt_gb(0.5), "500 MB");
        assert_eq!(fmt_gb(0.9996), "1.0 GB");
        assert_eq!(fmt_gb(7.55), "7.5 GB");
        assert_eq!(fmt_gb(118.12), "118.1 GB");
        assert_eq!(fmt_gb(274.88), "274.9 GB");
        assert_eq!(fmt_gb(999.94), "999.9 GB");
        assert_eq!(fmt_gb(999.96), "1.00 TB");
        assert_eq!(fmt_gb(4000.0), "4.00 TB");
        assert_eq!(fmt_gb(f64::NAN), "—");
        assert_eq!(fmt_gb(-1.0), "—");
        // 128 GiB of RAM is 137.4 decimal GB: the converters feed the console decimal values.
        assert_eq!(fmt_gb(crate::mib_to_gb(128 * 1024)), "137.4 GB");

        let html = render(&fleet(), None, true);
        for binary in ["GiB", "MiB", "TiB", "KiB"] {
            assert!(!html.contains(binary), "binary unit {binary} in page");
        }
        assert!(html.contains("118.1 GB") && html.contains("of 274.9 GB"));
        assert!(html.contains("500 MB"), "sub-GB RAM request shown in MB");
        assert!(html.contains("2.58 TB free") && html.contains("of 4.00 TB"));
    }

    #[test]
    fn each_machine_shows_gpu_power_temp_ram_and_its_current_owner() {
        let html = render(&fleet(), None, true);
        for (name, owner_pill) in [
            (
                "mac-workstation",
                r#"<span class="pill pill-blue">worker-a</span>"#,
            ),
            (
                "gpu-node-1",
                r#"<span class="pill pill-blue">worker-b</span>"#,
            ),
            (
                "gpu-node-2",
                r#"<span class="pill pill-indigo">resident service</span>"#,
            ),
            ("gpu-node-3", r#"<span class="pill pill-green">free</span>"#),
        ] {
            let card = html
                .split(r#"<article class="card">"#)
                .find(|card| card.contains(&format!("{name}</div>")))
                .unwrap_or_else(|| panic!("no card for {name}"));
            assert!(card.contains(owner_pill), "{name} owner");
            assert!(card.contains(r#">93<small>%</small>"#), "{name} GPU %");
            assert!(card.contains("RAM free"), "{name} RAM");
        }
        assert!(html.contains(r#">45<small> W</small>"#));
        assert!(html.contains(r#"<div class="tile-val num hot">85<small> °C</small>"#));
        assert!(html.contains(r#"<strong class="tight">7.5 GB</strong>"#));
        // The Mac reports no power or temperature: shown as unknown, not as zero.
        let mac = html
            .split(r#"<article class="card">"#)
            .find(|card| card.contains("mac-workstation</div>"))
            .unwrap();
        assert_eq!(mac.matches(r#">—<small></small>"#).count(), 2);
        assert!(mac.contains("Lease worker-a · exclusive · 48.0 GB · +1 queued"));
        assert!(mac.contains("Metal 115.9 GB"));
    }

    #[test]
    fn owner_follows_lease_then_external_then_resident_then_free() {
        let mut n = node("gpu-node-1", "GPU1");
        assert_eq!(node_owner(&n), (OwnerKind::Free, "free".into()));
        n.has_resident_service = true;
        assert_eq!(
            node_owner(&n),
            (OwnerKind::Resident, "resident service".into())
        );
        n.external_manual_busy = true;
        assert_eq!(
            node_owner(&n),
            (OwnerKind::External, "external/manual".into())
        );
        n.active_lease = Some(lease("worker-b"));
        assert_eq!(node_owner(&n), (OwnerKind::Lease, "worker-b".into()));
        n.active_lease = Some(lease("  "));
        assert_eq!(node_owner(&n), (OwnerKind::Lease, "leased".into()));
        n.reachable = false;
        assert_eq!(node_owner(&n), (OwnerKind::Offline, "offline".into()));
    }

    #[test]
    fn every_machine_gets_utilization_bars_and_a_sparkline() {
        let state = fleet();
        let hist = history(&["mac-workstation", "gpu-node-1", "gpu-node-2", "gpu-node-3"]);
        let html = render(&state, Some(&hist), true);
        assert_eq!(html.matches(r#"<svg class="bars""#).count(), 4);
        assert_eq!(html.matches(r#"<svg class="spark""#).count(), 4);
        assert_eq!(html.matches("GPU load, last 24h").count(), 4);
        for index in 0..4 {
            assert_eq!(html.matches(&format!(r#"id="sg{index}""#)).count(), 1);
        }
        assert!(html.contains("Busy, last 24h") && html.contains(">53%<"));
        assert!(html.contains("avg ") && html.contains("peak 99%"));

        // No history yet: placeholders, never a broken chart.
        let cold = render(&state, None, true);
        assert_eq!(cold.matches(r#"<svg class="bars""#).count(), 4);
        assert_eq!(cold.matches(r#"class="bar-none""#).count(), 4 * UTIL_BINS);
        assert_eq!(cold.matches("collecting").count(), 4);
    }

    #[test]
    fn utilization_bins_average_samples_and_mark_gaps() {
        let since = 1_000_000;
        let until = since + 24 * 3600;
        let series = NodeHistorySeries {
            t: vec![
                since,
                since + 1800,
                since + 3600,
                since + 23 * 3600 + 1800,
                until,
            ],
            ram: vec![None; 5],
            ram_total: None,
            gpu: vec![Some(20.0), Some(40.0), Some(250.0), None, Some(80.0)],
            watts: None,
            temp: None,
        };
        let bins = utilization_bins(&series, since, until);
        assert_eq!(bins.len(), UTIL_BINS);
        assert_eq!(bins[0], Some(30.0));
        assert_eq!(bins[1], Some(100.0), "out-of-range samples are clamped");
        assert_eq!(bins[2], None);
        assert_eq!(
            bins[23],
            Some(80.0),
            "the newest sample lands in the last bin"
        );

        let svg = utilization_bars_svg(&bins);
        assert_eq!(svg.matches("<rect").count(), UTIL_BINS);
        assert_eq!(svg.matches(r#"class="bar-hot""#).count(), 2);
        assert_eq!(svg.matches(r#"class="bar-mid""#).count(), 1);
        assert_eq!(svg.matches(r#"class="bar-none""#).count(), UTIL_BINS - 3);
    }

    #[test]
    fn sparkline_skips_gaps_and_stays_inside_its_viewbox() {
        let gpu = [Some(0.0), None, Some(100.0), Some(-20.0), Some(f64::NAN)];
        let svg = sparkline_svg(&gpu, &[None; 5], "g");
        assert!(svg.contains(r#"class="spark-gpu" d="M0.0,42.0L140.0,4.0L210.0,42.0""#));
        assert!(!svg.contains("NaN") && !svg.contains("spark-ram\""));
        let empty = sparkline_svg(&[None, None], &[], "g");
        assert!(empty.contains("spark-empty") && !empty.contains("<path"));
    }

    #[test]
    fn queue_lists_active_leases_waiting_tickets_and_lost_waiters() {
        let html = render(&fleet(), None, true);
        // Two machines are leased; only one of those leases has a queue ticket to match.
        assert!(html.contains("2 active · 2 waiting"));
        assert_eq!(
            html.matches(r#"<span class="pill pill-blue">Active</span>"#)
                .count(),
            2
        );
        assert!(html.contains(&format!(
            r#"<span class="pill pill-blue">Active</span><strong>worker-b</strong><span class="chip num">gpu-node-1</span></div><div class="q-right num"><span class="pill pill-slate">P1</span><span>GPU exclusive</span><span>48.0 GB</span><span class="muted">submitted <span data-since="{}">13m 00s</span> ago</span>"#,
            NOW - 780
        )));
        assert!(html.contains(
            r#"<span class="pill pill-blue">Active</span><strong>worker-a</strong><span class="chip num">mac-workstation</span></div><div class="q-right num"><span>GPU exclusive</span>"#
        ));
        assert!(html
            .contains(r#"<span class="pill pill-amber">Queued</span><strong>worker-a</strong>"#));
        assert!(html.contains(
            r#"<span class="pill pill-rose">Restarting</span><strong>worker-c</strong>"#
        ));
        assert!(html.contains(&format!(
            r#"waiting <span data-since="{}">1m 35s</span>"#,
            NOW - 95
        )));
        // A static snapshot has no script, so it must not promise ticking counters.
        assert!(!render(&fleet(), None, false).contains("data-since"));

        // A lease held on a machine is listed even when no queue ticket is visible for it.
        let mut no_tickets = fleet();
        no_tickets.queue.clear();
        assert!(render(&no_tickets, None, true).contains("2 active · 0 waiting"));

        let mut idle = no_tickets;
        idle.queue_total = 0;
        for node in &mut idle.nodes {
            node.active_lease = None;
        }
        assert!(render(&idle, None, true).contains("No active leases, nothing queued"));
    }

    #[test]
    fn pause_window_countdown_shows_only_while_open() {
        let closed = render(&fleet(), None, true);
        assert!(closed
            .contains(r#"<span class="pill pill-slate">Nightly batch window · closed</span>"#));
        assert!(!closed.contains("data-until=\"") && !closed.contains("closes in"));

        let mut state = fleet();
        state.pause_window = "open".into();
        state.pause_window_until_epoch = Some(NOW + 750);
        let open = render(&state, None, true);
        assert!(
            open.contains(r#"<span class="pill pill-green">Nightly batch window · open</span>"#)
        );
        assert!(open.contains("Nightly batch window is open"));
        assert!(open.contains(&format!(
            r#"closes in <strong class="num" data-until="{}">12m 30s</strong>"#,
            NOW + 750
        )));

        state.pause_window_until_epoch = Some(NOW - 5);
        assert!(render(&state, None, true).contains("closing now"));
        state.pause_window_until_epoch = None;
        assert!(render(&state, None, true).contains("no closing time published"));

        state.pause_window = "none".into();
        state.pause_window_label.clear();
        let none = render(&state, None, true);
        assert!(!none.contains("window ·") && !none.contains("is open"));
    }

    #[test]
    fn service_health_strip_names_every_port_and_its_state() {
        let html = render(&fleet(), None, true);
        assert!(html.contains("2/3 healthy"));
        for (port, name, class, word) in [
            (8888, "cluster-llm", "chip-ok", "up"),
            (8082, "mac-llm", "chip-ok", "up"),
            (18_794, "mac-tts", "chip-rose", "down"),
        ] {
            let chip = html
                .split(r#"<span class="chip "#)
                .find(|chip| {
                    chip.contains(&format!(
                        r#"<span class="num">:{port}</span> {name} · {word}"#
                    ))
                })
                .unwrap_or_else(|| panic!("no health chip for :{port}"));
            assert!(chip.starts_with(class), ":{port} health colour");
        }
        assert!(html.contains(r#"<span class="pill pill-rose">Down</span>"#));
        assert!(html.contains("2 / 4 slots") && html.contains("4 queued"));
        assert!(html.contains("9.9s / 28.4s") && html.contains("Model RAM 113.1 GB"));
        assert!(html.contains("client-a/batch · P2 · 18.5s"));
    }

    #[test]
    fn page_is_self_contained_with_no_external_references() {
        let hist = history(&["mac-workstation"]);
        for live in [true, false] {
            let html = render(&fleet(), Some(&hist), live);
            for banned in [
                "http://",
                "https://",
                "//cdn",
                "<link",
                "@import",
                "url(http",
                "src=",
                "innerHTML",
                "document.write",
                "eval(",
            ] {
                assert!(!html.contains(banned), "found {banned:?} (live={live})");
            }
        }
        let live = render(&fleet(), None, true);
        assert!(live.contains(r#"<noscript><meta http-equiv="refresh" content="15"></noscript>"#));
        assert!(live.contains(r#"<a href="?hours=24" class="on">24h</a>"#));
        assert!(live.contains(r#"<a href="?hours=168">7d</a>"#));
        let snapshot = render(&fleet(), None, false);
        assert!(snapshot.contains(r#"<meta http-equiv="refresh" content="30">"#));
        assert!(snapshot.contains("Snapshot · 2026-12-01 11:15 UTC"));
        assert!(!snapshot.contains("<script") && !snapshot.contains("?hours="));
    }

    #[test]
    fn freshness_badge_distinguishes_live_stale_and_missing_telemetry() {
        let mut state = fleet();
        assert!(render(&state, None, true).contains(r#"<span id="live-word">Live</span>"#));
        state.timestamp_epoch = NOW - 300;
        let stale = render(&state, None, true);
        assert!(stale.contains(r#"<span id="live-word">Stale</span>"#) && stale.contains("5m 00s"));
        state.timestamp_epoch = 0;
        assert!(render(&state, None, true).contains("Waiting for telemetry"));
    }

    #[test]
    fn durations_read_naturally_at_every_scale() {
        assert_eq!(fmt_duration(-5), "0s");
        assert_eq!(fmt_duration(45), "45s");
        assert_eq!(fmt_duration(750), "12m 30s");
        assert_eq!(fmt_duration(3 * 3600 + 5 * 60), "3h 05m");
        assert_eq!(fmt_duration(2 * 86_400 + 4 * 3600), "2d 4h");
        assert_eq!(window_label(6), "6h");
        assert_eq!(window_label(24), "24h");
        assert_eq!(window_label(168), "7d");
    }
}
