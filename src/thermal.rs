//! GPU thermal guard: pure threshold and hysteresis logic (no I/O).
//!
//! A node at or above `hold_c` is held: new GPU leases wait until it has cooled to `resume_c`
//! or below. Between the two the previous level is kept, so a node hovering near the limit
//! does not flap between held and free. Running jobs are never stopped by the guard.

use serde::{Deserialize, Serialize};
use std::collections::HashMap;

/// A hold survives without a temperature reading for at most this long (seconds). After that
/// the guard cannot tell whether the node is still hot and stops holding it.
pub const THERMAL_LATCH_MAX_AGE_SECS: i64 = 900;

/// Hysteresis used when `resume_c` is not set: resume at `hold_c` minus this many °C.
pub const DEFAULT_RESUME_GAP_C: f64 = 5.0;

/// GPU temperature thresholds in °C. Every field is optional; an unset field is not enforced.
#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ThermalThresholds {
    /// Show a warning at or above this temperature.
    pub warn_c: Option<f64>,
    /// Hold new GPU leases at or above this temperature.
    pub hold_c: Option<f64>,
    /// Release a hold once the GPU is at or below this temperature.
    pub resume_c: Option<f64>,
}

impl ThermalThresholds {
    /// Temperature at which a hold is released (`resume_c`, or `hold_c` minus the default gap).
    pub fn effective_resume_c(&self) -> Option<f64> {
        self.hold_c
            .map(|h| self.resume_c.unwrap_or(h - DEFAULT_RESUME_GAP_C))
    }

    fn is_enabled(&self) -> bool {
        self.warn_c.is_some() || self.hold_c.is_some()
    }

    fn validate(&self, scope: &str) -> Result<(), String> {
        for (name, v) in [
            ("warn_c", self.warn_c),
            ("hold_c", self.hold_c),
            ("resume_c", self.resume_c),
        ] {
            if v.is_some_and(|x| !x.is_finite() || !(0.0..=150.0).contains(&x)) {
                return Err(format!(
                    "invalid {scope} {name} (expected a temperature between 0 and 150 °C)"
                ));
            }
        }
        if self.resume_c.is_some() && self.hold_c.is_none() {
            return Err(format!("{scope} resume_c is set without hold_c"));
        }
        if let (Some(h), Some(r)) = (self.hold_c, self.effective_resume_c()) {
            if r >= h {
                return Err(format!(
                    "{scope} resume_c ({r:.0} °C) must be below hold_c ({h:.0} °C)"
                ));
            }
        }
        if let (Some(w), Some(h)) = (self.warn_c, self.hold_c) {
            if w > h {
                return Err(format!(
                    "{scope} warn_c ({w:.0} °C) must not be above hold_c ({h:.0} °C)"
                ));
            }
        }
        Ok(())
    }
}

/// `[thermal]` section of `keel.toml`. The guard is off unless `warn_c` or `hold_c` is set
/// here or for a node under `[thermal.nodes.<name>]`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ThermalConfig {
    pub warn_c: Option<f64>,
    pub hold_c: Option<f64>,
    pub resume_c: Option<f64>,
    /// Operator guidance shown with every warning and hold (for example how to cap power).
    pub advice: Option<String>,
    /// Per-node thresholds, keyed by node name; a field set here replaces the shared one.
    pub nodes: HashMap<String, ThermalThresholds>,
}

impl ThermalConfig {
    /// Thresholds for one node: the shared values with that node's own values on top.
    /// `None` when nothing is enforced for it.
    pub fn thresholds_for(&self, node: &str) -> Option<ThermalThresholds> {
        let own = self.nodes.get(node).copied().unwrap_or_default();
        let merged = ThermalThresholds {
            warn_c: own.warn_c.or(self.warn_c),
            hold_c: own.hold_c.or(self.hold_c),
            resume_c: own.resume_c.or(self.resume_c),
        };
        merged.is_enabled().then_some(merged)
    }

    pub fn validate(&self, known_nodes: &[&str]) -> Result<(), String> {
        let shared = ThermalThresholds {
            warn_c: self.warn_c,
            hold_c: self.hold_c,
            resume_c: self.resume_c,
        };
        shared.validate("[thermal]")?;
        for name in self.nodes.keys() {
            if !known_nodes.contains(&name.as_str()) {
                return Err(format!(
                    "[thermal.nodes.{name}] does not match any configured node name"
                ));
            }
            if let Some(merged) = self.thresholds_for(name) {
                merged.validate(&format!("[thermal.nodes.{name}]"))?;
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ThermalLevel {
    #[default]
    Ok,
    Warn,
    Hold,
}

/// Thermal state of one node, stored in the state snapshot while it is warm or held.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ThermalStatus {
    pub level: ThermalLevel,
    /// Latest GPU temperature reading (kept from the last reading while none arrives).
    pub temp_c: Option<f64>,
    /// When the node entered this level (epoch seconds).
    pub since_epoch: i64,
    /// When `temp_c` was read (epoch seconds).
    pub reading_epoch: i64,
    /// One-line explanation shown by `keel status`, `keel why`, and the web console.
    pub detail: String,
}

/// A recent hold from a persisted snapshot; removing `[thermal]` disables it immediately.
pub fn active_hold<'a>(
    cfg: &ThermalConfig,
    node: &str,
    status: Option<&'a ThermalStatus>,
    now: i64,
) -> Option<&'a str> {
    cfg.thresholds_for(node)?;
    let status = status.filter(|s| s.level == ThermalLevel::Hold)?;
    (now >= status.reading_epoch && now - status.reading_epoch <= THERMAL_LATCH_MAX_AGE_SECS)
        .then_some(status.detail.as_str())
}
/// Next level from the previous level and the current reading. With no reading, an existing
/// hold is kept (failing closed) and everything else is `Ok`.
pub fn next_level(prev: ThermalLevel, temp_c: Option<f64>, th: &ThermalThresholds) -> ThermalLevel {
    let Some(t) = temp_c.filter(|t| t.is_finite()) else {
        return if prev == ThermalLevel::Hold && th.hold_c.is_some() {
            ThermalLevel::Hold
        } else {
            ThermalLevel::Ok
        };
    };
    if th.hold_c.is_some_and(|h| t >= h) {
        return ThermalLevel::Hold;
    }
    if prev == ThermalLevel::Hold && th.effective_resume_c().is_some_and(|r| t > r) {
        return ThermalLevel::Hold;
    }
    if th.warn_c.is_some_and(|w| t >= w) {
        return ThermalLevel::Warn;
    }
    ThermalLevel::Ok
}

/// Evaluate one node. `prev` is its status in the previous snapshot; `temp_c` is the current
/// reading (`None` when the node is unreachable or reports no temperature). Returns `None`
/// when the node is neither warm nor held.
pub fn evaluate(
    prev: Option<&ThermalStatus>,
    temp_c: Option<f64>,
    th: &ThermalThresholds,
    advice: Option<&str>,
    label: &str,
    now: i64,
) -> Option<ThermalStatus> {
    let reading = temp_c.filter(|t| t.is_finite());
    // A level older than the latch age is dropped: after a long gap in readings (no
    // temperature reported, or the collector was down) the guard starts from the new reading.
    let prev = prev.filter(|p| now.saturating_sub(p.reading_epoch) <= THERMAL_LATCH_MAX_AGE_SECS);
    let prev_level = prev.map_or(ThermalLevel::Ok, |p| p.level);
    let level = next_level(prev_level, reading, th);
    if level == ThermalLevel::Ok {
        return None;
    }
    let shown = reading.or_else(|| prev.and_then(|p| p.temp_c));
    let temp_text = match (reading, shown) {
        (Some(t), _) => format!("{t:.0}°C"),
        (None, Some(t)) => format!("{t:.0}°C at last reading"),
        (None, None) => "temperature unknown".to_string(),
    };
    let mut detail = match level {
        ThermalLevel::Hold => format!(
            "{label} GPU {temp_text}: thermal hold, new GPU leases wait until it cools to {:.0}°C (hold at {:.0}°C)",
            th.effective_resume_c().unwrap_or(0.0),
            th.hold_c.unwrap_or(0.0)
        ),
        _ => format!(
            "{label} GPU {temp_text}: above the {:.0}°C warning level",
            th.warn_c.unwrap_or(0.0)
        ),
    };
    if let Some(a) = advice.map(str::trim).filter(|a| !a.is_empty()) {
        detail.push_str(" — ");
        detail.push_str(a);
    }
    Some(ThermalStatus {
        level,
        temp_c: shown,
        since_epoch: prev
            .filter(|p| p.level == level)
            .map_or(now, |p| p.since_epoch),
        reading_epoch: if reading.is_some() {
            now
        } else {
            prev.map_or(now, |p| p.reading_epoch)
        },
        detail,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const GPU_NODE: ThermalThresholds = ThermalThresholds {
        warn_c: Some(82.0),
        hold_c: Some(85.0),
        resume_c: Some(76.0),
    };

    fn step(prev: Option<&ThermalStatus>, temp: Option<f64>, now: i64) -> Option<ThermalStatus> {
        evaluate(prev, temp, &GPU_NODE, None, "GPU1", now)
    }

    #[test]
    fn hold_latches_until_the_node_cools_to_resume() {
        assert_eq!(step(None, Some(81.9), 100), None);
        let warn = step(None, Some(82.0), 100).unwrap();
        assert_eq!(warn.level, ThermalLevel::Warn);
        let hold = step(Some(&warn), Some(85.0), 116).unwrap();
        assert_eq!((hold.level, hold.since_epoch), (ThermalLevel::Hold, 116));

        // Cooling through the warning band and below it still holds: only <= resume_c releases.
        let mut cur = hold;
        for (i, temp) in [84.0, 82.0, 80.0, 76.1].into_iter().enumerate() {
            cur = step(Some(&cur), Some(temp), 132 + 16 * i as i64).unwrap();
            assert_eq!(cur.level, ThermalLevel::Hold, "still held at {temp}");
            assert_eq!(cur.since_epoch, 116, "hold start is kept while held");
        }
        assert_eq!(step(Some(&cur), Some(76.0), 300), None);

        // The same 80 °C reading is not a hold for a node that never tripped.
        assert_eq!(step(None, Some(80.0), 300), None);
    }

    #[test]
    fn a_hold_without_readings_fails_closed_then_expires() {
        let hold = step(None, Some(86.0), 1_000).unwrap();
        let kept = step(Some(&hold), None, 1_000 + THERMAL_LATCH_MAX_AGE_SECS).unwrap();
        assert_eq!(kept.level, ThermalLevel::Hold);
        assert_eq!(kept.temp_c, Some(86.0));
        assert_eq!(kept.reading_epoch, 1_000, "no new reading was taken");
        assert!(
            kept.detail.contains("86°C at last reading"),
            "{}",
            kept.detail
        );
        assert_eq!(
            step(Some(&kept), None, 1_001 + THERMAL_LATCH_MAX_AGE_SECS),
            None
        );
        // A warning is not kept without a reading, and a missing reading never starts a hold.
        let warn = step(None, Some(83.0), 1_000).unwrap();
        assert_eq!(step(Some(&warn), None, 1_016), None);
        assert_eq!(step(None, None, 1_016), None);
        assert_eq!(step(None, Some(f64::NAN), 1_016), None);
    }

    #[test]
    fn per_node_thresholds_override_shared_ones_and_default_resume_applies() {
        let cfg: ThermalConfig = toml::from_str(
            "warn_c = 82.0\nhold_c = 85.0\nresume_c = 76.0\nadvice = \"stagger jobs\"\n\n[nodes.gpu-node-1]\nhold_c = 83.0\n",
        )
        .unwrap();
        cfg.validate(&["gpu-node-1", "gpu-node-2"]).unwrap();
        let top = cfg.thresholds_for("gpu-node-1").unwrap();
        assert_eq!(
            (top.warn_c, top.hold_c, top.resume_c),
            (Some(82.0), Some(83.0), Some(76.0))
        );
        assert_eq!(cfg.thresholds_for("gpu-node-2").unwrap().hold_c, Some(85.0));

        let held = evaluate(None, Some(83.0), &top, cfg.advice.as_deref(), "GPU1", 5).unwrap();
        assert_eq!(held.level, ThermalLevel::Hold);
        assert!(held.detail.ends_with("— stagger jobs"), "{}", held.detail);

        // No resume_c: the hold releases 5 °C below hold_c.
        let only_hold = ThermalThresholds {
            hold_c: Some(90.0),
            ..ThermalThresholds::default()
        };
        assert_eq!(only_hold.effective_resume_c(), Some(85.0));
        assert_eq!(
            next_level(ThermalLevel::Hold, Some(85.1), &only_hold),
            ThermalLevel::Hold
        );
        assert_eq!(
            next_level(ThermalLevel::Hold, Some(85.0), &only_hold),
            ThermalLevel::Ok
        );

        // Nothing configured: the guard is off for every node.
        assert_eq!(ThermalConfig::default().thresholds_for("gpu-node-1"), None);
    }

    #[test]
    fn persisted_hold_expires_and_config_removal_releases_it() {
        let cfg = ThermalConfig {
            hold_c: Some(85.0),
            ..ThermalConfig::default()
        };
        let held = evaluate(None, Some(86.0), &GPU_NODE, None, "GPU1", 1_000).unwrap();
        assert!(active_hold(&cfg, "gpu-node-1", Some(&held), 1_900).is_some());
        assert!(active_hold(&cfg, "gpu-node-1", Some(&held), 1_901).is_none());
        assert!(active_hold(&cfg, "gpu-node-1", Some(&held), 999).is_none());
        assert!(active_hold(&ThermalConfig::default(), "gpu-node-1", Some(&held), 1_016).is_none());
    }

    #[test]
    fn invalid_thresholds_are_rejected() {
        let bad = |toml_src: &str| {
            toml::from_str::<ThermalConfig>(toml_src)
                .map_err(|e| e.to_string())
                .and_then(|c| c.validate(&["gpu-node-1"]))
        };
        assert!(
            bad("hold_c = 85.0\nresume_c = 85.0").is_err(),
            "resume must be below hold"
        );
        assert!(
            bad("hold_c = 80.0\nwarn_c = 82.0").is_err(),
            "warn above hold"
        );
        assert!(bad("resume_c = 70.0").is_err(), "resume without hold");
        assert!(bad("hold_c = 900.0").is_err(), "out of range");
        assert!(bad("hold_c = 85.0\n[nodes.no-such-node]\nhold_c = 80.0").is_err());
        assert!(bad("hold_c = 85.0\n[nodes.gpu-node-1]\nresume_c = 86.0").is_err());
        assert!(
            bad("hold_celsius = 85.0").is_err(),
            "unknown keys are typos"
        );
        assert!(bad("warn_c = 82.0\nhold_c = 85.0\nresume_c = 76.0").is_ok());
    }
}
