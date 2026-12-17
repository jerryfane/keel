use keel::telemetry::{
    parse_nvidia_gpu_csv, parse_pause_window_section, pause_window_probe_snippet, split_sections,
};
use std::io::Write;
use std::process::{Command, Stdio};

fn probe(home: &std::path::Path) -> std::collections::HashMap<String, String> {
    let mut script = String::from("tmp=$(mktemp -d)\ntrap 'rm -rf \"$tmp\"' EXIT\n");
    script.push_str("printf 'NVIDIA RTX 4090, 7, 48, 11.20\n' > \"$tmp/node_0\"\n");
    script.push_str(&pause_window_probe_snippet(
        "~/.local/share/keel/windows/batch-window.json",
        "win_0",
    ));
    script.push_str("wait\nfor sec in node_0 win_0; do printf '\n===SEC:%s===\n' \"$sec\"; cat \"$tmp/$sec\" 2>/dev/null || true; done\n");
    let mut child = Command::new("/bin/bash")
        .arg("-s")
        .env("HOME", home)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(script.as_bytes())
        .unwrap();
    let out = child.wait_with_output().unwrap();
    assert!(out.status.success());
    split_sections(&String::from_utf8_lossy(&out.stdout))
}

#[test]
fn open_window_is_captured_without_corrupting_top_gpu_section() {
    let home = tempfile::tempdir().unwrap();
    let path = home
        .path()
        .join(".local/share/keel/windows/batch-window.json");
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(&path, r#"{"state":"open","until":1796105474}"#).unwrap();
    let sections = probe(home.path());
    assert!(sections["win_0"].contains("\"state\":\"open\""));
    assert_eq!(
        parse_nvidia_gpu_csv(&sections["node_0"]),
        (Some(7.0), Some(48.0), Some(11.2))
    );
}

#[test]
fn missing_window_stays_closed_and_banner_does_not_corrupt_gpu() {
    let home = tempfile::tempdir().unwrap();
    assert_eq!(probe(home.path())["win_0"].trim(), "{}");
    let sections = split_sections("login banner\n===SEC:node_0===\nNVIDIA RTX 4090, 7, 48, 11.2\n");
    assert_eq!(
        parse_nvidia_gpu_csv(&sections["node_0"]),
        (Some(7.0), Some(48.0), Some(11.2))
    );
}

#[test]
fn open_window_reports_its_closing_time_and_other_states_report_none() {
    let parse = |raw| parse_pause_window_section(Some(raw));
    assert_eq!(
        parse(r#"{"state":"open","until":1796105474}"#),
        ("open".into(), Some(1796105474))
    );
    assert_eq!(
        parse(r#"{"state":"closed","until":1796105474}"#),
        ("closed".into(), None)
    );
    assert_eq!(
        parse(r#"{"state":"open","until":"soon"}"#),
        ("open".into(), None)
    );
    assert_eq!(
        parse(r#"{"state":"open","until":-5}"#),
        ("open".into(), None)
    );
    assert_eq!(parse("{}\n"), ("closed".into(), None));
    assert_eq!(parse("login banner"), ("closed".into(), None));
    assert_eq!(parse_pause_window_section(None), ("closed".into(), None));
}
