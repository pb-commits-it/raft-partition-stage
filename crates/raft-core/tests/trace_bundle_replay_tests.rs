use raft_core::{
    all_presets, encode_url_state, export_trace_bundle, parse_and_verify_trace_bundle, preset_spec,
    ReplayVerification, TraceBundle, MAX_TRACE_BUNDLE_BYTES, TRACE_BUNDLE_SCHEMA_VERSION,
};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};

struct TempDirGuard {
    path: PathBuf,
}

impl TempDirGuard {
    fn new(label: &str) -> Self {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let id = COUNTER.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!("rps-tb-{label}-{}-{id}", std::process::id()));
        fs::create_dir_all(&path).expect("create temp test dir");
        Self { path }
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

#[test]
fn all_nine_presets_round_trip_trace_bundles_and_detect_tampering() {
    let presets = all_presets();
    assert_eq!(presets.len(), 9, "expected 9 presets");

    for meta in &presets {
        let (bundle, json) = export_trace_bundle(&meta.default_spec, meta.default_scrub_tick)
            .expect("export bundle");
        assert_eq!(bundle.schema_version, TRACE_BUNDLE_SCHEMA_VERSION);
        assert!(json.len() <= MAX_TRACE_BUNDLE_BYTES);

        let (parsed, sim, _, verification) =
            parse_and_verify_trace_bundle(json.as_bytes()).expect("verify exported bundle");
        assert_eq!(parsed, bundle);
        assert!(
            verification.verified,
            "preset {} failed bundle verification: {:?}",
            meta.id, verification.mismatches
        );
        assert!(verification.safety_passed);
        assert_eq!(verification.actual_trace_sha256, sim.trace_sha256);
    }

    // Tampered expected SHA-256 parses cleanly and reports verified == false.
    let spec = preset_spec("snapshot-chunk-chaos").expect("preset");
    let (mut tampered, _) = export_trace_bundle(&spec, 84).expect("export");
    tampered.expected_trace_sha256 = "0".repeat(64);
    let tampered_json = serde_json::to_string(&tampered).expect("serialize tampered");
    let (_, _, _, ver) =
        parse_and_verify_trace_bundle(tampered_json.as_bytes()).expect("parse tampered");
    assert!(!ver.verified);
    assert!(
        ver.mismatches.iter().any(|m| m.contains("trace_sha256")),
        "expected trace_sha256 mismatch, got {:?}",
        ver.mismatches
    );

    // > 2^53 - 1 integer inside expected_metrics parses as u64 and produces verified == false.
    let (mut big_metric, _) = export_trace_bundle(&spec, 84).expect("export");
    big_metric.expected_metrics.total_messages = 9_007_199_254_740_993;
    let big_metric_json = serde_json::to_string(&big_metric).expect("serialize big metric");
    let (_, _, _, metric_ver) =
        parse_and_verify_trace_bundle(big_metric_json.as_bytes()).expect("parse big metric");
    assert!(!metric_ver.verified);
    assert!(metric_ver.mismatches.iter().any(|m| m.contains("metrics")));
}

#[test]
fn malformed_trace_bundle_corpus_is_rejected_cleanly() {
    let spec = preset_spec("asymmetric-prevote").expect("preset");
    let (valid_bundle, valid_json) = export_trace_bundle(&spec, 63).expect("export");

    // 1. Empty payload
    assert!(parse_and_verify_trace_bundle(b"").is_err());

    // 2. Truncated JSON
    assert!(parse_and_verify_trace_bundle(&valid_json.as_bytes()[..valid_json.len() / 2]).is_err());

    // 3. Wrong types
    assert!(parse_and_verify_trace_bundle(br#"{"schema_version":"two","spec":123}"#).is_err());

    // 4. Integer > 2^53 - 1 in validated spec.seed field -> Err
    let mut bad_seed_bundle = valid_bundle.clone();
    bad_seed_bundle.spec.seed = 9_007_199_254_740_993;
    let bad_seed_json = serde_json::to_string(&bad_seed_bundle).expect("serialize");
    assert!(parse_and_verify_trace_bundle(bad_seed_json.as_bytes()).is_err());

    // 5. 200-level deep JSON nesting (exceeds serde_json recursion limit 128)
    let deep = format!("{}{}", "[".repeat(200), "]".repeat(200));
    assert!(parse_and_verify_trace_bundle(deep.as_bytes()).is_err());

    // 6. Invalid UTF-8 bytes
    assert!(parse_and_verify_trace_bundle(&[0xFF, 0xFE, b'{', b'}']).is_err());

    // 7. Unsupported schema_version
    let mut wrong_schema = valid_bundle.clone();
    wrong_schema.schema_version = 99;
    let wrong_schema_json = serde_json::to_string(&wrong_schema).expect("serialize");
    assert!(parse_and_verify_trace_bundle(wrong_schema_json.as_bytes()).is_err());

    // 8. scrub_tick exceeding max_ticks
    let mut bad_tick = valid_bundle;
    bad_tick.scrub_tick = bad_tick.spec.max_ticks + 1;
    let bad_tick_json = serde_json::to_string(&bad_tick).expect("serialize");
    assert!(parse_and_verify_trace_bundle(bad_tick_json.as_bytes()).is_err());

    // 9. Oversized payload (131,073 bytes > MAX_TRACE_BUNDLE_BYTES)
    let oversized = vec![b' '; MAX_TRACE_BUNDLE_BYTES + 1];
    assert!(parse_and_verify_trace_bundle(&oversized).is_err());
}

#[test]
fn raft_replay_cli_subcommands_and_exit_codes() {
    let bin = env!("CARGO_BIN_EXE_raft_replay");
    let tmp = TempDirGuard::new("cli");

    // 1. list -> 9 presets JSON, exit 0
    let list_out = Command::new(bin).arg("list").output().expect("run list");
    assert!(list_out.status.success(), "list failed: {:?}", list_out);
    let listed: serde_json::Value =
        serde_json::from_slice(&list_out.stdout).expect("parse list JSON");
    assert_eq!(listed.as_array().map(Vec::len), Some(9));

    // 2. export -> valid TraceBundle JSON file, exit 0
    let bundle_path = tmp.path().join("snap.json");
    let exp_out = Command::new(bin)
        .args([
            "export",
            "--preset",
            "snapshot-chunk-chaos",
            "--tick",
            "84",
            "--out",
            bundle_path.to_str().expect("utf8 path"),
        ])
        .output()
        .expect("run export");
    assert!(exp_out.status.success(), "export failed: {:?}", exp_out);
    let raw_exported = fs::read(&bundle_path).expect("read exported file");
    let exported_bundle: TraceBundle =
        serde_json::from_slice(&raw_exported).expect("parse exported bundle");
    assert_eq!(exported_bundle.scrub_tick, 84);

    // 3. replay --verify --json -> verified=true, exit 0
    let rep_out = Command::new(bin)
        .args([
            "replay",
            "--in",
            bundle_path.to_str().expect("utf8 path"),
            "--verify",
            "--json",
        ])
        .output()
        .expect("run replay");
    assert!(rep_out.status.success(), "replay failed: {:?}", rep_out);
    let rep_ver: ReplayVerification =
        serde_json::from_slice(&rep_out.stdout).expect("parse verification JSON");
    assert!(rep_ver.verified);
    assert!(rep_ver.safety_passed);

    // 4. export-url -> valid bundle from #v=2 seed URL, replay --verify exit 0
    let spec_v2 = preset_spec("joint-split-vote-transfer").expect("preset 08");
    let encoded_url = format!("#{}", encode_url_state(&spec_v2, 174).expect("encode url"));
    let url_bundle_path = tmp.path().join("from_url.json");
    let exp_url_out = Command::new(bin)
        .args([
            "export-url",
            "--url",
            &encoded_url,
            "--out",
            url_bundle_path.to_str().expect("utf8 path"),
        ])
        .output()
        .expect("run export-url");
    assert!(
        exp_url_out.status.success(),
        "export-url failed: {:?}",
        exp_url_out
    );
    let rep_url_out = Command::new(bin)
        .args([
            "replay",
            "--in",
            url_bundle_path.to_str().expect("utf8 path"),
            "--verify",
        ])
        .output()
        .expect("replay url bundle");
    assert!(rep_url_out.status.success());

    // 5. Tampered bundle file -> replay --verify exits 1
    let mut tampered = exported_bundle;
    tampered.expected_trace_sha256 = "f".repeat(64);
    let tampered_path = tmp.path().join("tampered.json");
    fs::write(
        &tampered_path,
        serde_json::to_string_pretty(&tampered).expect("serialize tampered"),
    )
    .expect("write tampered");
    let tamp_out = Command::new(bin)
        .args([
            "replay",
            "--in",
            tampered_path.to_str().expect("utf8 path"),
            "--verify",
        ])
        .output()
        .expect("run tampered replay");
    assert_eq!(tamp_out.status.code(), Some(1));

    // 6. Oversized file (> 128 KiB) -> rejected by bounded reader, exit 1
    let oversized_path = tmp.path().join("oversized.json");
    fs::write(&oversized_path, vec![b'x'; MAX_TRACE_BUNDLE_BYTES + 128]).expect("write oversized");
    let over_out = Command::new(bin)
        .args([
            "replay",
            "--in",
            oversized_path.to_str().expect("utf8 path"),
            "--verify",
        ])
        .output()
        .expect("run oversized replay");
    assert_eq!(over_out.status.code(), Some(1));

    // 7. probe -> exit 0 with calibrated critical break 50
    let probe_out = Command::new(bin)
        .args([
            "probe",
            "--preset",
            "read-drift-boundary",
            "--target",
            "0",
            "--fault-tick",
            "45",
            "--rates",
            "1000,250,100,50",
        ])
        .output()
        .expect("run probe");
    assert!(probe_out.status.success(), "probe failed: {:?}", probe_out);
    let probe_json: serde_json::Value =
        serde_json::from_slice(&probe_out.stdout).expect("parse probe JSON");
    assert_eq!(probe_json["critical_lease_break_rate_milli"], 50);
    assert_eq!(probe_json["read_index_always_linearizable"], true);

    // 8. Unknown flag / unknown subcommand -> exit 2
    let bad_flag = Command::new(bin)
        .args(["list", "--bogus"])
        .output()
        .expect("run bad flag");
    assert_eq!(bad_flag.status.code(), Some(2));

    let bad_sub = Command::new(bin)
        .arg("not-a-command")
        .output()
        .expect("run bad subcommand");
    assert_eq!(bad_sub.status.code(), Some(2));
}
