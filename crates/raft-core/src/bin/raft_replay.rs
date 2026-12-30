//! Headless deterministic Raft trace bundle export, replay verification, and drift probe CLI.

use raft_core::{
    all_presets, decode_url_state, export_trace_bundle, parse_and_verify_trace_bundle, preset_spec,
    run_read_anomaly_probe, NodeId, ReadProbeRequest, MAX_TRACE_BUNDLE_BYTES,
};
use serde::Serialize;
use std::fs;
use std::io::Read;
use std::process::ExitCode;

#[derive(Serialize)]
struct PresetListEntry {
    id: String,
    label: String,
    category: String,
    default_scrub_tick: u64,
}

fn read_bounded_file(path: &str) -> Result<Vec<u8>, String> {
    let file = fs::File::open(path).map_err(|e| format!("failed to open {path}: {e}"))?;
    let cap = MAX_TRACE_BUNDLE_BYTES.saturating_add(1);
    let mut buf = Vec::new();
    file.take(cap as u64)
        .read_to_end(&mut buf)
        .map_err(|e| format!("failed to read {path}: {e}"))?;
    if buf.len() > MAX_TRACE_BUNDLE_BYTES {
        return Err(format!(
            "input file {path} exceeds maximum trace bundle size of {MAX_TRACE_BUNDLE_BYTES} bytes"
        ));
    }
    Ok(buf)
}

fn write_output(out_path: Option<&str>, content: &str) -> Result<(), String> {
    if let Some(path) = out_path {
        fs::write(path, content).map_err(|e| format!("failed to write {path}: {e}"))?;
    } else {
        println!("{content}");
    }
    Ok(())
}

fn cmd_list(args: &[String]) -> Result<ExitCode, (u8, String)> {
    if !args.is_empty() {
        return Err((2, format!("unexpected argument for list: {}", args[0])));
    }
    let items: Vec<PresetListEntry> = all_presets()
        .into_iter()
        .map(|p| PresetListEntry {
            id: p.id,
            label: p.label,
            category: p.category,
            default_scrub_tick: p.default_scrub_tick,
        })
        .collect();
    let json = serde_json::to_string_pretty(&items)
        .map_err(|e| (1, format!("failed to serialize presets: {e}")))?;
    println!("{json}");
    Ok(ExitCode::SUCCESS)
}

fn cmd_export(args: &[String]) -> Result<ExitCode, (u8, String)> {
    let mut preset_id: Option<String> = None;
    let mut tick_override: Option<u64> = None;
    let mut out_path: Option<String> = None;

    let mut i = 0usize;
    while i < args.len() {
        match args[i].as_str() {
            "--preset" => {
                i += 1;
                let Some(val) = args.get(i) else {
                    return Err((2, "missing value for --preset".to_string()));
                };
                preset_id = Some(val.clone());
            }
            "--tick" => {
                i += 1;
                let Some(val) = args.get(i) else {
                    return Err((2, "missing value for --tick".to_string()));
                };
                let parsed = val
                    .parse::<u64>()
                    .map_err(|_| (2, format!("invalid --tick value: {val}")))?;
                tick_override = Some(parsed);
            }
            "--out" => {
                i += 1;
                let Some(val) = args.get(i) else {
                    return Err((2, "missing value for --out".to_string()));
                };
                out_path = Some(val.clone());
            }
            other => return Err((2, format!("unknown flag for export: {other}"))),
        }
        i += 1;
    }

    let Some(id) = preset_id else {
        return Err((2, "export requires --preset <id>".to_string()));
    };
    let meta = all_presets()
        .into_iter()
        .find(|p| p.id == id)
        .ok_or_else(|| (1, format!("unknown preset id: {id}")))?;
    let tick = tick_override.unwrap_or(meta.default_scrub_tick);
    let (_, json) = export_trace_bundle(&meta.default_spec, tick).map_err(|e| (1, e))?;
    write_output(out_path.as_deref(), &json).map_err(|e| (1, e))?;
    Ok(ExitCode::SUCCESS)
}

fn cmd_export_url(args: &[String]) -> Result<ExitCode, (u8, String)> {
    let mut url: Option<String> = None;
    let mut out_path: Option<String> = None;

    let mut i = 0usize;
    while i < args.len() {
        match args[i].as_str() {
            "--url" => {
                i += 1;
                let Some(val) = args.get(i) else {
                    return Err((2, "missing value for --url".to_string()));
                };
                url = Some(val.clone());
            }
            "--out" => {
                i += 1;
                let Some(val) = args.get(i) else {
                    return Err((2, "missing value for --out".to_string()));
                };
                out_path = Some(val.clone());
            }
            other => return Err((2, format!("unknown flag for export-url: {other}"))),
        }
        i += 1;
    }

    let Some(raw_url) = url else {
        return Err((2, "export-url requires --url <seed-url>".to_string()));
    };
    let payload = match raw_url.find('#') {
        Some(idx) => &raw_url[idx..],
        None => raw_url.as_str(),
    };
    let (spec, tick) = decode_url_state(payload).map_err(|e| (1, e))?;
    let (_, json) = export_trace_bundle(&spec, tick).map_err(|e| (1, e))?;
    write_output(out_path.as_deref(), &json).map_err(|e| (1, e))?;
    Ok(ExitCode::SUCCESS)
}

fn cmd_replay(args: &[String]) -> Result<ExitCode, (u8, String)> {
    let mut in_path: Option<String> = None;
    let mut verify = false;
    let mut as_json = false;

    let mut i = 0usize;
    while i < args.len() {
        match args[i].as_str() {
            "--in" => {
                i += 1;
                let Some(val) = args.get(i) else {
                    return Err((2, "missing value for --in".to_string()));
                };
                in_path = Some(val.clone());
            }
            "--verify" => verify = true,
            "--json" => as_json = true,
            other => return Err((2, format!("unknown flag for replay: {other}"))),
        }
        i += 1;
    }

    let Some(path) = in_path else {
        return Err((2, "replay requires --in <path>".to_string()));
    };
    let bytes = read_bounded_file(&path).map_err(|e| (1, e))?;
    let (_, _, _, verification) = parse_and_verify_trace_bundle(&bytes).map_err(|e| (1, e))?;

    if as_json {
        let out = serde_json::to_string_pretty(&verification)
            .map_err(|e| (1, format!("serialize verification: {e}")))?;
        println!("{out}");
    } else {
        println!(
            "verified={} safety_passed={} linearizability={:?} sha256={}",
            verification.verified,
            verification.safety_passed,
            verification.linearizability_status,
            verification.actual_trace_sha256
        );
        for m in &verification.mismatches {
            eprintln!("mismatch: {m}");
        }
    }

    if verify && (!verification.verified || !verification.safety_passed) {
        return Ok(ExitCode::from(1));
    }
    Ok(ExitCode::SUCCESS)
}

fn cmd_probe(args: &[String]) -> Result<ExitCode, (u8, String)> {
    let mut preset_id: Option<String> = None;
    let mut target_node: u8 = 0;
    let mut fault_tick: u64 = 45;
    let mut drift_bound: Option<u32> = None;
    let mut rates: Vec<u32> = Vec::new();

    let mut i = 0usize;
    while i < args.len() {
        match args[i].as_str() {
            "--preset" => {
                i += 1;
                let Some(val) = args.get(i) else {
                    return Err((2, "missing value for --preset".to_string()));
                };
                preset_id = Some(val.clone());
            }
            "--target" => {
                i += 1;
                let Some(val) = args.get(i) else {
                    return Err((2, "missing value for --target".to_string()));
                };
                target_node = val
                    .parse::<u8>()
                    .map_err(|_| (2, format!("invalid --target value: {val}")))?;
            }
            "--fault-tick" => {
                i += 1;
                let Some(val) = args.get(i) else {
                    return Err((2, "missing value for --fault-tick".to_string()));
                };
                fault_tick = val
                    .parse::<u64>()
                    .map_err(|_| (2, format!("invalid --fault-tick value: {val}")))?;
            }
            "--drift-bound" => {
                i += 1;
                let Some(val) = args.get(i) else {
                    return Err((2, "missing value for --drift-bound".to_string()));
                };
                let parsed = val
                    .parse::<u32>()
                    .map_err(|_| (2, format!("invalid --drift-bound value: {val}")))?;
                drift_bound = Some(parsed);
            }
            "--rates" => {
                i += 1;
                let Some(val) = args.get(i) else {
                    return Err((2, "missing value for --rates".to_string()));
                };
                rates.clear();
                for part in val.split(',') {
                    let trimmed = part.trim();
                    if trimmed.is_empty() {
                        continue;
                    }
                    let r = trimmed
                        .parse::<u32>()
                        .map_err(|_| (2, format!("invalid rate in --rates: {trimmed}")))?;
                    rates.push(r);
                }
            }
            other => return Err((2, format!("unknown flag for probe: {other}"))),
        }
        i += 1;
    }

    let Some(id) = preset_id else {
        return Err((2, "probe requires --preset <id>".to_string()));
    };
    let mut spec = preset_spec(&id).ok_or_else(|| (1, format!("unknown preset id: {id}")))?;
    if let Some(bound) = drift_bound {
        spec.flags.clock_drift_bound_milli = bound;
    }
    let report = run_read_anomaly_probe(&ReadProbeRequest {
        spec,
        target_node: NodeId(target_node),
        fault_tick,
        rate_milli_samples: rates,
    })
    .map_err(|e| (1, e))?;
    let json = serde_json::to_string_pretty(&report)
        .map_err(|e| (1, format!("serialize probe report: {e}")))?;
    println!("{json}");
    Ok(ExitCode::SUCCESS)
}

fn run_cli() -> Result<ExitCode, (u8, String)> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let Some(sub) = args.first() else {
        return Err((
            2,
            "usage: raft_replay <list|export|export-url|replay|probe> [options]".to_string(),
        ));
    };
    let rest = &args[1..];
    match sub.as_str() {
        "list" => cmd_list(rest),
        "export" => cmd_export(rest),
        "export-url" => cmd_export_url(rest),
        "replay" => cmd_replay(rest),
        "probe" => cmd_probe(rest),
        other => Err((2, format!("unknown subcommand: {other}"))),
    }
}

fn main() -> ExitCode {
    match run_cli() {
        Ok(code) => code,
        Err((code, msg)) => {
            eprintln!("error: {msg}");
            ExitCode::from(code)
        }
    }
}
