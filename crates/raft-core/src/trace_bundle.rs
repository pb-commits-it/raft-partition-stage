//! Deterministic `v2` JSON Trace Bundle export, bounded parsing, and replay verification.

use crate::linearizability::{check_linearizability, LinearizabilityResult, LinearizabilityStatus};
use crate::model::{SafetyAudit, ScenarioSpec, SimMetrics, SimulationResult};
use crate::sim::run_simulation_compact;
use crate::ENGINE_VERSION;
use serde::{Deserialize, Serialize};

/// Canonical schema version for deterministic trace bundles.
pub const TRACE_BUNDLE_SCHEMA_VERSION: u32 = 2;

/// Maximum trace bundle size in bytes (128 KiB, matching WebAssembly host input limit 1:1).
pub const MAX_TRACE_BUNDLE_BYTES: usize = 131_072;

/// Portable deterministic scenario trace bundle capturing input specification and expected digests.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TraceBundle {
    pub schema_version: u32,
    pub engine_version: String,
    pub scrub_tick: u64,
    pub spec: ScenarioSpec,
    pub expected_trace_sha256: String,
    pub expected_metrics: SimMetrics,
    pub expected_safety: SafetyAudit,
    pub expected_linearizability: LinearizabilityStatus,
}

/// Deterministic verification verdict produced by replaying a `TraceBundle`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplayVerification {
    pub verified: bool,
    pub schema_version: u32,
    pub expected_trace_sha256: String,
    pub actual_trace_sha256: String,
    pub safety_passed: bool,
    pub linearizability_status: LinearizabilityStatus,
    pub mismatches: Vec<String>,
}

/// Exports a deterministic `v2` `TraceBundle` and serialized JSON string for `(spec, scrub_tick)`.
pub fn export_trace_bundle(
    spec: &ScenarioSpec,
    scrub_tick: u64,
) -> Result<(TraceBundle, String), String> {
    spec.validate()?;
    let clamped_tick = scrub_tick.min(spec.max_ticks);
    let sim = run_simulation_compact(spec)?;
    let lin = check_linearizability(&sim.client_ops);
    let bundle = TraceBundle {
        schema_version: TRACE_BUNDLE_SCHEMA_VERSION,
        engine_version: ENGINE_VERSION.to_string(),
        scrub_tick: clamped_tick,
        spec: spec.clone(),
        expected_trace_sha256: sim.trace_sha256,
        expected_metrics: sim.metrics,
        expected_safety: sim.safety,
        expected_linearizability: lin.status,
    };

    let mut buf = Vec::new();
    serde_json::to_writer(&mut buf, &bundle).map_err(|e| format!("serialize trace bundle: {e}"))?;
    if buf.len() > MAX_TRACE_BUNDLE_BYTES {
        return Err(format!(
            "exported trace bundle size {} exceeds maximum {MAX_TRACE_BUNDLE_BYTES} bytes",
            buf.len()
        ));
    }
    let json = String::from_utf8(buf).map_err(|e| format!("trace bundle utf8: {e}"))?;
    Ok((bundle, json))
}

/// Parses raw UTF-8 `TraceBundle` bytes under strict size/schema/spec bounds, replays the
/// scenario deterministically, and checks exact digest, metrics, safety, and linearizability parity.
pub fn parse_and_verify_trace_bundle(
    raw_bytes: &[u8],
) -> Result<
    (
        TraceBundle,
        SimulationResult,
        LinearizabilityResult,
        ReplayVerification,
    ),
    String,
> {
    if raw_bytes.is_empty() {
        return Err("empty trace bundle input".to_string());
    }
    if raw_bytes.len() > MAX_TRACE_BUNDLE_BYTES {
        return Err(format!(
            "trace bundle size {} exceeds maximum {MAX_TRACE_BUNDLE_BYTES} bytes",
            raw_bytes.len()
        ));
    }
    if std::str::from_utf8(raw_bytes).is_err() {
        return Err("trace bundle is not valid UTF-8".to_string());
    }
    let bundle: TraceBundle =
        serde_json::from_slice(raw_bytes).map_err(|e| format!("invalid trace bundle JSON: {e}"))?;

    if bundle.schema_version != TRACE_BUNDLE_SCHEMA_VERSION {
        return Err(format!(
            "unsupported trace bundle schema_version {} (expected {TRACE_BUNDLE_SCHEMA_VERSION})",
            bundle.schema_version
        ));
    }
    bundle.spec.validate()?;
    if bundle.scrub_tick > bundle.spec.max_ticks {
        return Err(format!(
            "bundle scrub_tick {} exceeds spec max_ticks {}",
            bundle.scrub_tick, bundle.spec.max_ticks
        ));
    }

    let sim = run_simulation_compact(&bundle.spec)?;
    let lin = check_linearizability(&sim.client_ops);
    let mut mismatches = Vec::new();
    if sim.trace_sha256 != bundle.expected_trace_sha256 {
        mismatches.push(format!(
            "trace_sha256 mismatch: expected {}, actual {}",
            bundle.expected_trace_sha256, sim.trace_sha256
        ));
    }
    if sim.metrics != bundle.expected_metrics {
        mismatches.push("metrics mismatch against bundle expectations".to_string());
    }
    if sim.safety != bundle.expected_safety {
        mismatches.push("safety audit mismatch against bundle expectations".to_string());
    }
    if lin.status != bundle.expected_linearizability {
        mismatches.push(format!(
            "linearizability mismatch: expected {:?}, actual {:?}",
            bundle.expected_linearizability, lin.status
        ));
    }

    let verification = ReplayVerification {
        verified: mismatches.is_empty(),
        schema_version: bundle.schema_version,
        expected_trace_sha256: bundle.expected_trace_sha256.clone(),
        actual_trace_sha256: sim.trace_sha256.clone(),
        safety_passed: sim.safety.all_passed(),
        linearizability_status: lin.status,
        mismatches,
    };

    Ok((bundle, sim, lin, verification))
}
