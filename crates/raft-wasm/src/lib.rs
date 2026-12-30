#![deny(unsafe_code)]

//! Zero-import, zero-unsafe WebAssembly C-ABI bridge for `raft-core`.
//!
//! Uses internal thread-local scratch buffers (`raft_alloc_input` + `raft_output_ptr`) so the
//! host copies UTF-8 JSON requests into linear memory without pointer-free UB, while caching the
//! latest simulation result for on-demand `raft_get_tick_detail(tick)` lookups during scrubbing.

use raft_core::{
    all_presets, check_linearizability, compute_counterfactuals, decode_url_state,
    encode_url_state, export_trace_bundle, parse_and_verify_trace_bundle, run_read_anomaly_probe,
    run_simulation_compact, run_simulation_detail_at, ClientOpRecord, CounterfactualSummary,
    LinearizabilityResult, MessageTrace, PresetMetadata, ReadProbeReport, ReadProbeRequest,
    ReplayVerification, SafetyAudit, ScenarioSpec, SimMetrics, TickDetail, TickSummary,
    TraceBundle,
};
use serde::{Deserialize, Serialize};
use std::cell::RefCell;

/// Maximum UTF-8 JSON request length accepted from the WebAssembly host (128 KiB).
pub const MAX_INPUT_BYTES: usize = 131_072;

struct WasmState {
    input_buf: Vec<u8>,
    output_buf: Vec<u8>,
    last_spec: Option<ScenarioSpec>,
}

impl WasmState {
    fn new() -> Self {
        Self {
            input_buf: Vec::new(),
            output_buf: Vec::new(),
            last_spec: None,
        }
    }

    fn write_json<T: Serialize>(&mut self, value: &T) -> u32 {
        self.output_buf.clear();
        match serde_json::to_writer(&mut self.output_buf, value) {
            Ok(()) => u32::try_from(self.output_buf.len()).unwrap_or(0),
            Err(_) => {
                self.output_buf.clear();
                self.output_buf
                    .extend_from_slice(br#"{"ok":false,"error":"serialization error"}"#);
                u32::try_from(self.output_buf.len()).unwrap_or(0)
            }
        }
    }

    fn write_error(&mut self, msg: &str) -> u32 {
        #[derive(Serialize)]
        struct ErrResp<'a> {
            ok: bool,
            error: &'a str,
        }
        self.write_json(&ErrResp {
            ok: false,
            error: msg,
        })
    }
}

thread_local! {
    static STATE: RefCell<WasmState> = RefCell::new(WasmState::new());
}

#[derive(Deserialize)]
struct RunRequest {
    spec: ScenarioSpec,
    #[serde(default = "default_true")]
    include_counterfactuals: bool,
}

fn default_true() -> bool {
    true
}

#[derive(Serialize)]
struct PresetsResponse {
    ok: bool,
    presets: Vec<PresetMetadata>,
}

#[derive(Serialize)]
struct RunResponse<'a> {
    ok: bool,
    spec: &'a ScenarioSpec,
    trace_sha256: &'a str,
    metrics: &'a SimMetrics,
    safety: &'a SafetyAudit,
    linearizability: LinearizabilityResult,
    counterfactuals: Vec<CounterfactualSummary>,
    tick_summaries: &'a [TickSummary],
    messages: &'a [MessageTrace],
    client_ops: &'a [ClientOpRecord],
}

#[derive(Serialize)]
struct TickDetailResponse<'a> {
    ok: bool,
    detail: &'a TickDetail,
}

#[derive(Deserialize)]
struct EncodeUrlRequest {
    spec: ScenarioSpec,
    tick: u64,
}

#[derive(Serialize)]
struct EncodeUrlResponse {
    ok: bool,
    url: String,
}

#[derive(Deserialize)]
struct DecodeUrlRequest {
    url: String,
}

#[derive(Serialize)]
struct DecodeUrlResponse {
    ok: bool,
    spec: ScenarioSpec,
    tick: u64,
}

#[derive(Serialize)]
struct ReadProbeResponse {
    ok: bool,
    report: ReadProbeReport,
}

#[derive(Serialize)]
struct ExportTraceBundleResponse {
    ok: bool,
    bundle: TraceBundle,
    bundle_json: String,
}

#[derive(Serialize)]
struct ImportTraceBundleResponse {
    ok: bool,
    verification: ReplayVerification,
    bundle: TraceBundle,
}

/// Returns the major ABI version supported by this module.
// SAFETY: unique C-ABI export scoped to the `raft-wasm` cdylib module.
#[allow(unsafe_code)]
#[no_mangle]
pub extern "C" fn raft_abi_version() -> u32 {
    1
}

/// Returns the additive minor ABI version supported by this module (`2` for v0.2).
// SAFETY: unique C-ABI export scoped to the `raft-wasm` cdylib module.
#[allow(unsafe_code)]
#[no_mangle]
pub extern "C" fn raft_abi_minor_version() -> u32 {
    2
}

/// Reserves `len` bytes in the internal input scratch buffer and returns its linear-memory offset,
/// or `0` if `len` exceeds `MAX_INPUT_BYTES` (`131,072` bytes).
// SAFETY: unique C-ABI export scoped to the `raft-wasm` cdylib module.
#[allow(unsafe_code)]
#[no_mangle]
pub extern "C" fn raft_alloc_input(len: u32) -> u32 {
    let n = len as usize;
    if n == 0 || n > MAX_INPUT_BYTES {
        return 0;
    }
    STATE.with(|cell| {
        let mut st = cell.borrow_mut();
        st.input_buf.resize(n, 0);
        st.input_buf.as_mut_ptr() as usize as u32
    })
}

/// Returns the linear-memory offset of the latest UTF-8 JSON output buffer.
// SAFETY: unique C-ABI export scoped to the `raft-wasm` cdylib module.
#[allow(unsafe_code)]
#[no_mangle]
pub extern "C" fn raft_output_ptr() -> u32 {
    STATE.with(|cell| {
        let st = cell.borrow();
        st.output_buf.as_ptr() as usize as u32
    })
}

/// Writes the 6 built-in presets JSON payload into the output buffer and returns its byte length.
// SAFETY: unique C-ABI export scoped to the `raft-wasm` cdylib module.
#[allow(unsafe_code)]
#[no_mangle]
pub extern "C" fn raft_presets_json() -> u32 {
    STATE.with(|cell| {
        let mut st = cell.borrow_mut();
        let resp = PresetsResponse {
            ok: true,
            presets: all_presets(),
        };
        st.write_json(&resp)
    })
}

/// Executes `RunRequest` JSON from `input_buf[..len]`, caches only the compact `ScenarioSpec`,
/// writes the simulation + linearizability + counterfactual JSON payload, and returns its byte length.
// SAFETY: unique C-ABI export scoped to the `raft-wasm` cdylib module.
#[allow(unsafe_code)]
#[no_mangle]
pub extern "C" fn raft_run_simulation(len: u32) -> u32 {
    let n = len as usize;
    STATE.with(|cell| {
        let mut st = cell.borrow_mut();
        if n == 0 || n > st.input_buf.len() || n > MAX_INPUT_BYTES {
            return st.write_error("input length out of bounds");
        }
        // Release previous output buffer memory before executing the next run (bounds peak RAM).
        st.output_buf.clear();
        st.output_buf.shrink_to_fit();
        let req: RunRequest = match serde_json::from_slice(&st.input_buf[..n]) {
            Ok(r) => r,
            Err(e) => return st.write_error(&format!("invalid JSON request: {e}")),
        };
        let sim = match run_simulation_compact(&req.spec) {
            Ok(s) => s,
            Err(e) => return st.write_error(&e),
        };
        let linearizability = check_linearizability(&sim.client_ops);
        let counterfactuals = if req.include_counterfactuals {
            match compute_counterfactuals(&req.spec) {
                Ok(c) => c,
                Err(e) => return st.write_error(&e),
            }
        } else {
            Vec::new()
        };

        let out_len = {
            let resp = RunResponse {
                ok: true,
                spec: &sim.spec,
                trace_sha256: &sim.trace_sha256,
                metrics: &sim.metrics,
                safety: &sim.safety,
                linearizability,
                counterfactuals,
                tick_summaries: &sim.tick_summaries,
                messages: &sim.messages,
                client_ops: &sim.client_ops,
            };
            st.write_json(&resp)
        };
        st.last_spec = Some(req.spec);
        out_len
    })
}

/// Replays the cached `ScenarioSpec` to `tick` in O(1) memory and writes `TickDetail` JSON.
// SAFETY: unique C-ABI export scoped to the `raft-wasm` cdylib module.
#[allow(unsafe_code)]
#[no_mangle]
pub extern "C" fn raft_get_tick_detail(tick: u32) -> u32 {
    STATE.with(|cell| {
        let mut st = cell.borrow_mut();
        let spec = match st.last_spec.clone() {
            Some(s) => s,
            None => return st.write_error("no simulation cached"),
        };
        let detail = match run_simulation_detail_at(&spec, u64::from(tick)) {
            Ok(d) => d,
            Err(e) => return st.write_error(&e),
        };
        let resp = TickDetailResponse {
            ok: true,
            detail: &detail,
        };
        st.write_json(&resp)
    })
}

/// Encodes `EncodeUrlRequest` JSON into a compact deterministic `#v=1&...` URL seed payload.
// SAFETY: unique C-ABI export scoped to the `raft-wasm` cdylib module.
#[allow(unsafe_code)]
#[no_mangle]
pub extern "C" fn raft_encode_url(len: u32) -> u32 {
    let n = len as usize;
    STATE.with(|cell| {
        let mut st = cell.borrow_mut();
        if n == 0 || n > st.input_buf.len() || n > MAX_INPUT_BYTES {
            return st.write_error("input length out of bounds");
        }
        let req: EncodeUrlRequest = match serde_json::from_slice(&st.input_buf[..n]) {
            Ok(r) => r,
            Err(e) => return st.write_error(&format!("invalid JSON request: {e}")),
        };
        match encode_url_state(&req.spec, req.tick) {
            Ok(url) => st.write_json(&EncodeUrlResponse { ok: true, url }),
            Err(e) => st.write_error(&e),
        }
    })
}

/// Decodes `DecodeUrlRequest` JSON into `(ScenarioSpec, tick)`.
// SAFETY: unique C-ABI export scoped to the `raft-wasm` cdylib module.
#[allow(unsafe_code)]
#[no_mangle]
pub extern "C" fn raft_decode_url(len: u32) -> u32 {
    let n = len as usize;
    STATE.with(|cell| {
        let mut st = cell.borrow_mut();
        if n == 0 || n > st.input_buf.len() || n > MAX_INPUT_BYTES {
            return st.write_error("input length out of bounds");
        }
        let req: DecodeUrlRequest = match serde_json::from_slice(&st.input_buf[..n]) {
            Ok(r) => r,
            Err(e) => return st.write_error(&format!("invalid JSON request: {e}")),
        };
        match decode_url_state(&req.url) {
            Ok((spec, tick)) => st.write_json(&DecodeUrlResponse {
                ok: true,
                spec,
                tick,
            }),
            Err(e) => st.write_error(&e),
        }
    })
}

/// Runs a read-only clock-drift anomaly probe sweep without mutating cached `last_spec`.
// SAFETY: unique C-ABI export scoped to the `raft-wasm` cdylib module.
#[allow(unsafe_code)]
#[no_mangle]
pub extern "C" fn raft_run_read_probe(len: u32) -> u32 {
    let n = len as usize;
    STATE.with(|cell| {
        let mut st = cell.borrow_mut();
        if n == 0 || n > st.input_buf.len() || n > MAX_INPUT_BYTES {
            return st.write_error("input length out of bounds");
        }
        let req: ReadProbeRequest = match serde_json::from_slice(&st.input_buf[..n]) {
            Ok(r) => r,
            Err(e) => return st.write_error(&format!("invalid JSON request: {e}")),
        };
        match run_read_anomaly_probe(&req) {
            Ok(report) => st.write_json(&ReadProbeResponse { ok: true, report }),
            Err(e) => st.write_error(&e),
        }
    })
}

/// Exports a deterministic `v2` TraceBundle JSON without mutating cached `last_spec`.
// SAFETY: unique C-ABI export scoped to the `raft-wasm` cdylib module.
#[allow(unsafe_code)]
#[no_mangle]
pub extern "C" fn raft_export_trace_bundle(len: u32) -> u32 {
    let n = len as usize;
    STATE.with(|cell| {
        let mut st = cell.borrow_mut();
        if n == 0 || n > st.input_buf.len() || n > MAX_INPUT_BYTES {
            return st.write_error("input length out of bounds");
        }
        let req: EncodeUrlRequest = match serde_json::from_slice(&st.input_buf[..n]) {
            Ok(r) => r,
            Err(e) => return st.write_error(&format!("invalid JSON request: {e}")),
        };
        match export_trace_bundle(&req.spec, req.tick) {
            Ok((bundle, bundle_json)) => st.write_json(&ExportTraceBundleResponse {
                ok: true,
                bundle,
                bundle_json,
            }),
            Err(e) => st.write_error(&e),
        }
    })
}

/// Parses and deterministically verifies raw UTF-8 `TraceBundle` JSON bytes directly from
/// `input_buf[..len]` (128 KiB cap parity with native CLI). Strictly verify-only: never mutates
/// cached `last_spec`.
// SAFETY: unique C-ABI export scoped to the `raft-wasm` cdylib module.
#[allow(unsafe_code)]
#[no_mangle]
pub extern "C" fn raft_import_trace_bundle(len: u32) -> u32 {
    let n = len as usize;
    STATE.with(|cell| {
        let mut st = cell.borrow_mut();
        if n == 0 || n > st.input_buf.len() || n > MAX_INPUT_BYTES {
            return st.write_error("input length out of bounds");
        }
        let res = parse_and_verify_trace_bundle(&st.input_buf[..n]);
        match res {
            Ok((bundle, _, _, verification)) => st.write_json(&ImportTraceBundleResponse {
                ok: true,
                verification,
                bundle,
            }),
            Err(e) => st.write_error(&e),
        }
    })
}
