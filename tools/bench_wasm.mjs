import { execFileSync } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import zlib from "node:zlib";
import { performance } from "node:perf_hooks";

const args = process.argv.slice(2);
let wasmArg = "dist/raft_stage.wasm";
let outPath = null;
for (let i = 0; i < args.length; i++) {
  if (args[i] === "--out" && args[i + 1]) {
    outPath = path.resolve(args[++i]);
  } else if (args[i].startsWith("--out=")) {
    outPath = path.resolve(args[i].slice("--out=".length));
  } else if (!args[i].startsWith("--")) {
    wasmArg = args[i];
  }
}

const WASM_PATH = path.resolve(wasmArg);
const wasmBytes = fs.readFileSync(WASM_PATH);
const wasmGzipBytes = zlib.gzipSync(wasmBytes, { level: 9 }).length;
const wasmBrotliBytes = zlib.brotliCompressSync(wasmBytes, {
  params: { [zlib.constants.BROTLI_PARAM_QUALITY]: 11 },
}).length;

const buildMetaPath = path.join(path.dirname(WASM_PATH), "wasm-build-meta.json");
const wasmBuildMeta = fs.existsSync(buildMetaPath)
  ? JSON.parse(fs.readFileSync(buildMetaPath, "utf8"))
  : null;
const wasmOptApplied = Boolean(wasmBuildMeta?.wasm_opt_applied);

const enc = new TextEncoder();
const dec = new TextDecoder();

function pct(sorted, p) {
  const idx = Math.min(sorted.length - 1, Math.floor((p / 100) * sorted.length));
  return Number(sorted[idx].toFixed(3));
}

function summarize(samples) {
  const sorted = [...samples].sort((a, b) => a - b);
  return {
    n: sorted.length,
    min_ms: Number(sorted[0].toFixed(3)),
    p50_ms: pct(sorted, 50),
    p95_ms: pct(sorted, 95),
    max_ms: Number(sorted[sorted.length - 1].toFixed(3)),
  };
}

// 1. Genuine cold WebAssembly.instantiate across n=30 fresh Node.js child processes
//    (clean V8 isolate per sample, avoiding in-process NativeModuleCache reuse).
const COLD_CHILD_SCRIPT = `
import fs from "node:fs";
import { performance } from "node:perf_hooks";
const bytes = fs.readFileSync(process.env.WASM_PATH);
const t0 = performance.now();
const { instance } = await WebAssembly.instantiate(bytes, {});
instance.exports.raft_abi_version();
process.stdout.write(String(performance.now() - t0));
`;

const coldSamples = [];
for (let i = 0; i < 30; i++) {
  const rawMs = execFileSync(
    process.execPath,
    ["--input-type=module", "-e", COLD_CHILD_SCRIPT],
    {
      env: { ...process.env, WASM_PATH },
      encoding: "utf8",
      stdio: ["ignore", "pipe", "pipe"],
    }
  ).trim();
  const ms = Number(rawMs);
  if (!Number.isFinite(ms)) {
    throw new Error(`Invalid cold instantiate timing from child process: ${JSON.stringify(rawMs)}`);
  }
  coldSamples.push(ms);
}

// 2. Warm in-process WebAssembly.Module + WebAssembly.Instance repeat (n=30 after 1 warmup).
{
  const warmMod = new WebAssembly.Module(wasmBytes);
  const warmInst = new WebAssembly.Instance(warmMod, {});
  warmInst.exports.raft_abi_version();
}
const warmSamples = [];
for (let i = 0; i < 30; i++) {
  const t0 = performance.now();
  const mod = new WebAssembly.Module(wasmBytes);
  const inst = new WebAssembly.Instance(mod, {});
  inst.exports.raft_abi_version();
  warmSamples.push(performance.now() - t0);
}

const wasmMod = new WebAssembly.Module(wasmBytes);
const inst = new WebAssembly.Instance(wasmMod, {});
const ex = inst.exports;

function readJson(len) {
  const ptr = ex.raft_output_ptr() >>> 0;
  return JSON.parse(dec.decode(new Uint8Array(ex.memory.buffer, ptr, len >>> 0)));
}

function callJson(fn, obj) {
  const bytes = enc.encode(JSON.stringify(obj));
  const ptr = ex.raft_alloc_input(bytes.length) >>> 0;
  new Uint8Array(ex.memory.buffer, ptr, bytes.length).set(bytes);
  const outLen = fn(bytes.length) >>> 0;
  return readJson(outLen);
}

function callRaw(fn, bytes) {
  const ptr = ex.raft_alloc_input(bytes.length) >>> 0;
  new Uint8Array(ex.memory.buffer, ptr, bytes.length).set(bytes);
  const outLen = fn(bytes.length) >>> 0;
  return readJson(outLen);
}

const presets = readJson(ex.raft_presets_json() >>> 0).presets;
const asym = presets.find((p) => p.id === "asymmetric-prevote").default_spec;
const stale = presets.find((p) => p.id === "stale-leader-read").default_spec;
const joint = presets.find((p) => p.id === "joint-consensus").default_spec;
const snapChaos = presets.find((p) => p.id === "snapshot-chunk-chaos").default_spec;
const jointTransfer = presets.find((p) => p.id === "joint-split-vote-transfer").default_spec;
const driftBoundary = presets.find((p) => p.id === "read-drift-boundary").default_spec;

// Warmup
for (let i = 0; i < 5; i++) {
  callJson(ex.raft_run_simulation, { spec: asym, include_counterfactuals: true });
}

// 3. Full 160-tick 5-node asymmetric-prevote + Porcupine + 3-mode counterfactual sweep (n=60)
const asymSweepSamples = [];
for (let i = 0; i < 60; i++) {
  const t0 = performance.now();
  callJson(ex.raft_run_simulation, { spec: asym, include_counterfactuals: true });
  asymSweepSamples.push(performance.now() - t0);
}

// 4. Single simulation only (160-tick 5-node asymmetric-prevote + Porcupine, n=100)
const asymSingleSamples = [];
for (let i = 0; i < 100; i++) {
  const t0 = performance.now();
  callJson(ex.raft_run_simulation, { spec: asym, include_counterfactuals: false });
  asymSingleSamples.push(performance.now() - t0);
}

// 5. Stale-leader read + Porcupine violation witness + 3-mode counterfactual (n=60)
const staleSamples = [];
for (let i = 0; i < 60; i++) {
  const t0 = performance.now();
  callJson(ex.raft_run_simulation, { spec: stale, include_counterfactuals: true });
  staleSamples.push(performance.now() - t0);
}

// 6. Joint-consensus 190-tick migration + 3-mode counterfactual (n=60)
const jointSamples = [];
for (let i = 0; i < 60; i++) {
  const t0 = performance.now();
  callJson(ex.raft_run_simulation, { spec: joint, include_counterfactuals: true });
  jointSamples.push(performance.now() - t0);
}

// 7. Snapshot compaction & chunked InstallSnapshot chaos 180-tick full sweep (n=60)
const snapChaosSamples = [];
for (let i = 0; i < 60; i++) {
  const t0 = performance.now();
  callJson(ex.raft_run_simulation, { spec: snapChaos, include_counterfactuals: true });
  snapChaosSamples.push(performance.now() - t0);
}

// 8. Joint split-vote safety & TimeoutNow transfer 220-tick full sweep (n=60)
const jointTransferSamples = [];
for (let i = 0; i < 60; i++) {
  const t0 = performance.now();
  callJson(ex.raft_run_simulation, { spec: jointTransfer, include_counterfactuals: true });
  jointTransferSamples.push(performance.now() - t0);
}

// 9. Clock-drift read anomaly probe (12-rate x 3-mode = 36 deterministic sims, n=20)
const probeSamples = [];
for (let i = 0; i < 20; i++) {
  const t0 = performance.now();
  callJson(ex.raft_run_read_probe, {
    spec: driftBoundary,
    target_node: 0,
    fault_tick: 45,
  });
  probeSamples.push(performance.now() - t0);
}

// 10. TraceBundle v2 raw-byte parse + deterministic replay verification (n=60)
const exportedBundle = callJson(ex.raft_export_trace_bundle, {
  spec: snapChaos,
  tick: 84,
});
const bundleRawBytes = enc.encode(exportedBundle.bundle_json);
const traceVerifySamples = [];
for (let i = 0; i < 60; i++) {
  const t0 = performance.now();
  callRaw(ex.raft_import_trace_bundle, bundleRawBytes);
  traceVerifySamples.push(performance.now() - t0);
}

// 11. On-demand tick detail lookup (scrubbing hot path, n=200)
const scrubSamples = [];
for (let i = 0; i < 200; i++) {
  const t0 = performance.now();
  readJson(ex.raft_get_tick_detail(i % 150) >>> 0);
  scrubSamples.push(performance.now() - t0);
}

const report = {
  host: `${process.arch} ${os.platform()}`,
  cpu_threads: os.cpus().length,
  node_version: process.version,
  gpu: "not measured",
  wasm_imports: WebAssembly.Module.imports(wasmMod).length,
  wasm_opt_applied: wasmOptApplied,
  wasm_raw_bytes: wasmBytes.length,
  wasm_gzip_bytes: wasmGzipBytes,
  wasm_brotli_bytes: wasmBrotliBytes,
  peak_wasm_memory_bytes: ex.memory.buffer.byteLength,
  benchmarks: {
    cold_instantiate_fresh_process: summarize(coldSamples),
    warm_in_process_instantiate: summarize(warmSamples),
    asymmetric_prevote_single_160t: summarize(asymSingleSamples),
    asymmetric_prevote_full_sweep_160t: summarize(asymSweepSamples),
    stale_leader_read_full_sweep_150t: summarize(staleSamples),
    joint_consensus_full_sweep_190t: summarize(jointSamples),
    snapshot_chunk_chaos_180t: summarize(snapChaosSamples),
    joint_split_vote_transfer_220t: summarize(jointTransferSamples),
    read_drift_probe_12rate: summarize(probeSamples),
    trace_bundle_verify: summarize(traceVerifySamples),
    tick_detail_scrub: summarize(scrubSamples),
  },
};

const json = JSON.stringify(report, null, 2);
if (outPath) {
  fs.mkdirSync(path.dirname(outPath), { recursive: true });
  fs.writeFileSync(outPath, `${json}\n`, "utf8");
}
console.log(json);
