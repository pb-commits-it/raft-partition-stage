import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const REPO_ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const WASM_PATH = path.resolve(process.argv[2] || path.join(REPO_ROOT, "dist", "raft_stage.wasm"));

assert.ok(fs.existsSync(WASM_PATH), `Missing WASM artifact at ${WASM_PATH}`);
const wasmBytes = fs.readFileSync(WASM_PATH);
const wasmMod = new WebAssembly.Module(wasmBytes);

// Zero host imports strictly enforced
assert.equal(
  WebAssembly.Module.imports(wasmMod).length,
  0,
  `Expected 0 WASM host imports, found ${JSON.stringify(WebAssembly.Module.imports(wasmMod))}`
);

const instance = new WebAssembly.Instance(wasmMod, {});
const ex = instance.exports;
assert.equal(ex.raft_abi_version(), 1);
assert.equal(ex.raft_abi_minor_version(), 2);

const enc = new TextEncoder();
const dec = new TextDecoder();

function readOutput(len) {
  const ptr = ex.raft_output_ptr() >>> 0;
  const view = new Uint8Array(ex.memory.buffer, ptr, len >>> 0);
  return JSON.parse(dec.decode(view));
}

function callWithJson(fn, obj) {
  const bytes = enc.encode(JSON.stringify(obj));
  const inPtr = ex.raft_alloc_input(bytes.length) >>> 0;
  assert.notEqual(inPtr, 0, "raft_alloc_input returned null pointer");
  new Uint8Array(ex.memory.buffer, inPtr, bytes.length).set(bytes);
  const outLen = fn(bytes.length) >>> 0;
  return readOutput(outLen);
}

// 1. Presets list
const presetsLen = ex.raft_presets_json() >>> 0;
const presetsPayload = readOutput(presetsLen);
assert.equal(presetsPayload.ok, true);
assert.equal(presetsPayload.presets.length, 9, "Expected 9 presets");

// 2. Live x86_64 native vs wasm32 SHA-256 trace digest & probe parity across all 9 presets
const targetDir = process.env.CARGO_TARGET_DIR
  ? path.resolve(process.env.CARGO_TARGET_DIR)
  : path.join(REPO_ROOT, "target");
const nativeBin = path.join(targetDir, "release", "raft_hash");
const nativeDebugBin = path.join(targetDir, "debug", "raft_hash");
const hashBin = fs.existsSync(nativeBin) ? nativeBin : nativeDebugBin;
assert.ok(fs.existsSync(hashBin), `Missing native raft_hash binary at ${nativeBin} or ${nativeDebugBin}`);

const nativeWithProbes = JSON.parse(execFileSync(hashBin, ["--with-probes"], { encoding: "utf8" }));
const nativeHashes = nativeWithProbes.presets;

for (const meta of presetsPayload.presets) {
  const res = callWithJson(ex.raft_run_simulation, { spec: meta.default_spec });
  assert.equal(res.ok, true, `Preset ${meta.id} failed in WASM: ${JSON.stringify(res)}`);
  assert.equal(res.safety.election_safety, true);
  assert.equal(res.safety.leader_append_only, true);
  assert.equal(res.safety.log_matching, true);
  assert.equal(res.safety.leader_completeness, true);
  assert.equal(res.safety.state_machine_safety, true);
  assert.equal(res.counterfactuals.length, 3, "Expected 3 counterfactual comparison cards");
  assert.equal(
    res.trace_sha256,
    nativeHashes[meta.id],
    `x86_64 vs wasm32 SHA-256 mismatch on preset ${meta.id}`
  );
}

// 3. Asymmetric Pre-Vote reproduction & on-demand tick detail
const asymMeta = presetsPayload.presets.find((p) => p.id === "asymmetric-prevote");
const asymVanilla = callWithJson(ex.raft_run_simulation, { spec: asymMeta.default_spec });
assert.ok(asymVanilla.metrics.max_term >= 3);
assert.ok(asymVanilla.metrics.leader_disruptions >= 2);
const detailLen = ex.raft_get_tick_detail(50) >>> 0;
const detail50 = readOutput(detailLen);
assert.equal(detail50.ok, true);
assert.equal(detail50.detail.tick, 50);
assert.equal(detail50.detail.nodes.length, 5);

const asymPvSpec = structuredClone(asymMeta.default_spec);
asymPvSpec.flags.pre_vote = true;
const asymPv = callWithJson(ex.raft_run_simulation, { spec: asymPvSpec });
assert.equal(asymPv.metrics.max_term, 1);
assert.equal(asymPv.metrics.leader_disruptions, 0);

// 4. Stale-leader read vs ReadIndex
const staleMeta = presetsPayload.presets.find((p) => p.id === "stale-leader-read");
const staleRes = callWithJson(ex.raft_run_simulation, { spec: staleMeta.default_spec });
assert.equal(staleRes.linearizability.status, "NonLinearizable");
const staleRiSpec = structuredClone(staleMeta.default_spec);
staleRiSpec.flags.read_mode = "ReadIndex";
const staleRiRes = callWithJson(ex.raft_run_simulation, { spec: staleRiSpec });
assert.equal(staleRiRes.linearizability.status, "Linearizable");

// 4b. Snapshot compaction & chunked InstallSnapshot chaos preset in WASM
const snapMeta = presetsPayload.presets.find((p) => p.id === "snapshot-chunk-chaos");
assert.ok(snapMeta, "Expected snapshot-chunk-chaos preset");
const snapRes = callWithJson(ex.raft_run_simulation, { spec: snapMeta.default_spec });
assert.equal(snapRes.ok, true);
assert.equal(snapRes.linearizability.status, "Linearizable");
assert.ok(snapRes.metrics.snapshots_taken >= 1, "Expected snapshots_taken >= 1");
assert.ok(snapRes.metrics.snapshots_installed >= 1, "Expected snapshots_installed >= 1");
assert.ok(snapRes.metrics.snapshot_chunks_dropped >= 1, "Expected snapshot_chunks_dropped >= 1");
assert.ok(snapRes.metrics.snapshot_chunks_reordered >= 1, "Expected snapshot_chunks_reordered >= 1");
assert.ok(snapRes.metrics.snapshot_chunks_duplicated >= 1, "Expected snapshot_chunks_duplicated >= 1");
const snapDetailEnd = readOutput(ex.raft_get_tick_detail(180) >>> 0);
assert.equal(snapDetailEnd.ok, true);
assert.ok(snapDetailEnd.detail.nodes[4].snapshot_last_index >= 4, "Node E must have installed snapshot");

// 4c. Joint split-vote safety & TimeoutNow transfer preset in WASM
const jointXferMeta = presetsPayload.presets.find((p) => p.id === "joint-split-vote-transfer");
assert.ok(jointXferMeta, "Expected joint-split-vote-transfer preset");
const jointXferRes = callWithJson(ex.raft_run_simulation, { spec: jointXferMeta.default_spec });
assert.equal(jointXferRes.ok, true);
assert.equal(jointXferRes.linearizability.status, "Linearizable");
assert.ok(jointXferRes.metrics.joint_config_transitions >= 1, "Expected joint_config_transitions >= 1");
assert.ok(jointXferRes.metrics.timeout_now_transfers >= 1, "Expected timeout_now_transfers >= 1");

// 4d. Clock-drift read anomaly probe parity (x86_64 == wasm32) and cached last_spec isolation
const driftMeta = presetsPayload.presets.find((p) => p.id === "read-drift-boundary");
assert.ok(driftMeta, "Expected read-drift-boundary preset");
const beforeProbeDetail = readOutput(ex.raft_get_tick_detail(50) >>> 0);
assert.equal(beforeProbeDetail.ok, true);
const probeRes = callWithJson(ex.raft_run_read_probe, {
  spec: driftMeta.default_spec,
  target_node: 0,
  fault_tick: 45,
});
assert.equal(probeRes.ok, true, `raft_run_read_probe failed: ${JSON.stringify(probeRes)}`);
assert.equal(probeRes.report.critical_lease_break_rate_milli, 50);
assert.equal(probeRes.report.read_index_always_linearizable, true);
assert.equal(probeRes.report.all_safety_passed, true);
assert.equal(
  probeRes.report.probe_sha256,
  nativeWithProbes.read_probe_sha256,
  "x86_64 vs wasm32 read_probe_sha256 mismatch"
);
// Confirm raft_run_read_probe never overwrote cached last_spec (still joint-split-vote-transfer).
const afterProbeDetail = readOutput(ex.raft_get_tick_detail(50) >>> 0);
assert.equal(afterProbeDetail.ok, true);
assert.deepEqual(afterProbeDetail.detail, beforeProbeDetail.detail, "raft_run_read_probe mutated cached last_spec");

// 5. URL encode/decode round-trip via WASM
const encRes = callWithJson(ex.raft_encode_url, { spec: asymPvSpec, tick: 64 });
assert.equal(encRes.ok, true);
const decRes = callWithJson(ex.raft_decode_url, { url: encRes.url });
assert.equal(decRes.ok, true);
assert.equal(decRes.tick, 64);
assert.deepEqual(decRes.spec, asymPvSpec);

// 6. Allocation cap, invalid JSON, and unsafe >53-bit integer URL rejection
assert.equal(ex.raft_alloc_input(200_000) >>> 0, 0, "alloc > 131072 must return 0");
const badSpecRes = callWithJson(ex.raft_run_simulation, { spec: { invalid: true } });
assert.equal(badSpecRes.ok, false);
const badSeedUrl = callWithJson(ex.raft_decode_url, { url: "#v=1&n=5&seed=18446744073709551615" });
assert.equal(badSeedUrl.ok, false, "seed > 2^53-1 must be rejected cleanly");
const badSeedPrecision = callWithJson(ex.raft_decode_url, { url: "#v=1&n=5&seed=9007199254740993" });
assert.equal(badSeedPrecision.ok, false, "seed 2^53+1 must be rejected cleanly");

// 7. Bounded-memory stress test: 5-node, 400-tick, 128-PUT worst-case scenario run 3x consecutively
const heavyEvents = [];
for (let i = 0; i < 128; i++) {
  heavyEvents.push({
    at_tick: 30 + i * 2,
    action: { ClientPut: { target: null, key: "x", value: i } },
  });
}
const heavySpec = {
  preset_id: "custom",
  node_count: 5,
  seed: 19,
  max_ticks: 400,
  flags: {
    pre_vote: true,
    check_quorum: true,
    read_mode: "ReadIndex",
    append_noop_on_election: true,
    election_timeout_min: 15,
    election_timeout_max: 28,
    heartbeat_interval: 5,
    lease_duration: 12,
  },
  initial_voters: [0, 1, 2, 3, 4],
  events: heavyEvents,
};
for (let run = 1; run <= 3; run++) {
  const hr = callWithJson(ex.raft_run_simulation, { spec: heavySpec, include_counterfactuals: true });
  assert.equal(hr.ok, true, `heavy run ${run} must succeed without OOM trap`);
  const hd = readOutput(ex.raft_get_tick_detail(400) >>> 0);
  assert.equal(hd.ok, true, `heavy run ${run} tick 400 detail must succeed`);
  assert.equal(hd.detail.tick, 400);
}
const peakBytes = ex.memory.buffer.byteLength;
assert.ok(peakBytes <= 16 * 1024 * 1024, `WASM memory ${peakBytes} B exceeded 16 MiB stress bound`);

console.log(
  `test_wasm_headless.mjs: PASS (9/9 presets, 9/9 x86_64==wasm32 SHA-256 + probe parity, 3x 400t/128-PUT stress peak=${(peakBytes / (1024 * 1024)).toFixed(2)} MiB, 0 host imports, ${wasmBytes.length} B)`
);
