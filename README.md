# raft-partition-stage

**Deterministic Raft Split-Brain, Compaction, Leadership Transfer & Clock-Drift Workbench (`v0.2.0`)**

Slice directed asymmetric network links (`A → B`, `B → C`, `A ↛ C`), drop heartbeats or individual snapshot chunks, inject clock pauses or lease-safe `TimeoutNow` leadership transfers, and scrub every RPC packet against a real Rust Ongaro Raft state machine compiled to zero-import WebAssembly with an exact Porcupine register linearizability checker and a headless deterministic replay CLI (`raft_replay`).

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="./assets/architecture-dark.svg">
  <source media="(prefers-color-scheme: light)" srcset="./assets/architecture-light.svg">
  <img alt="raft-partition-stage v0.2.0 architecture diagram showing asymmetric virtual network matrix, Ongaro Raft engine with chunked InstallSnapshot and TimeoutNow transfer, PreVote term-inflation comparison, Porcupine linearizability checker and clock-drift probe, and zero-import WASM telemetry" src="./assets/architecture-light.svg">
</picture>

## Why This Workbench Exists

Classical Raft animations only show symmetric partitions and happy-path leader elections. Real production consensus incidents stem from non-transitive **asymmetric partitions**, **disruptive term inflation**, **chunked snapshot failures**, **joint-consensus split votes**, **stale-leader reads**, and **clock-skewed leader leases**:

- **Asymmetric Term-Inflation Storm (`PreVote` §9.6):** When node `E` loses inbound heartbeats from leader `A` while `E`'s outbound `RequestVote` packets still reach `{A, B, C, D}`, vanilla Raft forces healthy leader `A` to step down repeatedly even though `E`'s log cannot win the election. Enabling `PreVote` stops term inflation (`max_term = 1`, `0` disruptions).
- **Asymmetric Triangle (`CheckQuorum` §6.2 vs `PreVote` §9.6):** In a 3-node cluster where `A ↔ B` and `B ↔ C` stay open while `A ↔ C` is bidirectionally cut, leader `C` keeps quorum through bridge follower `B` (`CheckQuorum` causes `B` to ignore `A`'s `RequestVote` within `C`'s lease, yielding `0` disruptions), yet leader-cut node `A` still locally inflates its own term to `T6` until `PreVote` is enabled.
- **Log Compaction & Chunked `InstallSnapshot` Chaos (§7):** Leaders compact applied prefixes into persistent SHA-256-verified snapshots and transfer multi-chunk snapshots (up to 64 chunks tracked via a 64-bit follower acknowledgement bitmap) across dropped, reordered, and duplicated chunks, follower mid-transfer crashes, and leader re-compaction while keeping CheckQuorum liveness intact.
- **Joint Consensus (`C_old → C_{old,new} → C_new`, §4.3) & Lease-Safe `TimeoutNow` Transfer (§3.10):** Enforces simultaneous dual quorums, optional learner catch-up gating with bounded timeout, uncommitted config rollback telemetry, and `TimeoutNow` leadership transfers that irrevocably revoke the transferring leader's read lease for the rest of its term before sending `TimeoutNowReq`.
- **Stale-Leader & Clock-Skewed Lease Reads vs `ReadIndex` (§6.4):** `LeaseRead` is linearizable only under **bounded clock drift and no leadership transfer in progress**—the drift bound limits *relative* clock-rate divergence between the lease holder and voters (a voter running `k×` fast is mathematically equivalent to a leader running `k×` slow). The built-in 12-rate Clock-Drift Anomaly Probe sweeps target leader clock rates to expose exact `LeaseRead` break thresholds (`50`, `25`, and `10` milli-ticks/tick at `1.0×`, `1.5×`, and `2.0×` bounds on Preset 09) while `ReadIndex` confirms quorum heartbeats and remains linearizable across every clock rate.

## Built-In Production Presets

| # | Preset ID | Failure Mode Demonstrated | Default Outcome | Guarded Outcome |
|---|---|---|---|---|
| 01 | `asymmetric-prevote` | 5-node asymmetric term storm (`{A..D} ↛ E`, `E → {A..D}` open) | `max T6`, `2` leader disruptions, `6` spurious bumps | `PreVote ON`: `max T1`, `0` disruptions, `0` bumps |
| 02 | `asymmetric-triangle-liveness` | 3-node non-transitive reachability (`A ↔ B`, `B ↔ C`, `A ↔ C` cut) | `CheckQuorum` only: `0` disrupts, `A` inflates to `T6` | `PreVote ON`: `max T1`, `0` local bumps |
| 03 | `stale-leader-read` | Partitioned leader `A` answers `GET(x)` locally after majority commits `x=2` | `StaleLocal`: **Non-Linearizable** (`Op #3` stale `1`) | `ReadIndex`: **Linearizable** |
| 04 | `lease-clock-skew` | 20× clock stall / GC pause keeps `A`'s lease unexpired after election | `LeaseRead`: **Non-Linearizable** (`Op #3` stale `1`) | `ReadIndex`: **Linearizable** |
| 05 | `joint-consensus` | Voter migration `{A,B,C} → {C,D,E}` under partition with learners | Dual-quorum hold in `C_{old,new}` until `{D,E}` heals | Clean `C_new` handoff, old leader `A` steps down |
| 06 | `figure8-commit` | Ongaro 2014 Figure 8 crash/recovery prior-term replication | Prior-term entry held uncommitted until current term commits | `5/5` Raft invariants preserved |
| 07 | `snapshot-chunk-chaos` | Log compaction + chunked `InstallSnapshot` under drop, reorder & duplicate faults | Lagging `E` installs verified snapshot and tail (`k1..k6`) | `5/5` invariants + `Linearizable` |
| 08 | `joint-split-vote-transfer` | 3-way split mid-`C_{old,new}` + learner catch-up + `TimeoutNow` handoff | Zero dual leaders across split; clean `C_new` & transfer | `5/5` invariants + `Linearizable` |
| 09 | `read-drift-boundary` | Calibrated relative clock-drift boundary (`LeaseRead` vs `ReadIndex`) | `LeaseRead` breaks at `≤ 50 / 25 / 10` (`1.0× / 1.5× / 2.0×`) | `ReadIndex`: **Linearizable** across all rates |

## Architecture & Guarantees

- **Zero `unsafe` Rust (`crates/raft-core` `#![forbid(unsafe_code)]`, `crates/raft-wasm` `#![deny(unsafe_code)]`):** Deterministic `BTreeMap`/`BTreeSet` state and portable `SplitMix64` PRNG with zero floating-point or pointer-width dependence; `x86_64` and `wasm32-unknown-unknown` emit bit-identical SHA-256 trace digests across all 9 presets and the clock-drift probe, while all 6 `v0.1.0` presets preserve their exact canonical SHA-256 digests bit-for-bit.
- **Synchronous Compaction-Aware 5-Invariant Safety Auditor:** Records committed and applied entries synchronously before compaction drops any prefix and audits Election Safety, Leader Append-Only, Log Matching, Leader Completeness, and State Machine Safety (including snapshot boundary terms and KV state) on every tick (`0` violations across `500` chaotic asymmetric seeds + `50` compaction chaos seeds + `100` `LeaseRead` leadership-transfer seeds).
- **Exact Per-Key Porcupine Linearizability Checker & Clock-Drift Probe:** Memoized Wing-Gong bitset-DFS over monotonic `event_seq` intervals with explicit `UncertainWrite` semantics, explicit state-budget capping (`SearchBudgetExceeded`), minimal causal violation witnesses (`0` FP/FN against a brute-force oracle across `200` randomized histories), and explicit per-mode `ReadProbeOutcome` classification so no probe verdict is vacuous.
- **Deterministic `#v=1` / `#v=2` Seed URLs & `v2` Trace Bundles:** Pure v0.1 scenarios emit `#v=1&...`; v0.2 scenarios emit `#v=2&...`. Both browser UI and native `raft_replay` CLI exchange raw UTF-8 `v2` JSON Trace Bundles (capped identically at `131,072` bytes / `128 KiB`) with full bidirectional verification parity.
- **Offline Static Bundle & Strict CSP:** Zero runtime npm dependencies, zero `fetch()`/XHR requests (`connect-src 'none'`), inline DOM `<svg>` visualizations only (`img-src 'self'`), bundled SIL OFL 1.1 WOFF2 fonts (Instrument Serif, Inter Tight, IBM Plex Mono), light & dark themes, and full keyboard + screen-reader operation audited across `60` `(viewport × theme × tab)` states (`axe=0`, `0px` overflow, `≥ 44×44px` hit targets).

## Headless Replay CLI (`raft_replay`)

Build and run deterministic offline trace exports, verification replays, and clock-drift probes directly from the terminal:

```bash
cargo +1.85.0 build -p raft-core --bin raft_replay --release --locked

# List all 9 built-in presets
./target/release/raft_replay list

# Export a deterministic v2 Trace Bundle JSON from a preset or #v=1/#v=2 seed URL
./target/release/raft_replay export --preset snapshot-chunk-chaos --tick 84 --out /tmp/snap.json
./target/release/raft_replay export-url --url '#v=2&p=snapshot-chunk-chaos&...' --out /tmp/url.json

# Deterministically replay and fail-closed verify SHA-256, metrics, safety, and linearizability
./target/release/raft_replay replay --in /tmp/snap.json --verify --json

# Run a calibrated clock-drift anomaly probe sweep
./target/release/raft_replay probe --preset read-drift-boundary --target 0 --fault-tick 45 --drift-bound 1500
```

## Measured Bundle Telemetry & CPU Benchmarks

Measured with `node tools/bench_wasm.mjs dist/raft_stage.wasm` and `npm --prefix web run build` on `x86_64 Linux`, Rust `1.85.0`, unoptimized `rustc -Oz/LTO` (`wasm_opt_applied = false`; optional `wasm-opt -Oz --converge` shrinks standalone `.wasm` further when staged via `WASM_OPT_BIN` or `.toolchain/binaryen/bin/wasm-opt`), and Node `v24.8.0`. **GPU: not measured** (CPU-only workload). All sizes use binary `KiB` (`1 KiB = 1,024 B`).

| Artifact / Benchmark | Measured Value | Notes |
|---|---:|---|
| Standalone `dist/raft_stage.wasm` | **476.3 KiB** raw · **149.7 KiB** gzip · **122.1 KiB** brotli | `487,712 B` (`rustc -Oz/LTO`, `wasm_opt_applied = false`), `0` host imports, `3.38 MiB` peak RAM on 3× 400t/128-PUT stress |
| Embedded `web/dist/raft-wasm.js` | **635.3 KiB** raw · **209.1 KiB** gzip · **169.9 KiB** brotli | `650,519 B` Base64 static JS keeping CSP `connect-src 'none'` |
| App shell (`app.js` + `styles.css` + `index.html`) | **91.4 KiB** raw (`21.8 KiB` gzip for JS+CSS) | Zero external runtime dependencies |
| Cold `WebAssembly.instantiate` (`n=30` fresh processes) | **2.441 ms** p50 (`6.695 ms` p95) | Isolated Node.js child process per sample (fresh V8 isolate, zero cache reuse) |
| Warm in-process `WebAssembly.Module`/`Instance` repeat (`n=30`) | **0.110 ms** p50 (`0.216 ms` p95) | Same-process repeat after 1 warmup (reflects V8 `NativeModuleCache` hit) |
| `asymmetric-prevote` single 160-tick sim (`n=100`) | **3.065 ms** p50 (`4.129 ms` p95) | Includes 5-invariant audit + Porcupine check |
| `asymmetric-prevote` full sweep (`n=60`) | **4.806 ms** p50 (`6.738 ms` p95) | Active run + Porcupine + 3 counterfactual configs |
| `stale-leader-read` full sweep (`n=60`) | **4.696 ms** p50 (`6.294 ms` p95) | Includes minimal stale-read witness extraction |
| `joint-consensus` 190-tick full sweep (`n=60`) | **6.061 ms** p50 (`11.373 ms` p95) | Dual-quorum `C_old → C_{old,new} → C_new` |
| `snapshot-chunk-chaos` 180-tick full sweep (`n=60`) | **6.816 ms** p50 (`9.809 ms` p95) | Log compaction + chunked `InstallSnapshot` faults |
| `joint-split-vote-transfer` 220-tick full sweep (`n=60`) | **7.187 ms** p50 (`10.814 ms` p95) | 3-way split + learner catch-up + `TimeoutNow` |
| `read_drift_probe_12rate` (`n=20`) | **15.922 ms** p50 (`20.226 ms` p95) | 12 clock rates × 3 read modes (`36` deterministic sims) |
| `trace_bundle_verify` (`n=60`) | **1.337 ms** p50 (`4.391 ms` p95) | Raw-byte `v2` TraceBundle parse + deterministic replay check |
| `raft_get_tick_detail(tick)` replay (`n=200`) | **0.186 ms** p50 (`1.899 ms` p95) | O(1)-memory on-demand log/KV/matrix replay for 60 FPS scrubbing |

## Local Build & Verification

Requires Rust `1.85.0` (MSRV) and `stable` with target `wasm32-unknown-unknown`, Node `24.x`, and Chrome/Chromium for headless browser checks.

```bash
# Offline end-to-end verification: hygiene, MSRV 1.85.0 + stable fmt/clippy/test/wasm,
# raft_hash + raft_replay CLIs, live x86_64==wasm32 parity, TypeScript build,
# DOM/scenario tests, and 12-state × 5-tab CDP + axe-core + SVG >=8% text headroom.
CARGO_NET_OFFLINE=true NPM_OFFLINE=1 STRICT_CLEAN_TREE=1 ./scripts/verify.sh

# Offline structural security verification (plus any pre-staged gitleaks / cargo-audit):
CARGO_NET_OFFLINE=true NPM_OFFLINE=1 ./scripts/security.sh --offline

# Full pre-release fail-closed security gate (requires gitleaks, cargo-audit, and RUSTSEC_DB / online npm):
REQUIRE_SECURITY_TOOLS=1 ./scripts/security.sh

# Run CPU microbenchmarks and regenerate architecture SVG plates:
node tools/bench_wasm.mjs dist/raft_stage.wasm --out /tmp/bench.json
node tools/generate_plates.mjs --bench /tmp/bench.json
```

To open the offline web workbench locally after `./scripts/verify.sh`:

```bash
python3 -m http.server 8080 --bind 127.0.0.1 --directory web/dist
```

## License

Code is licensed under the [MIT License](./LICENSE). Bundled web fonts (Instrument Serif, Inter Tight, and unmodified Original Version IBM Plex Mono) are licensed under the SIL Open Font License 1.1; see [THIRD_PARTY_NOTICES.md](./THIRD_PARTY_NOTICES.md) and `web/fonts/OFL-LICENSE.txt` for full copyright, Reserved Font Name, and third-party notices.
