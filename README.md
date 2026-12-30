# raft-partition-stage

**Deterministic Raft Split-Brain, Asymmetric Partition & Pre-Vote Workbench**

Slice directed asymmetric network links (`A → B`, `B → C`, `A ↛ C`), drop heartbeats selectively, inject clock pauses or stale-leader reads, and scrub every RPC packet against a real Rust Ongaro Raft state machine compiled to zero-import WebAssembly with an exact Porcupine register linearizability checker.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="./assets/architecture-dark.svg">
  <source media="(prefers-color-scheme: light)" srcset="./assets/architecture-light.svg">
  <img alt="raft-partition-stage architecture diagram showing asymmetric virtual network matrix, Ongaro Raft engine, PreVote term-inflation comparison, Porcupine linearizability checker, and zero-import WASM telemetry" src="./assets/architecture-light.svg">
</picture>

## Why This Workbench Exists

Classical Raft animations only show symmetric partitions and happy-path leader elections. Real production consensus incidents (Cloudflare, RethinkDB, etcd, CockroachDB) stem from non-transitive **asymmetric partitions**, **disruptive term inflation**, **stale-leader reads**, and **clock-skewed leader leases**:

- **Asymmetric Term-Inflation Storm (`PreVote` §9.6):** When node `E` loses inbound heartbeats from leader `A` while `E`'s outbound `RequestVote` packets still reach `{A, B, C, D}`, vanilla Raft forces healthy leader `A` to step down repeatedly even though `E`'s log cannot win the election. Enabling `PreVote` stops term inflation (`max_term = 1`, `0` disruptions).
- **Asymmetric Triangle (`CheckQuorum` §6.2 vs `PreVote` §9.6):** In a 3-node cluster where `A ↔ B` and `B ↔ C` stay open while `A ↔ C` is bidirectionally cut, leader `C` keeps quorum through bridge follower `B` (`CheckQuorum` causes `B` to ignore `A`'s `RequestVote` within `C`'s lease, yielding `0` disruptions), yet leader-cut node `A` still locally inflates its own term to `T6` until `PreVote` is enabled.
- **Stale-Leader & Clock-Skewed Lease Reads vs `ReadIndex` (§6.4):** Serving local reads from a partitioned leader—or relying on leader leases when a GC pause slows the leader's local clock—produces linearizability violations caught live with exact causal witnesses by the built-in Porcupine bitset-DFS checker. `ReadIndex` confirms leadership via quorum heartbeats and remains linearizable under arbitrary clock skew.
- **Joint Consensus (`C_old → C_{old,new} → C_new`, §4.3) & Figure 8 (§5.4.2):** Enforces simultaneous dual quorums during voter migration with non-voting learners, automatic `C_new` follow-up, old-leader step-down, and strict current-term commit rules.

## Built-In Production Presets

| # | Preset ID | Failure Mode Demonstrated | Default Outcome | Guarded Outcome |
|---|---|---|---|---|
| 01 | `asymmetric-prevote` | 5-node Cloudflare/RethinkDB asymmetric term storm (`{A..D} ↛ E`, `E → {A..D}` open) | `max T6`, `2` leader disruptions, `6` spurious bumps | `PreVote ON`: `max T1`, `0` disruptions, `0` bumps |
| 02 | `asymmetric-triangle-liveness` | 3-node non-transitive reachability (`A ↔ B`, `B ↔ C`, `A ↔ C` cut) | `CheckQuorum` only: `0` disrupts, `A` inflates to `T6` | `PreVote ON`: `max T1`, `0` local bumps |
| 03 | `stale-leader-read` | Partitioned leader `A` answers `GET(x)` locally after majority commits `x=2` | `StaleLocal`: **Non-Linearizable** (`Op #3` stale `1`) | `ReadIndex`: **Linearizable** |
| 04 | `lease-clock-skew` | 20× clock stall / GC pause keeps `A`'s lease unexpired after election | `LeaseRead`: **Non-Linearizable** (`Op #3` stale `1`) | `ReadIndex`: **Linearizable** |
| 05 | `joint-consensus` | Voter migration `{A,B,C} → {C,D,E}` under partition with learners | Dual-quorum hold in `C_{old,new}` until `{D,E}` heals | Clean `C_new` handoff, old leader `A` steps down |
| 06 | `figure8-commit` | Ongaro 2014 Figure 8 crash/recovery prior-term replication | Prior-term entry held uncommitted until current term commits | `5/5` Raft invariants preserved |

## Architecture & Guarantees

- **Zero `unsafe` Rust (`crates/raft-core` `#![forbid(unsafe_code)]`, `crates/raft-wasm` `#![deny(unsafe_code)]`):** Deterministic `BTreeMap`/`BTreeSet` state and portable `SplitMix64` PRNG with zero floating-point or pointer-width dependence; `x86_64` and `wasm32-unknown-unknown` emit bit-identical SHA-256 trace digests across all 6 presets.
- **Continuous 5-Invariant Figure 3 Safety Auditor:** Checks Election Safety, Leader Append-Only, Log Matching, Leader Completeness, and State Machine Safety on every simulated tick (`0` violations across `500` randomized chaotic asymmetric-partition + crash/restart seeds covering `>= 60,000` cluster ticks).
- **Exact Per-Key Porcupine Linearizability Checker:** Memoized Wing-Gong bitset-DFS over monotonic `event_seq` intervals with explicit `UncertainWrite` semantics for log-appended pending/aborted writes, explicit state-budget capping (`SearchBudgetExceeded`), and minimal causal violation witnesses (`0` false positives / `0` false negatives against an independent brute-force oracle across `200` randomized histories).
- **Deterministic `#v=1` Shareable Seed URLs:** Every asymmetric matrix cut, heartbeat filter, clock pause, injected client op, and scrub tick encodes into a compact bounded hash URL (`#v=1&...`) that reloads bit-for-bit offline.
- **Offline Static Bundle & Strict CSP:** Zero runtime npm dependencies, zero `fetch()`/XHR requests (`connect-src 'none'`), bundled SIL OFL 1.1 WOFF2 fonts (Instrument Serif, Inter Tight, IBM Plex Mono), light & dark themes, and full keyboard + screen-reader matrix operation.

## Measured Bundle Telemetry & CPU Benchmarks

Measured with `node tools/bench_wasm.mjs dist/raft_stage.wasm` and `npm --prefix web run build` on `x86_64 Linux`, Rust `1.85.0`, `wasm-opt -Oz --converge`, and Node `v24.8.0`. **GPU: not measured** (CPU-only workload).

| Artifact / Benchmark | Measured Value | Notes |
|---|---:|---|
| Standalone `dist/raft_stage.wasm` | **318.0 KiB** raw · **128.1 KiB** gzip · **104.4 KiB** brotli | `325,675 B`, `0` host imports, `3.56 MiB` peak RAM on 3× 400t/128-PUT stress |
| Embedded `web/dist/raft-wasm.js` | **424.3 KiB** raw · **170.4 KiB** gzip · **140.7 KiB** brotli | Base64 static JS keeping CSP `connect-src 'none'` |
| App shell (`app.js` + `styles.css` + `index.html`) | **72.2 KiB** raw (`17.3 KiB` gzip for JS+CSS) | Zero external runtime dependencies |
| Cold `WebAssembly.instantiate` (`n=30` fresh processes) | **2.909 ms** p50 (`6.375 ms` p95) | Isolated Node.js child process per sample (fresh V8 isolate, zero cache reuse) |
| Warm in-process `WebAssembly.Module`/`Instance` repeat (`n=30`) | **0.085 ms** p50 (`0.225 ms` p95) | Same-process repeat after 1 warmup (reflects V8 `NativeModuleCache` hit) |
| `asymmetric-prevote` single 160-tick sim (`n=100`) | **1.966 ms** p50 (`2.529 ms` p95) | Includes 5-invariant audit + Porcupine check |
| `asymmetric-prevote` full sweep (`n=60`) | **3.753 ms** p50 (`7.543 ms` p95) | Active run + Porcupine + 3 counterfactual configs |
| `stale-leader-read` full sweep (`n=60`) | **2.977 ms** p50 (`4.325 ms` p95) | Includes minimal stale-read witness extraction |
| `joint-consensus` 190-tick full sweep (`n=60`) | **3.627 ms** p50 (`4.848 ms` p95) | Dual-quorum `C_old → C_{old,new} → C_new` |
| `raft_get_tick_detail(tick)` replay (`n=200`) | **0.094 ms** p50 (`0.255 ms` p95) | O(1)-memory on-demand log/KV/matrix replay for 60 FPS scrubbing |

## Local Build & Verification

Requires Rust `1.85.0` (MSRV) and `stable` with target `wasm32-unknown-unknown`, Node `24.x`, and Chrome/Chromium for headless browser checks.

```bash
# Run full local verification: hygiene, MSRV 1.85.0 + stable fmt/clippy/test/wasm,
# wasm-opt, live x86_64==wasm32 parity, TypeScript build, DOM/scenario tests,
# and 12-state CDP + axe-core + SVG >=8% text headroom verification.
./scripts/verify.sh

# Run local security checks: gitleaks (dir + full git history), cargo-audit, and npm audit.
./scripts/security.sh

# Run CPU microbenchmarks and regenerate architecture SVG plates.
node tools/bench_wasm.mjs dist/raft_stage.wasm
node tools/generate_plates.mjs
```

To open the offline web workbench locally after `./scripts/verify.sh`:

```bash
python3 -m http.server 8080 --bind 127.0.0.1 --directory web/dist
```

## License

Code is licensed under the [MIT License](./LICENSE). Bundled web fonts (Instrument Serif, Inter Tight, and unmodified Original Version IBM Plex Mono) are licensed under the SIL Open Font License 1.1; see [THIRD_PARTY_NOTICES.md](./THIRD_PARTY_NOTICES.md) and `web/fonts/OFL-LICENSE.txt` for full copyright, Reserved Font Name, and third-party notices.
