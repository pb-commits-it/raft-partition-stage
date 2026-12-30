//! Native CLI emitting canonical `x86_64` SHA-256 simulation digests for all 6 presets
//! so `tools/test_wasm_headless.mjs` can assert live `x86_64 == wasm32` bit-exact parity.

use raft_core::{all_presets, run_simulation};
use std::collections::BTreeMap;

fn main() {
    let mut hashes: BTreeMap<String, String> = BTreeMap::new();
    for preset in all_presets() {
        let res = run_simulation(&preset.default_spec)
            .unwrap_or_else(|e| panic!("preset {} failed: {e}", preset.id));
        hashes.insert(preset.id, res.trace_sha256);
    }
    let json = serde_json::to_string(&hashes).expect("serialize preset hashes");
    println!("{json}");
}
