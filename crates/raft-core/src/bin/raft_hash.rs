//! Native CLI emitting canonical `x86_64` SHA-256 simulation digests for all presets
//! (and optional `--with-probes` clock-drift probe digest) so `tools/test_wasm_headless.mjs`
//! can assert live `x86_64 == wasm32` bit-exact parity.

use raft_core::{
    all_presets, preset_spec, run_read_anomaly_probe, run_simulation, NodeId, ReadProbeRequest,
};
use serde::Serialize;
use std::collections::BTreeMap;

#[derive(Serialize)]
struct HashWithProbes {
    presets: BTreeMap<String, String>,
    read_probe_sha256: String,
}

fn main() {
    let with_probes = std::env::args().skip(1).any(|a| a == "--with-probes");
    let mut hashes: BTreeMap<String, String> = BTreeMap::new();
    for preset in all_presets() {
        let res = run_simulation(&preset.default_spec)
            .unwrap_or_else(|e| panic!("preset {} failed: {e}", preset.id));
        hashes.insert(preset.id, res.trace_sha256);
    }

    if with_probes {
        let spec = preset_spec("read-drift-boundary").expect("read-drift-boundary preset");
        let report = run_read_anomaly_probe(&ReadProbeRequest {
            spec,
            target_node: NodeId(0),
            fault_tick: 45,
            rate_milli_samples: Vec::new(),
        })
        .expect("read-drift-boundary probe");
        let payload = HashWithProbes {
            presets: hashes,
            read_probe_sha256: report.probe_sha256,
        };
        let json = serde_json::to_string(&payload).expect("serialize preset + probe hashes");
        println!("{json}");
    } else {
        let json = serde_json::to_string(&hashes).expect("serialize preset hashes");
        println!("{json}");
    }
}
