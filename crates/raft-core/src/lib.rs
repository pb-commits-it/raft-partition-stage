#![forbid(unsafe_code)]

//! Deterministic Ongaro Raft consensus engine, asymmetric virtual network simulator,
//! Porcupine register linearizability checker, presets, and seed URL codec.

pub mod linearizability;
pub mod model;
pub mod network;
pub mod presets;
pub mod raft;
pub mod read_probe;
pub mod rng;
pub mod sha256;
pub mod sim;
pub mod trace_bundle;
pub mod url_codec;

/// Crate API version identifier.
pub const ENGINE_VERSION: &str = "0.1.0";

pub use linearizability::{
    check_linearizability, LinearizabilityResult, LinearizabilityStatus, LinearizationPoint,
    ViolationWitness, MAX_MEMO_STATES, MAX_OPS_PER_KEY,
};
pub use model::{
    is_valid_key, ClientOpKind, ClientOpRecord, ClientOpStatus, ClientOutput, ClusterConfig,
    Command, EventAction, LinkMatrixCell, LinkState, LogEntry, MessageTrace, MsgStatus, NodeDetail,
    NodeId, NodeSummary, RaftFlags, ReadMode, Role, RpcPayload, SafetyAudit, ScenarioSpec,
    ScheduledEvent, SimMetrics, SimulationResult, TickDetail, TickSummary, MAX_CLOCK_RATE_MILLI,
    MAX_DELAY_TICKS, MAX_EVENTS, MAX_JITTER_TICKS, MAX_KEY_LEN, MAX_LOGICAL_LOG_INDEX, MAX_LOG_LEN,
    MAX_SAFE_I64, MAX_SAFE_U64, MAX_SNAPSHOT_CHUNKS, MAX_SNAPSHOT_CHUNK_ENTRIES,
    MAX_SNAPSHOT_THRESHOLD, MAX_TICKS, MAX_TIMER_TICKS, MIN_SAFE_I64,
};
pub use presets::{
    all_presets, compute_counterfactuals, preset_spec, CounterfactualSummary, PresetMetadata,
};
pub use read_probe::{
    run_read_anomaly_probe, ReadProbeOutcome, ReadProbePoint, ReadProbeReport, ReadProbeRequest,
    DEFAULT_PROBE_RATES_MILLI, MAX_PROBE_SAMPLES,
};
pub use sim::{run_simulation, run_simulation_compact, run_simulation_detail_at};
pub use trace_bundle::{
    export_trace_bundle, parse_and_verify_trace_bundle, ReplayVerification, TraceBundle,
    MAX_TRACE_BUNDLE_BYTES, TRACE_BUNDLE_SCHEMA_VERSION,
};
pub use url_codec::{decode_url_state, encode_url_state, MAX_URL_LEN};

#[cfg(test)]
mod tests {
    use super::ENGINE_VERSION;

    #[test]
    fn engine_version_matches_manifest() {
        assert_eq!(ENGINE_VERSION, "0.1.0");
    }
}
