//! Deterministic ReadIndex vs LeaseRead vs StaleLocal clock-drift anomaly probe engine.
//!
//! Note on relative clock drift: `clock_drift_bound_milli` bounds *relative* clock-rate
//! divergence between the lease holder and voters (a voter running `k`x fast is mathematically
//! equivalent to a leader running `k`x slow). This probe slows `target_node` across calibrated
//! rate samples to locate the exact phase transition where `LeaseRead` breaks linearizability
//! while `ReadIndex` stays linearizable across all clock rates.

use crate::linearizability::{check_linearizability, LinearizabilityResult, LinearizabilityStatus};
use crate::model::{
    ClientOpKind, ClientOpRecord, ClientOpStatus, ClientOutput, EventAction, NodeId, ReadMode,
    ScenarioSpec, ScheduledEvent, MAX_CLOCK_RATE_MILLI, MAX_EVENTS,
};
use crate::sha256::Sha256;
use crate::sim::run_simulation_opts;
use serde::{Deserialize, Serialize};

/// Maximum clock-rate sample points permitted in a single probe sweep.
pub const MAX_PROBE_SAMPLES: usize = 16;

/// Empirically calibrated default clock-rate sweep (milli-ticks per global tick) spanning
/// CheckQuorum deposition (`1000..=350`), safe lease-expiry abort (`250..=100` at 1.0x), and
/// critical stale-read phase boundaries across `1.0x` (`50`), `1.5x` (`25`), and `2.0x` (`10`).
pub const DEFAULT_PROBE_RATES_MILLI: [u32; 12] =
    [1_000, 750, 500, 350, 250, 150, 100, 50, 25, 10, 5, 1];

/// Explicit per-mode outcome classification for the target node's read operation so no
/// linearizability verdict is ever vacuous.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum ReadProbeOutcome {
    ServedLinearizable,
    ServedStale,
    ServedOtherViolation,
    RejectedNotLeader,
    AbortedLeaseExpired,
    AbortedNotLeader,
    PendingNeverServed,
    NoReadObserved,
}

/// Input specification for a deterministic clock-drift read-anomaly probe sweep.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReadProbeRequest {
    pub spec: ScenarioSpec,
    pub target_node: NodeId,
    pub fault_tick: u64,
    #[serde(default)]
    pub rate_milli_samples: Vec<u32>,
}

/// Single clock-rate measurement point comparing `StaleLocal`, `LeaseRead`, and `ReadIndex`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ReadProbePoint {
    pub rate_milli: u32,
    pub effective_lease_milli: u64,
    pub stale_local_status: LinearizabilityStatus,
    pub stale_local_outcome: ReadProbeOutcome,
    pub lease_read_status: LinearizabilityStatus,
    pub lease_read_outcome: ReadProbeOutcome,
    pub read_index_status: LinearizabilityStatus,
    pub read_index_outcome: ReadProbeOutcome,
    pub lease_read_stale_value: Option<i64>,
    pub read_index_latency_ticks: Option<u64>,
    pub offending_op_id: Option<u64>,
}

/// Complete deterministic read-anomaly probe sweep report with canonical SHA-256 digest.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ReadProbeReport {
    pub target_node: NodeId,
    pub fault_tick: u64,
    pub clock_drift_bound_milli: u32,
    pub critical_lease_break_rate_milli: Option<u32>,
    pub read_index_always_linearizable: bool,
    pub all_safety_passed: bool,
    pub points: Vec<ReadProbePoint>,
    pub probe_sha256: String,
}

/// Executes a bounded deterministic clock-drift anomaly sweep comparing `StaleLocal`,
/// `LeaseRead`, and `ReadIndex` across calibrated node clock rates.
pub fn run_read_anomaly_probe(req: &ReadProbeRequest) -> Result<ReadProbeReport, String> {
    req.spec.validate()?;
    if req.target_node.0 >= req.spec.node_count {
        return Err(format!(
            "target_node {} out of range for node_count {}",
            req.target_node.0, req.spec.node_count
        ));
    }
    if req.fault_tick > req.spec.max_ticks {
        return Err(format!(
            "fault_tick {} exceeds max_ticks {}",
            req.fault_tick, req.spec.max_ticks
        ));
    }

    let mut rates = if req.rate_milli_samples.is_empty() {
        DEFAULT_PROBE_RATES_MILLI.to_vec()
    } else {
        if req.rate_milli_samples.len() > MAX_PROBE_SAMPLES {
            return Err(format!(
                "rate_milli_samples length {} exceeds maximum {MAX_PROBE_SAMPLES}",
                req.rate_milli_samples.len()
            ));
        }
        for &r in &req.rate_milli_samples {
            if r == 0 || r > MAX_CLOCK_RATE_MILLI {
                return Err(format!(
                    "probe rate_milli {r} must be in 1..={MAX_CLOCK_RATE_MILLI}"
                ));
            }
        }
        req.rate_milli_samples.clone()
    };
    rates.sort_unstable_by(|a, b| b.cmp(a));
    rates.dedup();

    let effective_lease_milli = req.spec.flags.effective_lease_milli();
    let mut points = Vec::with_capacity(rates.len());
    let mut critical_lease_break_rate_milli: Option<u32> = None;
    let mut read_index_always_linearizable = true;
    let mut all_safety_passed = true;

    for rate_milli in rates {
        let base_for_rate =
            build_rate_spec(&req.spec, req.target_node, req.fault_tick, rate_milli)?;

        let mut stale_spec = base_for_rate.clone();
        stale_spec.flags.check_quorum = true;
        stale_spec.flags.read_mode = ReadMode::StaleLocal;
        let stale_sim = run_simulation_opts(&stale_spec, false)?;
        let stale_lin = check_linearizability(&stale_sim.client_ops);
        let (stale_outcome, _, _) =
            classify_target_read_outcome(&stale_sim.client_ops, req.target_node, &stale_lin);

        let mut lease_spec = base_for_rate.clone();
        lease_spec.flags.check_quorum = true;
        lease_spec.flags.read_mode = ReadMode::LeaseRead;
        let lease_sim = run_simulation_opts(&lease_spec, false)?;
        let lease_lin = check_linearizability(&lease_sim.client_ops);
        let (lease_outcome, lease_stale_val, offending_op_id) =
            classify_target_read_outcome(&lease_sim.client_ops, req.target_node, &lease_lin);

        let mut ri_spec = base_for_rate;
        ri_spec.flags.check_quorum = true;
        ri_spec.flags.read_mode = ReadMode::ReadIndex;
        let ri_sim = run_simulation_opts(&ri_spec, false)?;
        let ri_lin = check_linearizability(&ri_sim.client_ops);
        let (ri_outcome, _, _) =
            classify_target_read_outcome(&ri_sim.client_ops, req.target_node, &ri_lin);

        let read_index_latency_ticks = ri_sim
            .client_ops
            .iter()
            .filter(|op| {
                matches!(op.kind, ClientOpKind::Get) && op.status == ClientOpStatus::Completed
            })
            .find_map(|op| op.return_tick.map(|rt| rt.saturating_sub(op.invoke_tick)));

        if lease_lin.status == LinearizabilityStatus::NonLinearizable
            && critical_lease_break_rate_milli.is_none()
        {
            critical_lease_break_rate_milli = Some(rate_milli);
        }
        if ri_lin.status != LinearizabilityStatus::Linearizable {
            read_index_always_linearizable = false;
        }
        if !stale_sim.safety.all_passed()
            || !lease_sim.safety.all_passed()
            || !ri_sim.safety.all_passed()
        {
            all_safety_passed = false;
        }

        points.push(ReadProbePoint {
            rate_milli,
            effective_lease_milli,
            stale_local_status: stale_lin.status,
            stale_local_outcome: stale_outcome,
            lease_read_status: lease_lin.status,
            lease_read_outcome: lease_outcome,
            read_index_status: ri_lin.status,
            read_index_outcome: ri_outcome,
            lease_read_stale_value: lease_stale_val,
            read_index_latency_ticks,
            offending_op_id,
        });
    }

    let probe_sha256 = compute_probe_digest(
        req.target_node,
        req.fault_tick,
        req.spec.flags.clock_drift_bound_milli,
        critical_lease_break_rate_milli,
        read_index_always_linearizable,
        all_safety_passed,
        &points,
    );

    Ok(ReadProbeReport {
        target_node: req.target_node,
        fault_tick: req.fault_tick,
        clock_drift_bound_milli: req.spec.flags.clock_drift_bound_milli,
        critical_lease_break_rate_milli,
        read_index_always_linearizable,
        all_safety_passed,
        points,
        probe_sha256,
    })
}

fn build_rate_spec(
    base: &ScenarioSpec,
    target_node: NodeId,
    fault_tick: u64,
    rate_milli: u32,
) -> Result<ScenarioSpec, String> {
    let mut spec = base.clone();
    spec.events.retain(|ev| {
        !matches!(
            ev.action,
            EventAction::SetClockRate { node, .. } if node == target_node
        )
    });
    if spec.events.len() >= MAX_EVENTS {
        return Err(format!(
            "cannot inject clock-rate fault: events already at cap {MAX_EVENTS}"
        ));
    }
    let insert_pos = spec
        .events
        .iter()
        .position(|ev| ev.at_tick > fault_tick)
        .unwrap_or(spec.events.len());
    spec.events.insert(
        insert_pos,
        ScheduledEvent {
            at_tick: fault_tick,
            action: EventAction::SetClockRate {
                node: target_node,
                rate_milli,
            },
        },
    );
    Ok(spec)
}

fn classify_target_read_outcome(
    ops: &[ClientOpRecord],
    target_node: NodeId,
    lin: &LinearizabilityResult,
) -> (ReadProbeOutcome, Option<i64>, Option<u64>) {
    let offending_id = lin.violation.as_ref().map(|w| w.offending_op_id);
    let target_op = ops
        .iter()
        .find(|op| {
            matches!(op.kind, ClientOpKind::Get)
                && op.target_node == target_node
                && offending_id == Some(op.op_id)
        })
        .or_else(|| {
            ops.iter()
                .rev()
                .find(|op| matches!(op.kind, ClientOpKind::Get) && op.target_node == target_node)
        });

    let Some(op) = target_op else {
        return (ReadProbeOutcome::NoReadObserved, None, offending_id);
    };

    match op.status {
        ClientOpStatus::Completed => {
            let val = match op.output {
                Some(ClientOutput::Value(v)) => v,
                _ => None,
            };
            if lin.status == LinearizabilityStatus::NonLinearizable {
                if offending_id == Some(op.op_id) {
                    (ReadProbeOutcome::ServedStale, val, Some(op.op_id))
                } else {
                    (ReadProbeOutcome::ServedOtherViolation, None, offending_id)
                }
            } else {
                (ReadProbeOutcome::ServedLinearizable, None, None)
            }
        }
        ClientOpStatus::RejectedNotLeader => {
            (ReadProbeOutcome::RejectedNotLeader, None, offending_id)
        }
        ClientOpStatus::ReadAbortedLeaseExpired => {
            (ReadProbeOutcome::AbortedLeaseExpired, None, offending_id)
        }
        ClientOpStatus::ReadAbortedNotLeader => {
            (ReadProbeOutcome::AbortedNotLeader, None, offending_id)
        }
        ClientOpStatus::Pending | ClientOpStatus::UncertainAborted => {
            (ReadProbeOutcome::PendingNeverServed, None, offending_id)
        }
    }
}

fn status_code(s: LinearizabilityStatus) -> u8 {
    match s {
        LinearizabilityStatus::Linearizable => 0,
        LinearizabilityStatus::NonLinearizable => 1,
        LinearizabilityStatus::SearchBudgetExceeded => 2,
    }
}

fn outcome_code(o: ReadProbeOutcome) -> u8 {
    match o {
        ReadProbeOutcome::ServedLinearizable => 0,
        ReadProbeOutcome::ServedStale => 1,
        ReadProbeOutcome::ServedOtherViolation => 2,
        ReadProbeOutcome::RejectedNotLeader => 3,
        ReadProbeOutcome::AbortedLeaseExpired => 4,
        ReadProbeOutcome::AbortedNotLeader => 5,
        ReadProbeOutcome::PendingNeverServed => 6,
        ReadProbeOutcome::NoReadObserved => 7,
    }
}

fn compute_probe_digest(
    target_node: NodeId,
    fault_tick: u64,
    clock_drift_bound_milli: u32,
    critical_break: Option<u32>,
    ri_linearizable: bool,
    all_safety_passed: bool,
    points: &[ReadProbePoint],
) -> String {
    let mut h = Sha256::new();
    h.update_str("raft-read-probe-v1");
    h.update_u8(target_node.0);
    h.update_u64(fault_tick);
    h.update_u64(u64::from(clock_drift_bound_milli));
    match critical_break {
        None => h.update_u8(0),
        Some(r) => {
            h.update_u8(1);
            h.update_u64(u64::from(r));
        }
    }
    h.update_u8(u8::from(ri_linearizable));
    h.update_u8(u8::from(all_safety_passed));
    h.update_u64(u64::try_from(points.len()).unwrap_or(u64::MAX));
    for pt in points {
        h.update_u64(u64::from(pt.rate_milli));
        h.update_u64(pt.effective_lease_milli);
        h.update_u8(status_code(pt.stale_local_status));
        h.update_u8(outcome_code(pt.stale_local_outcome));
        h.update_u8(status_code(pt.lease_read_status));
        h.update_u8(outcome_code(pt.lease_read_outcome));
        h.update_u8(status_code(pt.read_index_status));
        h.update_u8(outcome_code(pt.read_index_outcome));
        match pt.lease_read_stale_value {
            None => h.update_u8(0),
            Some(v) => {
                h.update_u8(1);
                h.update_i64(v);
            }
        }
        match pt.read_index_latency_ticks {
            None => h.update_u8(0),
            Some(lat) => {
                h.update_u8(1);
                h.update_u64(lat);
            }
        }
        match pt.offending_op_id {
            None => h.update_u8(0),
            Some(id) => {
                h.update_u8(1);
                h.update_u64(id);
            }
        }
    }
    h.finalize_hex()
}
