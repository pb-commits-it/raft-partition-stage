//! Exact per-key Wing-Gong / Porcupine register linearizability checker with
//! `UncertainWrite` semantics, bounded memoized DFS, constructive linearization points,
//! and minimal violation witnesses.

use crate::model::{ClientOpKind, ClientOpRecord, ClientOpStatus, ClientOutput};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

/// Maximum DFS state expansions permitted per register key before reporting `SearchBudgetExceeded`.
pub const MAX_MEMO_STATES: usize = 65_536;
/// Maximum active operations per key supported by the 64-bit bitset DFS.
pub const MAX_OPS_PER_KEY: usize = 64;

/// Tri-state linearizability outcome (precedence: `NonLinearizable > SearchBudgetExceeded > Linearizable`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum LinearizabilityStatus {
    Linearizable,
    NonLinearizable,
    SearchBudgetExceeded,
}

/// Constructive linearization point for a single operation in a valid register witness.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct LinearizationPoint {
    pub op_id: u64,
    pub key: String,
    pub lin_seq: u64,
    pub state_after: Option<i64>,
}

/// Minimal causal witness explaining why a history is not linearizable.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ViolationWitness {
    pub key: String,
    pub offending_op_id: u64,
    pub conflicting_op_id: Option<u64>,
    pub expected_values: Vec<Option<i64>>,
    pub observed: Option<ClientOutput>,
    pub explanation: String,
}

/// Complete linearizability check report across all keys in a client history.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct LinearizabilityResult {
    pub status: LinearizabilityStatus,
    pub checked_ops: u32,
    pub keys_checked: u32,
    pub states_explored: u32,
    pub witness: Vec<LinearizationPoint>,
    pub violation: Option<ViolationWitness>,
}

#[derive(Debug, Clone)]
struct KeyOp<'a> {
    rec: &'a ClientOpRecord,
    is_completed: bool,
    invoke_seq: u64,
    return_seq: u64,
}

enum KeyCheckOutcome {
    Linearizable {
        witness: Vec<LinearizationPoint>,
        expansions: usize,
    },
    NonLinearizable {
        expansions: usize,
    },
    BudgetExceeded {
        expansions: usize,
    },
}

/// Verifies exact register linearizability across all keys in `ops` (Herlihy & Wing locality).
pub fn check_linearizability(ops: &[ClientOpRecord]) -> LinearizabilityResult {
    let mut by_key: BTreeMap<&str, Vec<&ClientOpRecord>> = BTreeMap::new();
    for op in ops {
        by_key.entry(op.key.as_str()).or_default().push(op);
    }

    let mut overall_status = LinearizabilityStatus::Linearizable;
    let mut all_witness: Vec<(usize, LinearizationPoint)> = Vec::new();
    let mut first_violation: Option<ViolationWitness> = None;
    let mut total_checked: usize = 0;
    let mut total_expansions: usize = 0;

    for (key, key_recs) in &by_key {
        let active = classify_key_ops(key_recs);
        total_checked += active.len();

        match solve_key_history(&active) {
            KeyCheckOutcome::Linearizable {
                witness,
                expansions,
            } => {
                total_expansions += expansions;
                for (pos, pt) in witness.into_iter().enumerate() {
                    all_witness.push((pos, pt));
                }
            }
            KeyCheckOutcome::BudgetExceeded { expansions } => {
                total_expansions += expansions;
                if overall_status == LinearizabilityStatus::Linearizable {
                    overall_status = LinearizabilityStatus::SearchBudgetExceeded;
                }
            }
            KeyCheckOutcome::NonLinearizable { expansions } => {
                total_expansions += expansions;
                overall_status = LinearizabilityStatus::NonLinearizable;
                if first_violation.is_none() {
                    first_violation = Some(extract_minimal_witness(key, &active));
                }
            }
        }
    }

    // Preserve exact within-key linearization order on equal lin_seq ties.
    all_witness.sort_by_key(|(pos, p)| (p.lin_seq, *pos, p.op_id));
    let merged_witness: Vec<LinearizationPoint> = all_witness.into_iter().map(|(_, p)| p).collect();

    LinearizabilityResult {
        status: overall_status,
        checked_ops: u32::try_from(total_checked).unwrap_or(u32::MAX),
        keys_checked: u32::try_from(by_key.len()).unwrap_or(u32::MAX),
        states_explored: u32::try_from(total_expansions).unwrap_or(u32::MAX),
        witness: if overall_status == LinearizabilityStatus::Linearizable {
            merged_witness
        } else {
            Vec::new()
        },
        violation: first_violation,
    }
}

fn classify_key_ops<'a>(recs: &[&'a ClientOpRecord]) -> Vec<KeyOp<'a>> {
    let mut out = Vec::new();
    for &rec in recs {
        match rec.status {
            ClientOpStatus::Completed => {
                out.push(KeyOp {
                    rec,
                    is_completed: true,
                    invoke_seq: rec.invoke_seq,
                    return_seq: rec.return_seq.unwrap_or(u64::MAX),
                });
            }
            ClientOpStatus::Pending | ClientOpStatus::UncertainAborted => {
                // UncertainWrite: only writes appended to a Raft log may have linearized.
                if rec.appended_to_log
                    && matches!(
                        rec.kind,
                        ClientOpKind::Put { .. } | ClientOpKind::Cas { .. }
                    )
                {
                    out.push(KeyOp {
                        rec,
                        is_completed: false,
                        invoke_seq: rec.invoke_seq,
                        return_seq: u64::MAX,
                    });
                }
            }
            ClientOpStatus::RejectedNotLeader
            | ClientOpStatus::ReadAbortedNotLeader
            | ClientOpStatus::ReadAbortedLeaseExpired => {
                // Excluded from state transitions.
            }
        }
    }
    out.sort_by_key(|k| (k.return_seq, k.invoke_seq, k.rec.op_id));
    out
}

fn step_register(op: &KeyOp<'_>, state: Option<i64>) -> Option<Option<i64>> {
    if op.is_completed {
        match (&op.rec.kind, &op.rec.output) {
            (ClientOpKind::Put { value }, Some(ClientOutput::Ack(v))) if v == value => {
                Some(Some(*value))
            }
            (ClientOpKind::Get, Some(ClientOutput::Value(v))) if *v == state => Some(state),
            (
                ClientOpKind::Cas {
                    expected,
                    new_value,
                },
                Some(ClientOutput::CasOk(ok)),
            ) => {
                if *ok && state == *expected {
                    Some(Some(*new_value))
                } else if !*ok && state != *expected {
                    Some(state)
                } else {
                    None
                }
            }
            _ => None,
        }
    } else {
        // UncertainWrite: only state-mutating transitions need exploration.
        match &op.rec.kind {
            ClientOpKind::Put { value } => Some(Some(*value)),
            ClientOpKind::Cas {
                expected,
                new_value,
            } => {
                if state == *expected {
                    Some(Some(*new_value))
                } else {
                    None
                }
            }
            ClientOpKind::Get => None,
        }
    }
}

fn solve_key_history(ops: &[KeyOp<'_>]) -> KeyCheckOutcome {
    if ops.is_empty() {
        return KeyCheckOutcome::Linearizable {
            witness: Vec::new(),
            expansions: 0,
        };
    }
    if ops.len() > MAX_OPS_PER_KEY {
        return KeyCheckOutcome::BudgetExceeded { expansions: 0 };
    }

    let mut completed_mask: u64 = 0;
    for (i, op) in ops.iter().enumerate() {
        if op.is_completed {
            completed_mask |= 1u64 << i;
        }
    }
    if completed_mask == 0 {
        return KeyCheckOutcome::Linearizable {
            witness: Vec::new(),
            expansions: 0,
        };
    }

    let mut failed_memo: BTreeSet<(u64, Option<i64>)> = BTreeSet::new();
    let mut order: Vec<(usize, Option<i64>)> = Vec::with_capacity(ops.len());
    let mut expansions: usize = 0;
    let mut budget_hit = false;

    let found = dfs_linearize(
        0,
        None,
        completed_mask,
        ops,
        &mut failed_memo,
        &mut order,
        &mut expansions,
        &mut budget_hit,
    );

    if found {
        let mut witness = Vec::with_capacity(order.len());
        let mut prev_seq = 0u64;
        for (idx, state_after) in order {
            let op = &ops[idx];
            let lin_seq = op.invoke_seq.max(prev_seq);
            prev_seq = lin_seq;
            witness.push(LinearizationPoint {
                op_id: op.rec.op_id,
                key: op.rec.key.clone(),
                lin_seq,
                state_after,
            });
        }
        KeyCheckOutcome::Linearizable {
            witness,
            expansions,
        }
    } else if budget_hit {
        KeyCheckOutcome::BudgetExceeded { expansions }
    } else {
        KeyCheckOutcome::NonLinearizable { expansions }
    }
}

#[allow(clippy::too_many_arguments)]
fn dfs_linearize(
    lin_mask: u64,
    state: Option<i64>,
    completed_mask: u64,
    ops: &[KeyOp<'_>],
    failed_memo: &mut BTreeSet<(u64, Option<i64>)>,
    order: &mut Vec<(usize, Option<i64>)>,
    expansions: &mut usize,
    budget_hit: &mut bool,
) -> bool {
    if (lin_mask & completed_mask) == completed_mask {
        return true;
    }
    if failed_memo.contains(&(lin_mask, state)) {
        return false;
    }
    if *expansions >= MAX_MEMO_STATES {
        *budget_hit = true;
        return false;
    }
    *expansions += 1;

    // Earliest return_seq among all remaining unlinearized completed operations.
    let mut min_ret = u64::MAX;
    for (i, op) in ops.iter().enumerate() {
        if op.is_completed && (lin_mask & (1u64 << i)) == 0 {
            min_ret = min_ret.min(op.return_seq);
        }
    }

    for (i, op) in ops.iter().enumerate() {
        if (lin_mask & (1u64 << i)) != 0 {
            continue;
        }
        if op.invoke_seq > min_ret {
            continue;
        }
        if let Some(next_state) = step_register(op, state) {
            order.push((i, next_state));
            if dfs_linearize(
                lin_mask | (1u64 << i),
                next_state,
                completed_mask,
                ops,
                failed_memo,
                order,
                expansions,
                budget_hit,
            ) {
                return true;
            }
            order.pop();
            if *budget_hit {
                return false;
            }
        }
    }

    failed_memo.insert((lin_mask, state));
    false
}

/// Extracts the shortest non-linearizable prefix ordered by `return_seq`, identifying the
/// exact offending operation, reachable expected register values, and conflicting predecessor.
fn extract_minimal_witness(key: &str, active: &[KeyOp<'_>]) -> ViolationWitness {
    let completed: Vec<&KeyOp<'_>> = active.iter().filter(|o| o.is_completed).collect();
    let uncertain: Vec<&KeyOp<'_>> = active.iter().filter(|o| !o.is_completed).collect();

    let build_prefix = |upto_inclusive: usize, cutoff: u64| -> Vec<KeyOp<'_>> {
        let mut prefix: Vec<KeyOp<'_>> = completed[..=upto_inclusive]
            .iter()
            .map(|&o| o.clone())
            .collect();
        // Include concurrent writes invoked at or before `cutoff` that return later as optional
        // uncertain transitions so valid reads observing in-flight writes are never falsely blamed.
        for &later in &completed[(upto_inclusive + 1)..] {
            if later.invoke_seq <= cutoff
                && matches!(
                    later.rec.kind,
                    ClientOpKind::Put { .. } | ClientOpKind::Cas { .. }
                )
            {
                let mut as_uncertain = later.clone();
                as_uncertain.is_completed = false;
                as_uncertain.return_seq = u64::MAX;
                prefix.push(as_uncertain);
            }
        }
        for &u in &uncertain {
            if u.invoke_seq <= cutoff {
                prefix.push(u.clone());
            }
        }
        prefix
    };

    let mut offending_idx = completed.len().saturating_sub(1);
    for (k, op) in completed.iter().enumerate() {
        let cutoff = op.return_seq;
        let prefix = build_prefix(k, cutoff);
        if matches!(
            solve_key_history(&prefix),
            KeyCheckOutcome::NonLinearizable { .. }
        ) {
            offending_idx = k;
            break;
        }
    }

    let offending = completed[offending_idx];
    let mut expected_set: BTreeSet<Option<i64>> = BTreeSet::new();

    // Collect reachable register values after the preceding linearizable prefix (0..offending_idx).
    if offending_idx == 0 {
        expected_set.insert(None);
    } else {
        let prev_prefix = build_prefix(offending_idx - 1, offending.return_seq);
        if let KeyCheckOutcome::Linearizable { witness, .. } = solve_key_history(&prev_prefix) {
            if let Some(last) = witness.last() {
                expected_set.insert(last.state_after);
            } else {
                expected_set.insert(None);
            }
        }
    }

    // Find the latest strictly preceding completed write (`w.return_seq < offending.invoke_seq`).
    let conflicting_write = completed[..offending_idx]
        .iter()
        .filter(|w| {
            w.return_seq < offending.invoke_seq
                && matches!(
                    w.rec.kind,
                    ClientOpKind::Put { .. } | ClientOpKind::Cas { .. }
                )
        })
        .max_by_key(|w| w.return_seq);

    let conflicting_op_id = conflicting_write.map(|w| w.rec.op_id);
    if let Some(cw) = conflicting_write {
        match (&cw.rec.kind, &cw.rec.output) {
            (ClientOpKind::Put { value }, _) => {
                expected_set.insert(Some(*value));
            }
            (ClientOpKind::Cas { new_value, .. }, Some(ClientOutput::CasOk(true))) => {
                expected_set.insert(Some(*new_value));
            }
            _ => {}
        }
    }

    let expected_values: Vec<Option<i64>> = expected_set.into_iter().collect();
    let observed_str = format_output(&offending.rec.output);
    let expected_str: Vec<String> = expected_values
        .iter()
        .map(|v| match v {
            Some(n) => n.to_string(),
            None => "null".to_string(),
        })
        .collect();

    let explanation = if let Some(cw) = conflicting_write {
        format!(
            "Op #{} {}({}) on node {} returned {} at tick {}, violating linearizability after Op #{} completed at tick {} (expected {}).",
            offending.rec.op_id,
            kind_label(&offending.rec.kind),
            key,
            offending.rec.target_node,
            observed_str,
            offending.rec.return_tick.unwrap_or(offending.rec.invoke_tick),
            cw.rec.op_id,
            cw.rec.return_tick.unwrap_or(cw.rec.invoke_tick),
            expected_str.join(" or ")
        )
    } else {
        format!(
            "Op #{} {}({}) on node {} returned {} at tick {}, which cannot be linearized with prior operations (expected {}).",
            offending.rec.op_id,
            kind_label(&offending.rec.kind),
            key,
            offending.rec.target_node,
            observed_str,
            offending.rec.return_tick.unwrap_or(offending.rec.invoke_tick),
            expected_str.join(" or ")
        )
    };

    ViolationWitness {
        key: key.to_string(),
        offending_op_id: offending.rec.op_id,
        conflicting_op_id,
        expected_values,
        observed: offending.rec.output.clone(),
        explanation,
    }
}

fn kind_label(kind: &ClientOpKind) -> &'static str {
    match kind {
        ClientOpKind::Put { .. } => "PUT",
        ClientOpKind::Get => "GET",
        ClientOpKind::Cas { .. } => "CAS",
    }
}

fn format_output(out: &Option<ClientOutput>) -> String {
    match out {
        Some(ClientOutput::Ack(v)) => format!("ACK({v})"),
        Some(ClientOutput::Value(Some(v))) => v.to_string(),
        Some(ClientOutput::Value(None)) => "null".to_string(),
        Some(ClientOutput::CasOk(b)) => b.to_string(),
        None => "none".to_string(),
    }
}
