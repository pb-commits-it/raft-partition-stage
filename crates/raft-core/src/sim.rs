//! Deterministic discrete-event cluster simulator, 5-invariant safety auditor,
//! and canonical cross-target SHA-256 trace hasher.

use crate::model::{
    ClientOpKind, ClientOpRecord, ClientOpStatus, ClientOutput, Command, EventAction, LinkState,
    LogEntry, MsgStatus, NodeId, Role, SafetyAudit, ScenarioSpec, SimMetrics, SimulationResult,
    TickDetail, TickSummary,
};
use crate::network::{NetworkMatrix, SnapshotChunkFaultRule};
use crate::raft::{NodeEffect, OutboundRpc, RaftNode};
use crate::rng::SplitMix64;
use crate::sha256::Sha256;
use std::collections::{BTreeMap, BTreeSet};

/// Tracks all 5 Ongaro Figure 3 safety invariants continuously across every simulation tick,
/// including compaction boundaries and installed snapshots.
struct InvariantTracker {
    audit: SafetyAudit,
    leaders_by_term: BTreeMap<u64, NodeId>,
    leader_logs: BTreeMap<(u64, NodeId), Vec<LogEntry>>,
    leader_snapshot_floor: Vec<((u64, NodeId), u64)>,
    committed_entries: BTreeMap<u64, LogEntry>,
    committed_kv_frontier: u64,
    committed_kv_state: BTreeMap<String, i64>,
    committed_kv_by_index: Vec<BTreeMap<String, i64>>,
    applied_entries: BTreeMap<u64, LogEntry>,
}

impl InvariantTracker {
    fn new() -> Self {
        Self {
            audit: SafetyAudit::new(),
            leaders_by_term: BTreeMap::new(),
            leader_logs: BTreeMap::new(),
            leader_snapshot_floor: Vec::new(),
            committed_entries: BTreeMap::new(),
            committed_kv_frontier: 0,
            committed_kv_state: BTreeMap::new(),
            committed_kv_by_index: vec![BTreeMap::new()],
            applied_entries: BTreeMap::new(),
        }
    }

    fn record_committed_entry(&mut self, tick: u64, entry: &LogEntry) {
        if let Some(existing) = self.committed_entries.get(&entry.index) {
            if existing != entry {
                self.audit.state_machine_safety = false;
                self.audit.violations.push(format!(
                    "tick {tick}: conflicting committed entry at index {}",
                    entry.index
                ));
            }
        } else {
            self.committed_entries.insert(entry.index, entry.clone());
            self.advance_committed_kv();
        }
    }

    fn advance_committed_kv(&mut self) {
        while let Some(entry) = self
            .committed_entries
            .get(&self.committed_kv_frontier.saturating_add(1))
        {
            self.committed_kv_frontier = self.committed_kv_frontier.saturating_add(1);
            match &entry.command {
                Command::NoOp | Command::ConfigJoint { .. } | Command::ConfigFinal { .. } => {}
                Command::Put { key, value, .. } => {
                    self.committed_kv_state.insert(key.clone(), *value);
                }
                Command::Cas {
                    key,
                    expected,
                    new_value,
                    ..
                } => {
                    if self.committed_kv_state.get(key).copied() == *expected {
                        self.committed_kv_state.insert(key.clone(), *new_value);
                    }
                }
            }
            self.committed_kv_by_index
                .push(self.committed_kv_state.clone());
        }
    }

    fn record_applied_entry(&mut self, tick: u64, node_id: NodeId, entry: &LogEntry) {
        if let Some(existing) = self.applied_entries.get(&entry.index) {
            if existing != entry {
                self.audit.state_machine_safety = false;
                self.audit.violations.push(format!(
                    "tick {tick}: node {node_id} applied conflicting entry at index {}",
                    entry.index
                ));
            }
        } else {
            self.applied_entries.insert(entry.index, entry.clone());
        }
    }

    fn verify_snapshot_state(
        &mut self,
        tick: u64,
        node_id: NodeId,
        snapshot_last_index: u64,
        snapshot_last_term: u64,
        snapshot_kv: &BTreeMap<String, i64>,
    ) {
        if snapshot_last_index == 0 {
            return;
        }
        let expected_kv = usize::try_from(snapshot_last_index)
            .ok()
            .and_then(|idx| self.committed_kv_by_index.get(idx));
        match (
            self.committed_entries.get(&snapshot_last_index),
            expected_kv,
        ) {
            (Some(committed), Some(expected_kv)) => {
                if committed.term != snapshot_last_term {
                    self.audit.state_machine_safety = false;
                    self.audit.violations.push(format!(
                        "tick {tick}: node {node_id} snapshot term mismatch at index {snapshot_last_index} (got {snapshot_last_term}, expected {})",
                        committed.term
                    ));
                }
                if snapshot_kv != expected_kv {
                    self.audit.state_machine_safety = false;
                    self.audit.violations.push(format!(
                        "tick {tick}: node {node_id} snapshot KV state mismatch at index {snapshot_last_index}"
                    ));
                }
            }
            _ => {
                self.audit.state_machine_safety = false;
                self.audit.violations.push(format!(
                    "tick {tick}: node {node_id} snapshot at index {snapshot_last_index} missing from committed entry history"
                ));
            }
        }
    }

    fn check_tick(&mut self, tick: u64, nodes: &[RaftNode]) {
        // 1. Election Safety, 2. Leader Append-Only, 4. Leader Completeness, 5. State Machine Safety
        for node in nodes {
            if node.crashed {
                continue;
            }
            // Record any uncompacted committed entries still visible in node.log.
            let first_uncompacted = node.snapshot_last_index.saturating_add(1);
            if node.commit_index >= first_uncompacted {
                for idx in first_uncompacted..=node.commit_index {
                    if let Some(entry) = node.entry_at(idx) {
                        self.record_committed_entry(tick, entry);
                    }
                }
            }

            // Verify snapshot boundary consistency against committed history.
            if node.snapshot_last_index > 0 {
                self.verify_snapshot_state(
                    tick,
                    node.id,
                    node.snapshot_last_index,
                    node.snapshot_last_term,
                    &node.snapshot_kv,
                );
            }

            if node.role == Role::Leader {
                // 1. Election Safety: at most one leader per term
                if let Some(&prev_leader) = self.leaders_by_term.get(&node.current_term) {
                    if prev_leader != node.id {
                        self.audit.election_safety = false;
                        self.audit.violations.push(format!(
                            "tick {tick}: dual leaders {} and {} in term {}",
                            prev_leader, node.id, node.current_term
                        ));
                    }
                } else {
                    self.leaders_by_term.insert(node.current_term, node.id);
                }

                // 2. Leader Append-Only (allowing monotonic committed prefix compaction)
                let key = (node.current_term, node.id);
                if let Some((_, prev_floor)) = self
                    .leader_snapshot_floor
                    .iter_mut()
                    .find(|(k, _)| *k == key)
                {
                    if node.snapshot_last_index < *prev_floor {
                        self.audit.leader_append_only = false;
                        self.audit.violations.push(format!(
                            "tick {tick}: leader {} regressed snapshot floor in term {}",
                            node.id, node.current_term
                        ));
                    }
                    *prev_floor = node.snapshot_last_index;
                } else {
                    self.leader_snapshot_floor
                        .push((key, node.snapshot_last_index));
                }

                let prev_entries = self.leader_logs.entry(key).or_default();
                for prev_entry in prev_entries.iter() {
                    if prev_entry.index > node.snapshot_last_index {
                        let matches = node
                            .entry_at(prev_entry.index)
                            .is_some_and(|e| e == prev_entry);
                        if !matches {
                            self.audit.leader_append_only = false;
                            self.audit.violations.push(format!(
                                "tick {tick}: leader {} modified or truncated entry {} in term {}",
                                node.id, prev_entry.index, node.current_term
                            ));
                            break;
                        }
                    }
                }
                for entry in &node.log {
                    match prev_entries.binary_search_by_key(&entry.index, |e| e.index) {
                        Ok(pos) => {
                            if prev_entries.get(pos).is_some_and(|prev| prev != entry) {
                                self.audit.leader_append_only = false;
                                self.audit.violations.push(format!(
                                    "tick {tick}: leader {} overwrote entry {} in term {}",
                                    node.id, entry.index, node.current_term
                                ));
                            }
                        }
                        Err(pos) => prev_entries.insert(pos, entry.clone()),
                    }
                }

                // 4. Leader Completeness: all committed entries from earlier terms exist in leader's log or verified snapshot prefix
                for (&idx, committed) in &self.committed_entries {
                    if committed.term < node.current_term {
                        let matches = match idx.cmp(&node.snapshot_last_index) {
                            std::cmp::Ordering::Greater => {
                                node.entry_at(idx).is_some_and(|e| e == committed)
                            }
                            std::cmp::Ordering::Equal => node.snapshot_last_term == committed.term,
                            std::cmp::Ordering::Less => {
                                // Snapshot floor itself is audited against committed_entries above.
                                node.snapshot_last_index > 0
                                    && self
                                        .committed_entries
                                        .contains_key(&node.snapshot_last_index)
                            }
                        };
                        if !matches {
                            self.audit.leader_completeness = false;
                            self.audit.violations.push(format!(
                                "tick {tick}: leader {} in term {} missing committed entry index {} (term {})",
                                node.id, node.current_term, idx, committed.term
                            ));
                        }
                    }
                }
            }
        }

        // 3. Log Matching across all pairs of live nodes (compaction-aware)
        for i in 0..nodes.len() {
            if nodes[i].crashed {
                continue;
            }
            for j in (i + 1)..nodes.len() {
                if nodes[j].crashed {
                    continue;
                }
                let a_node = &nodes[i];
                let b_node = &nodes[j];
                let mut mismatch_found = false;

                if a_node.snapshot_last_index > 0 && b_node.snapshot_last_index > 0 {
                    if a_node.snapshot_last_index == b_node.snapshot_last_index
                        && a_node.snapshot_last_term != b_node.snapshot_last_term
                    {
                        mismatch_found = true;
                    }
                } else if a_node.snapshot_last_index > 0 {
                    if let Some(t) = b_node.term_at(a_node.snapshot_last_index) {
                        if t != a_node.snapshot_last_term {
                            mismatch_found = true;
                        }
                    }
                } else if b_node.snapshot_last_index > 0 {
                    if let Some(t) = a_node.term_at(b_node.snapshot_last_index) {
                        if t != b_node.snapshot_last_term {
                            mismatch_found = true;
                        }
                    }
                }

                let start_idx = a_node
                    .snapshot_last_index
                    .max(b_node.snapshot_last_index)
                    .saturating_add(1);
                let end_idx = a_node.last_log_index().min(b_node.last_log_index());
                if start_idx <= end_idx {
                    for idx in start_idx..=end_idx {
                        if let (Some(a), Some(b)) = (a_node.entry_at(idx), b_node.entry_at(idx)) {
                            if a.term == b.term {
                                if mismatch_found || a != b {
                                    self.audit.log_matching = false;
                                    self.audit.violations.push(format!(
                                        "tick {tick}: log matching violated between {} and {} at index {idx}",
                                        a_node.id, b_node.id
                                    ));
                                    break;
                                }
                            } else {
                                mismatch_found = true;
                            }
                        }
                    }
                }
            }
        }
    }
}

/// Executes a complete deterministic Raft cluster simulation for `spec`, capturing all tick summaries & details.
pub fn run_simulation(spec: &ScenarioSpec) -> Result<SimulationResult, String> {
    run_simulation_mode(spec, true, true, None).map(|(r, _)| r)
}

/// Executes a memory-bounded deterministic Raft simulation capturing compact `TickSummary` rows
/// without per-tick `TickDetail` log/KV clones (used by WASM to stay well inside 32 MiB linear memory).
pub fn run_simulation_compact(spec: &ScenarioSpec) -> Result<SimulationResult, String> {
    run_simulation_mode(spec, true, false, None).map(|(r, _)| r)
}

/// Executes a deterministic Raft simulation; when `capture_details` is `false` (used by counterfactual
/// sweeps), skips per-tick summary & detail allocations while computing identical protocol behavior,
/// metrics, safety invariants, and client history.
pub fn run_simulation_opts(
    spec: &ScenarioSpec,
    capture_details: bool,
) -> Result<SimulationResult, String> {
    run_simulation_mode(spec, capture_details, capture_details, None).map(|(r, _)| r)
}

/// Deterministically replays `spec` up to `target_tick` and returns only that single `TickDetail`
/// with O(1) snapshot memory (zero historical log/KV cloning).
pub fn run_simulation_detail_at(
    spec: &ScenarioSpec,
    target_tick: u64,
) -> Result<TickDetail, String> {
    spec.validate()?;
    if target_tick > spec.max_ticks {
        return Err(format!(
            "tick {target_tick} exceeds max_ticks {}",
            spec.max_ticks
        ));
    }
    let (_, detail) = run_simulation_mode(spec, false, false, Some(target_tick))?;
    detail.ok_or_else(|| "target tick detail missing".to_string())
}

fn run_simulation_mode(
    spec: &ScenarioSpec,
    capture_summaries: bool,
    capture_details: bool,
    stop_at_detail_tick: Option<u64>,
) -> Result<(SimulationResult, Option<TickDetail>), String> {
    spec.validate()?;

    let mut rng = SplitMix64::new(spec.seed);
    let mut net = NetworkMatrix::new(spec.node_count);
    let mut nodes: Vec<RaftNode> = (0..spec.node_count)
        .map(|i| {
            RaftNode::new(
                NodeId(i),
                spec.node_count,
                &spec.initial_voters,
                &spec.flags,
                &mut rng,
            )
        })
        .collect();

    // Index scheduled events by tick while preserving their declared order within each tick.
    let mut events_by_tick: BTreeMap<u64, Vec<&EventAction>> = BTreeMap::new();
    for ev in &spec.events {
        events_by_tick
            .entry(ev.at_tick)
            .or_default()
            .push(&ev.action);
    }

    let mut tracker = InvariantTracker::new();
    let sum_cap = if capture_summaries {
        usize::try_from(spec.max_ticks + 1).unwrap_or(1)
    } else {
        0
    };
    let det_cap = if capture_details {
        usize::try_from(spec.max_ticks + 1).unwrap_or(1)
    } else {
        0
    };
    let mut tick_summaries = Vec::with_capacity(sum_cap);
    let mut tick_details = Vec::with_capacity(det_cap);
    let mut max_term_seen: u64 = 0;
    let mut single_detail: Option<TickDetail> = None;
    let last_tick = stop_at_detail_tick.unwrap_or(spec.max_ticks);
    let mut client_ops: Vec<ClientOpRecord> = Vec::new();
    let mut next_op_id: u64 = 1;
    let mut next_event_seq: u64 = 1;

    let mut leader_elections: u32 = 0;
    let mut leader_disruptions: u32 = 0;
    let mut snapshots_taken: u32 = 0;
    let mut snapshots_installed: u32 = 0;
    let mut timeout_now_transfers: u32 = 0;
    let mut joint_config_transitions: u32 = 0;
    let mut config_rollbacks: u32 = 0;
    let mut election_attempts: Vec<(NodeId, u64, bool)> = Vec::new();
    let mut candidates_mask_by_term: Vec<(u64, u8)> = Vec::new();
    let mut won_terms: BTreeSet<(NodeId, u64)> = BTreeSet::new();

    for tick in 0..=last_tick {
        let mut outbox: Vec<OutboundRpc> = Vec::new();
        let mut effects: Vec<NodeEffect> = Vec::new();

        // 1. Apply scheduled external events at this tick.
        if let Some(actions) = events_by_tick.get(&tick) {
            for action in actions {
                match action {
                    EventAction::SetLink {
                        from,
                        to,
                        up,
                        drop_heartbeats_only,
                        delay_ticks,
                        jitter_ticks,
                        drop_rate_pct,
                    } => {
                        net.set_link(
                            *from,
                            *to,
                            LinkState {
                                up: *up,
                                drop_heartbeats_only: *drop_heartbeats_only,
                                delay_ticks: *delay_ticks,
                                jitter_ticks: *jitter_ticks,
                                drop_rate_pct: *drop_rate_pct,
                            },
                        );
                    }
                    EventAction::SetClockRate { node, rate_milli } => {
                        if let Some(n) = nodes.get_mut(usize::from(node.0)) {
                            n.clock_rate_milli = *rate_milli;
                        }
                    }
                    EventAction::CrashNode { node } => {
                        if let Some(n) = nodes.get_mut(usize::from(node.0)) {
                            n.crash(&mut effects);
                        }
                    }
                    EventAction::RestartNode { node } => {
                        if let Some(n) = nodes.get_mut(usize::from(node.0)) {
                            n.restart(&spec.flags, &mut rng);
                        }
                    }
                    EventAction::DropInFlightMsg { msg_id } => {
                        net.drop_message(*msg_id);
                    }
                    EventAction::TriggerSnapshot { node } => {
                        if let Some(n) = nodes.get_mut(usize::from(node.0)) {
                            let _ = n.compact_to_applied(&mut effects);
                        }
                    }
                    EventAction::SetSnapshotChunkFault {
                        from,
                        to,
                        drop_chunk,
                        reorder_delay_ticks,
                        duplicate_chunk,
                    } => {
                        net.set_snapshot_chunk_fault(
                            *from,
                            *to,
                            SnapshotChunkFaultRule {
                                drop_chunk: *drop_chunk,
                                reorder_delay_ticks: *reorder_delay_ticks,
                                duplicate_chunk: *duplicate_chunk,
                            },
                        );
                    }
                    EventAction::StartConfigChange { new_voters } => {
                        if let Some(leader) = pick_active_leader(&mut nodes) {
                            let _ = leader.handle_start_config_change(
                                new_voters,
                                &spec.flags,
                                &mut rng,
                                &mut outbox,
                                &mut effects,
                            );
                        }
                    }
                    EventAction::TransferLeadership { target } => {
                        if let Some(leader) = pick_active_leader(&mut nodes) {
                            let _ = leader.handle_transfer_leadership(
                                *target,
                                &spec.flags,
                                &mut outbox,
                                &mut effects,
                            );
                        }
                    }
                    EventAction::ClientPut { target, key, value } => {
                        let op_id = next_op_id;
                        next_op_id += 1;
                        let invoke_seq = next_event_seq;
                        next_event_seq += 1;
                        let resolved = resolve_client_target(&nodes, *target);
                        let appended = nodes.get_mut(usize::from(resolved.0)).is_some_and(|n| {
                            n.handle_client_write(
                                op_id,
                                Command::Put {
                                    key: key.clone(),
                                    value: *value,
                                    client_op_id: op_id,
                                },
                                &spec.flags,
                                &mut rng,
                                &mut outbox,
                                &mut effects,
                            )
                        });
                        let (status, return_tick, return_seq) = if appended {
                            (ClientOpStatus::Pending, None, None)
                        } else {
                            let seq = next_event_seq;
                            next_event_seq += 1;
                            (ClientOpStatus::RejectedNotLeader, Some(tick), Some(seq))
                        };
                        client_ops.push(ClientOpRecord {
                            op_id,
                            key: key.clone(),
                            kind: ClientOpKind::Put { value: *value },
                            target_node: resolved,
                            invoke_tick: tick,
                            invoke_seq,
                            return_tick,
                            return_seq,
                            status,
                            output: None,
                            appended_to_log: appended,
                            committed_index: None,
                        });
                    }
                    EventAction::ClientCas {
                        target,
                        key,
                        expected,
                        new_value,
                    } => {
                        let op_id = next_op_id;
                        next_op_id += 1;
                        let invoke_seq = next_event_seq;
                        next_event_seq += 1;
                        let resolved = resolve_client_target(&nodes, *target);
                        let appended = nodes.get_mut(usize::from(resolved.0)).is_some_and(|n| {
                            n.handle_client_write(
                                op_id,
                                Command::Cas {
                                    key: key.clone(),
                                    expected: *expected,
                                    new_value: *new_value,
                                    client_op_id: op_id,
                                },
                                &spec.flags,
                                &mut rng,
                                &mut outbox,
                                &mut effects,
                            )
                        });
                        let (status, return_tick, return_seq) = if appended {
                            (ClientOpStatus::Pending, None, None)
                        } else {
                            let seq = next_event_seq;
                            next_event_seq += 1;
                            (ClientOpStatus::RejectedNotLeader, Some(tick), Some(seq))
                        };
                        client_ops.push(ClientOpRecord {
                            op_id,
                            key: key.clone(),
                            kind: ClientOpKind::Cas {
                                expected: *expected,
                                new_value: *new_value,
                            },
                            target_node: resolved,
                            invoke_tick: tick,
                            invoke_seq,
                            return_tick,
                            return_seq,
                            status,
                            output: None,
                            appended_to_log: appended,
                            committed_index: None,
                        });
                    }
                    EventAction::ClientGet { target, key } => {
                        let op_id = next_op_id;
                        next_op_id += 1;
                        let invoke_seq = next_event_seq;
                        next_event_seq += 1;
                        let resolved = resolve_client_target(&nodes, *target);
                        client_ops.push(ClientOpRecord {
                            op_id,
                            key: key.clone(),
                            kind: ClientOpKind::Get,
                            target_node: resolved,
                            invoke_tick: tick,
                            invoke_seq,
                            return_tick: None,
                            return_seq: None,
                            status: ClientOpStatus::Pending,
                            output: None,
                            appended_to_log: false,
                            committed_index: None,
                        });
                        let accepted = nodes.get_mut(usize::from(resolved.0)).is_some_and(|n| {
                            n.handle_client_read(
                                op_id,
                                key.clone(),
                                &spec.flags,
                                &mut outbox,
                                &mut effects,
                            )
                        });
                        if !accepted {
                            let seq = next_event_seq;
                            next_event_seq += 1;
                            if let Some(rec) = client_ops.iter_mut().find(|r| r.op_id == op_id) {
                                rec.status = ClientOpStatus::RejectedNotLeader;
                                rec.return_tick = Some(tick);
                                rec.return_seq = Some(seq);
                            }
                        }
                    }
                }
            }
        }

        // 2. Deliver RPCs scheduled for this tick in deterministic (deliver_tick, msg_id) order.
        let deliveries = net.drain_deliveries(tick);
        for msg in deliveries {
            if let Some(node) = nodes.get_mut(usize::from(msg.to.0)) {
                if node.crashed {
                    net.mark_trace_status(msg.msg_id, MsgStatus::DroppedNodeCrashed);
                } else {
                    net.mark_trace_status(msg.msg_id, MsgStatus::Delivered);
                    node.handle_rpc(
                        msg.from,
                        msg.payload,
                        &spec.flags,
                        &mut rng,
                        &mut outbox,
                        &mut effects,
                    );
                }
            }
        }

        // 3. Advance per-node monotonic clocks and timers.
        for node in &mut nodes {
            node.tick(&spec.flags, &mut rng, &mut outbox, &mut effects);
        }

        // 4. Dispatch all newly emitted outbound RPCs into the network matrix.
        for rpc in outbox {
            net.send(rpc.from, rpc.to, tick, rpc.payload, &mut rng);
        }

        // 5. Apply recorded node effects to client history & metrics.
        for eff in effects {
            match eff {
                NodeEffect::LeaderElected { node, term } => {
                    leader_elections = leader_elections.saturating_add(1);
                    won_terms.insert((node, term));
                }
                NodeEffect::ElectionTermStarted { node, term } => {
                    election_attempts.push((node, term, leader_elections > 0 || term > 1));
                    let bit = 1u8.checked_shl(u32::from(node.0)).unwrap_or(0);
                    if let Some((_, mask)) =
                        candidates_mask_by_term.iter_mut().find(|(t, _)| *t == term)
                    {
                        *mask |= bit;
                    } else {
                        candidates_mask_by_term.push((term, bit));
                    }
                }
                NodeEffect::LeaderDisruptedByRequestVote { .. } => {
                    leader_disruptions = leader_disruptions.saturating_add(1);
                }
                NodeEffect::ClientWriteCompleted {
                    op_id,
                    committed_index,
                    value,
                    cas_ok,
                } => {
                    if let Some(rec) = client_ops.iter_mut().find(|r| r.op_id == op_id) {
                        if rec.status == ClientOpStatus::Pending {
                            let seq = next_event_seq;
                            next_event_seq += 1;
                            rec.status = ClientOpStatus::Completed;
                            rec.return_tick = Some(tick);
                            rec.return_seq = Some(seq);
                            rec.committed_index = Some(committed_index);
                            rec.output = if let Some(v) = value {
                                Some(ClientOutput::Ack(v))
                            } else {
                                cas_ok.map(ClientOutput::CasOk)
                            };
                        }
                    }
                }
                NodeEffect::ClientWriteUncertainAborted { op_id } => {
                    if let Some(rec) = client_ops.iter_mut().find(|r| r.op_id == op_id) {
                        if rec.status == ClientOpStatus::Pending {
                            let seq = next_event_seq;
                            next_event_seq += 1;
                            rec.status = ClientOpStatus::UncertainAborted;
                            rec.return_tick = Some(tick);
                            rec.return_seq = Some(seq);
                        }
                    }
                }
                NodeEffect::ClientReadCompleted { op_id, value } => {
                    if let Some(rec) = client_ops.iter_mut().find(|r| r.op_id == op_id) {
                        if rec.status == ClientOpStatus::Pending {
                            let seq = next_event_seq;
                            next_event_seq += 1;
                            rec.status = ClientOpStatus::Completed;
                            rec.return_tick = Some(tick);
                            rec.return_seq = Some(seq);
                            rec.output = Some(ClientOutput::Value(value));
                        }
                    }
                }
                NodeEffect::ClientReadAbortedNotLeader { op_id } => {
                    if let Some(rec) = client_ops.iter_mut().find(|r| r.op_id == op_id) {
                        if rec.status == ClientOpStatus::Pending {
                            let seq = next_event_seq;
                            next_event_seq += 1;
                            rec.status = ClientOpStatus::ReadAbortedNotLeader;
                            rec.return_tick = Some(tick);
                            rec.return_seq = Some(seq);
                        }
                    }
                }
                NodeEffect::ClientReadAbortedLeaseExpired { op_id } => {
                    if let Some(rec) = client_ops.iter_mut().find(|r| r.op_id == op_id) {
                        if rec.status == ClientOpStatus::Pending {
                            let seq = next_event_seq;
                            next_event_seq += 1;
                            rec.status = ClientOpStatus::ReadAbortedLeaseExpired;
                            rec.return_tick = Some(tick);
                            rec.return_seq = Some(seq);
                        }
                    }
                }
                NodeEffect::EntriesCommitted { entries, .. } => {
                    if stop_at_detail_tick.is_none() {
                        for entry in &entries {
                            tracker.record_committed_entry(tick, entry);
                        }
                    }
                }
                NodeEffect::EntryApplied { node, entry } => {
                    if stop_at_detail_tick.is_none() {
                        tracker.record_applied_entry(tick, node, &entry);
                    }
                }
                NodeEffect::SnapshotTaken {
                    node,
                    last_included_index,
                    last_included_term,
                    snapshot_kv,
                } => {
                    snapshots_taken = snapshots_taken.saturating_add(1);
                    if stop_at_detail_tick.is_none() {
                        tracker.verify_snapshot_state(
                            tick,
                            node,
                            last_included_index,
                            last_included_term,
                            &snapshot_kv,
                        );
                    }
                }
                NodeEffect::SnapshotInstalled {
                    node,
                    last_included_index,
                    last_included_term,
                    snapshot_kv,
                } => {
                    snapshots_installed = snapshots_installed.saturating_add(1);
                    if stop_at_detail_tick.is_none() {
                        tracker.verify_snapshot_state(
                            tick,
                            node,
                            last_included_index,
                            last_included_term,
                            &snapshot_kv,
                        );
                    }
                }
                NodeEffect::TimeoutNowSent { .. } => {
                    timeout_now_transfers = timeout_now_transfers.saturating_add(1);
                }
                NodeEffect::JointConfigEntered { .. } => {
                    joint_config_transitions = joint_config_transitions.saturating_add(1);
                }
                NodeEffect::ConfigRolledBack { .. } => {
                    config_rollbacks = config_rollbacks.saturating_add(1);
                }
            }
        }

        // 6. Run continuous 5-invariant safety audit (skipped during single-tick on-demand replay).
        if stop_at_detail_tick.is_none() {
            tracker.check_tick(tick, &nodes);
        }

        // 7. Capture compact TickSummary and/or TickDetail.
        let max_term_now = nodes.iter().map(|n| n.current_term).max().unwrap_or(0);
        max_term_seen = max_term_seen.max(max_term_now);
        if capture_summaries {
            let active_leaders: Vec<NodeId> = nodes
                .iter()
                .filter(|n| !n.crashed && n.role == Role::Leader)
                .map(|n| n.id)
                .collect();
            tick_summaries.push(TickSummary {
                tick,
                max_term: max_term_now,
                active_leaders,
                nodes: nodes.iter().map(RaftNode::summary).collect(),
            });
        }
        if capture_details {
            tick_details.push(TickDetail {
                tick,
                nodes: nodes.iter().map(RaftNode::detail).collect(),
                links: net.snapshot_cells(),
                in_flight_msg_ids: net.in_flight_ids(),
            });
        } else if stop_at_detail_tick == Some(tick) {
            single_detail = Some(TickDetail {
                tick,
                nodes: nodes.iter().map(RaftNode::detail).collect(),
                links: net.snapshot_cells(),
                in_flight_msg_ids: net.in_flight_ids(),
            });
        }
    }

    let messages = net.into_history();
    let max_term = max_term_seen;
    let committed_entries = nodes.iter().map(|n| n.commit_index).max().unwrap_or(0);

    let spurious_term_bumps = u32::try_from(
        election_attempts
            .iter()
            .filter(|(node, term, post_boot)| *post_boot && !won_terms.contains(&(*node, *term)))
            .count(),
    )
    .unwrap_or(u32::MAX);

    let split_vote_rounds = u32::try_from(
        candidates_mask_by_term
            .iter()
            .filter(|(term, mask)| {
                mask.count_ones() >= 2 && !won_terms.iter().any(|(_, wt)| wt == term)
            })
            .count(),
    )
    .unwrap_or(u32::MAX);

    let mut delivered_messages = 0u64;
    let mut dropped_by_link = 0u64;
    let mut dropped_by_heartbeat_filter = 0u64;
    let mut dropped_by_loss_rate = 0u64;
    let mut dropped_by_user = 0u64;
    let mut dropped_node_crashed = 0u64;
    let mut snapshot_chunks_sent = 0u64;
    let mut snapshot_chunks_dropped = 0u64;
    let mut snapshot_chunks_reordered = 0u64;
    let mut snapshot_chunks_duplicated = 0u64;
    for m in &messages {
        if m.kind == "InstallSnapshot" {
            snapshot_chunks_sent += 1;
        }
        if m.reordered {
            snapshot_chunks_reordered += 1;
        }
        if m.duplicated {
            snapshot_chunks_duplicated += 1;
        }
        match m.status {
            MsgStatus::Delivered => delivered_messages += 1,
            MsgStatus::DroppedByLink => dropped_by_link += 1,
            MsgStatus::DroppedByHeartbeatFilter => dropped_by_heartbeat_filter += 1,
            MsgStatus::DroppedByLossRate => dropped_by_loss_rate += 1,
            MsgStatus::DroppedByUser => dropped_by_user += 1,
            MsgStatus::DroppedNodeCrashed => dropped_node_crashed += 1,
            MsgStatus::DroppedByChunkFault => snapshot_chunks_dropped += 1,
            MsgStatus::InFlight => {}
        }
    }

    let metrics = SimMetrics {
        max_term,
        leader_elections,
        leader_disruptions,
        spurious_term_bumps,
        committed_entries,
        total_messages: u64::try_from(messages.len()).unwrap_or(u64::MAX),
        delivered_messages,
        dropped_by_link,
        dropped_by_heartbeat_filter,
        dropped_by_loss_rate,
        dropped_by_user,
        dropped_node_crashed,
        snapshots_taken,
        snapshots_installed,
        snapshot_chunks_sent,
        snapshot_chunks_dropped,
        snapshot_chunks_reordered,
        snapshot_chunks_duplicated,
        split_vote_rounds,
        timeout_now_transfers,
        joint_config_transitions,
        config_rollbacks,
    };

    let trace_sha256 =
        compute_canonical_trace_hash(spec, &metrics, &tracker.audit, &tick_summaries, &client_ops);

    Ok((
        SimulationResult {
            spec: spec.clone(),
            trace_sha256,
            metrics,
            safety: tracker.audit,
            tick_summaries,
            tick_details,
            messages,
            client_ops,
        },
        single_detail,
    ))
}

fn pick_active_leader(nodes: &mut [RaftNode]) -> Option<&mut RaftNode> {
    let best_idx = nodes
        .iter()
        .enumerate()
        .filter(|(_, n)| !n.crashed && n.role == Role::Leader)
        .max_by_key(|(_, n)| (n.current_term, n.commit_index))
        .map(|(idx, _)| idx)?;
    nodes.get_mut(best_idx)
}

fn resolve_client_target(nodes: &[RaftNode], explicit: Option<NodeId>) -> NodeId {
    if let Some(id) = explicit {
        return id;
    }
    nodes
        .iter()
        .filter(|n| !n.crashed && n.role == Role::Leader)
        .max_by_key(|n| (n.current_term, n.commit_index))
        .map_or(NodeId(0), |n| n.id)
}

fn compute_canonical_trace_hash(
    spec: &ScenarioSpec,
    metrics: &SimMetrics,
    safety: &SafetyAudit,
    ticks: &[TickSummary],
    client_ops: &[ClientOpRecord],
) -> String {
    let mut h = Sha256::new();
    h.update_str("raft-partition-stage-v1");
    h.update_u8(spec.node_count);
    h.update_u64(spec.seed);
    h.update_u64(spec.max_ticks);
    h.update_u8(u8::from(spec.flags.pre_vote));
    h.update_u8(u8::from(spec.flags.check_quorum));
    h.update_u8(match spec.flags.read_mode {
        crate::model::ReadMode::StaleLocal => 0,
        crate::model::ReadMode::LeaseRead => 1,
        crate::model::ReadMode::ReadIndex => 2,
    });
    h.update_u64(metrics.max_term);
    h.update_u64(u64::from(metrics.leader_elections));
    h.update_u64(u64::from(metrics.leader_disruptions));
    h.update_u64(u64::from(metrics.spurious_term_bumps));
    h.update_u64(metrics.committed_entries);
    h.update_u64(metrics.total_messages);
    h.update_u8(u8::from(safety.all_passed()));

    for t in ticks {
        h.update_u64(t.tick);
        h.update_u64(t.max_term);
        for n in &t.nodes {
            h.update_u8(n.id.0);
            h.update_u8(match n.role {
                Role::Follower => 0,
                Role::PreCandidate => 1,
                Role::Candidate => 2,
                Role::Leader => 3,
            });
            h.update_u64(n.current_term);
            h.update_u64(n.commit_index);
            h.update_u64(n.last_applied);
            h.update_u64(n.log_len);
            h.update_u8(u8::from(n.crashed));
        }
    }

    for op in client_ops {
        h.update_u64(op.op_id);
        h.update_str(&op.key);
        h.update_u8(op.target_node.0);
        h.update_u64(op.invoke_seq);
        h.update_u64(op.return_seq.unwrap_or(0));
        h.update_u8(match op.status {
            ClientOpStatus::Pending => 0,
            ClientOpStatus::Completed => 1,
            ClientOpStatus::UncertainAborted => 2,
            ClientOpStatus::RejectedNotLeader => 3,
            ClientOpStatus::ReadAbortedNotLeader => 4,
            ClientOpStatus::ReadAbortedLeaseExpired => 5,
        });
        match &op.output {
            None => h.update_u8(0),
            Some(ClientOutput::Ack(v)) => {
                h.update_u8(1);
                h.update_i64(*v);
            }
            Some(ClientOutput::Value(None)) => h.update_u8(2),
            Some(ClientOutput::Value(Some(v))) => {
                h.update_u8(3);
                h.update_i64(*v);
            }
            Some(ClientOutput::CasOk(b)) => {
                h.update_u8(4);
                h.update_u8(u8::from(*b));
            }
        }
    }

    if spec.uses_v2_features() {
        h.update_str("v2");
        h.update_u64(spec.flags.snapshot_threshold);
        h.update_u64(spec.flags.snapshot_chunk_entries);
        h.update_u8(u8::from(spec.flags.require_learner_catchup));
        h.update_u8(u8::from(spec.flags.transfer_leadership_on_stepdown));
        if spec.flags.clock_drift_bound_milli != 1_000 {
            h.update_u64(u64::from(spec.flags.clock_drift_bound_milli));
        }
        h.update_u64(u64::from(metrics.snapshots_taken));
        h.update_u64(u64::from(metrics.snapshots_installed));
        h.update_u64(metrics.snapshot_chunks_sent);
        h.update_u64(metrics.snapshot_chunks_dropped);
        h.update_u64(metrics.snapshot_chunks_reordered);
        h.update_u64(metrics.snapshot_chunks_duplicated);
        h.update_u64(u64::from(metrics.split_vote_rounds));
        h.update_u64(u64::from(metrics.timeout_now_transfers));
        h.update_u64(u64::from(metrics.joint_config_transitions));
        h.update_u64(u64::from(metrics.config_rollbacks));
        for t in ticks {
            for n in &t.nodes {
                h.update_u64(n.snapshot_last_index);
                h.update_u64(n.snapshot_last_term);
            }
        }
    }

    h.finalize_hex()
}
