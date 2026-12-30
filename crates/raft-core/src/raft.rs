//! Ongaro Raft consensus node state machine (`PreVote`, `CheckQuorum`, `ReadIndex`,
//! `LeaseRead`, Joint Consensus `C_old -> C_{old,new} -> C_new`, Figure 8 commit rule,
//! and crash/restart persistence).

use crate::model::{
    ClusterConfig, Command, LogEntry, NodeDetail, NodeId, NodeSummary, RaftFlags, ReadMode, Role,
    RpcPayload, MAX_LOGICAL_LOG_INDEX, MAX_LOG_LEN, MAX_SNAPSHOT_CHUNKS,
};
use crate::rng::SplitMix64;
use crate::sha256::Sha256;
use std::collections::{BTreeMap, BTreeSet};

fn full_mask(total_chunks: u32) -> u64 {
    if total_chunks == 0 {
        0
    } else if total_chunks >= 64 {
        u64::MAX
    } else {
        (1u64 << total_chunks) - 1
    }
}

/// Computes a deterministic canonical SHA-256 digest over a snapshot boundary, KV map, and config.
pub fn canonical_snapshot_digest(
    last_included_index: u64,
    last_included_term: u64,
    kv: &BTreeMap<String, i64>,
    config: &ClusterConfig,
) -> String {
    let mut h = Sha256::new();
    h.update_str("raft-snapshot-v1");
    h.update_u64(last_included_index);
    h.update_u64(last_included_term);
    h.update_u64(u64::try_from(kv.len()).unwrap_or(u64::MAX));
    for (k, &v) in kv {
        h.update_str(k);
        h.update_i64(v);
    }
    h.update_u64(u64::try_from(config.c_old.len()).unwrap_or(u64::MAX));
    for &id in &config.c_old {
        h.update_u8(id.0);
    }
    match &config.c_new {
        None => h.update_u8(0),
        Some(new_set) => {
            h.update_u8(1);
            h.update_u64(u64::try_from(new_set.len()).unwrap_or(u64::MAX));
            for &id in new_set {
                h.update_u8(id.0);
            }
        }
    }
    h.update_u64(u64::try_from(config.learners.len()).unwrap_or(u64::MAX));
    for &id in &config.learners {
        h.update_u8(id.0);
    }
    h.finalize_hex()
}

/// Outbound RPC emitted by a Raft node for dispatch through `NetworkMatrix`.
#[derive(Debug, Clone)]
pub struct OutboundRpc {
    pub from: NodeId,
    pub to: NodeId,
    pub payload: RpcPayload,
}

/// Side effects returned by node transitions for client-history and metric accounting.
#[derive(Debug, Clone)]
pub enum NodeEffect {
    LeaderElected {
        node: NodeId,
        term: u64,
    },
    ElectionTermStarted {
        node: NodeId,
        term: u64,
    },
    LeaderDisruptedByRequestVote {
        leader: NodeId,
        challenger: NodeId,
        old_term: u64,
        new_term: u64,
    },
    ClientWriteCompleted {
        op_id: u64,
        committed_index: u64,
        value: Option<i64>,
        cas_ok: Option<bool>,
    },
    ClientWriteUncertainAborted {
        op_id: u64,
    },
    ClientReadCompleted {
        op_id: u64,
        value: Option<i64>,
    },
    ClientReadAbortedNotLeader {
        op_id: u64,
    },
    ClientReadAbortedLeaseExpired {
        op_id: u64,
    },
    EntriesCommitted {
        node: NodeId,
        entries: Vec<LogEntry>,
    },
    EntryApplied {
        node: NodeId,
        entry: LogEntry,
    },
    SnapshotTaken {
        node: NodeId,
        last_included_index: u64,
        last_included_term: u64,
        snapshot_kv: BTreeMap<String, i64>,
    },
    SnapshotInstalled {
        node: NodeId,
        last_included_index: u64,
        last_included_term: u64,
        snapshot_kv: BTreeMap<String, i64>,
    },
    TimeoutNowSent {
        from: NodeId,
        to: NodeId,
        term: u64,
    },
    JointConfigEntered {
        node: NodeId,
        index: u64,
    },
    ConfigRolledBack {
        node: NodeId,
        index: u64,
    },
}

/// Leader-side tracking for an active chunked `InstallSnapshot` transfer to a single peer.
#[derive(Debug, Clone)]
struct SnapshotTransferState {
    last_included_index: u64,
    last_included_term: u64,
    total_chunks: u32,
    acked_mask: u64,
}

/// Follower-side volatile staging buffer for incoming `InstallSnapshot` chunks.
#[derive(Debug, Clone)]
struct IncomingSnapshot {
    last_included_index: u64,
    last_included_term: u64,
    total_chunks: u32,
    snapshot_config: ClusterConfig,
    snapshot_digest: String,
    chunks: Vec<(u32, Vec<(String, i64)>)>,
    received_mask: u64,
}

impl IncomingSnapshot {
    fn next_expected_offset(&self) -> u32 {
        for idx in 0..self.total_chunks {
            let bit = 1u64.checked_shl(idx).unwrap_or(0);
            if (self.received_mask & bit) == 0 {
                return idx;
            }
        }
        self.total_chunks
    }
}

/// Queued `ReadIndex` client request awaiting quorum confirmation and `last_applied >= read_index`.
#[derive(Debug, Clone)]
struct PendingRead {
    op_id: u64,
    key: String,
    read_index: u64,
    read_ctx: u64,
}

/// Complete per-node Raft state machine.
#[derive(Debug, Clone)]
pub struct RaftNode {
    pub id: NodeId,
    total_nodes: u8,

    // Persistent state (survives CrashNode / RestartNode)
    pub current_term: u64,
    pub voted_for: Option<NodeId>,
    pub log: Vec<LogEntry>,
    pub snapshot_last_index: u64,
    pub snapshot_last_term: u64,
    pub snapshot_kv: BTreeMap<String, i64>,
    pub snapshot_config: ClusterConfig,
    snapshot_last_config_index: u64,

    // Volatile state (reset on CrashNode / RestartNode)
    pub role: Role,
    pub leader_id: Option<NodeId>,
    pub commit_index: u64,
    pub last_applied: u64,
    pub kv_store: BTreeMap<String, i64>,
    pub config: ClusterConfig,
    pub crashed: bool,

    // Unified monotonic local clock (milli-ticks; default +1000 per global tick)
    pub clock_rate_milli: u32,
    pub local_clock_milli: u64,
    pub last_leader_contact_milli: Option<u64>,
    election_start_milli: u64,
    election_deadline_milli: u64,
    next_heartbeat_milli: u64,
    check_quorum_last_milli: u64,

    // Election vote tracking
    pre_votes: BTreeSet<NodeId>,
    votes_received: BTreeSet<NodeId>,

    // Leader volatile state
    next_index: BTreeMap<NodeId, u64>,
    match_index: BTreeMap<NodeId, u64>,
    peer_last_ack_milli: BTreeMap<NodeId, u64>,
    peer_acked_send_milli: BTreeMap<NodeId, u64>,
    pub lease_until_local: u64,
    current_term_first_index: u64,
    next_read_ctx: u64,
    acked_read_ctx: BTreeMap<NodeId, u64>,
    pending_reads: Vec<PendingRead>,
    pending_writes: BTreeMap<u64, u64>, // log_index -> client_op_id
    snapshot_transfers: Vec<(NodeId, SnapshotTransferState)>,
    incoming_snapshot: Option<IncomingSnapshot>,
    lease_revoked_for_term: bool,
    transfer_target: Option<NodeId>,
    transfer_started_milli: u64,
    transfer_timeout_now_sent: bool,
    pending_reconfig: Option<(Vec<NodeId>, u64)>,
}

impl RaftNode {
    /// Creates a new Raft node initialized as `Follower` in term `0`.
    pub fn new(
        id: NodeId,
        total_nodes: u8,
        initial_voters: &[NodeId],
        flags: &RaftFlags,
        rng: &mut SplitMix64,
    ) -> Self {
        let config = ClusterConfig::simple(initial_voters.iter().copied(), total_nodes);
        let mut node = Self {
            id,
            total_nodes,
            current_term: 0,
            voted_for: None,
            log: Vec::new(),
            snapshot_last_index: 0,
            snapshot_last_term: 0,
            snapshot_kv: BTreeMap::new(),
            snapshot_config: config.clone(),
            snapshot_last_config_index: 0,
            role: Role::Follower,
            leader_id: None,
            commit_index: 0,
            last_applied: 0,
            kv_store: BTreeMap::new(),
            config,
            crashed: false,
            clock_rate_milli: 1_000,
            local_clock_milli: 0,
            last_leader_contact_milli: None,
            election_start_milli: 0,
            election_deadline_milli: 0,
            next_heartbeat_milli: 0,
            check_quorum_last_milli: 0,
            pre_votes: BTreeSet::new(),
            votes_received: BTreeSet::new(),
            next_index: BTreeMap::new(),
            match_index: BTreeMap::new(),
            peer_last_ack_milli: BTreeMap::new(),
            peer_acked_send_milli: BTreeMap::new(),
            lease_until_local: 0,
            current_term_first_index: 0,
            next_read_ctx: 1,
            acked_read_ctx: BTreeMap::new(),
            pending_reads: Vec::new(),
            pending_writes: BTreeMap::new(),
            snapshot_transfers: Vec::new(),
            incoming_snapshot: None,
            lease_revoked_for_term: false,
            transfer_target: None,
            transfer_started_milli: 0,
            transfer_timeout_now_sent: false,
            pending_reconfig: None,
        };
        node.reset_election_timer(flags, rng);
        node
    }

    /// Returns the index of the last entry in `self.log` (or `snapshot_last_index` if empty).
    pub fn last_log_index(&self) -> u64 {
        self.log
            .last()
            .map_or(self.snapshot_last_index, |e| e.index)
    }

    /// Returns the term of the last entry in `self.log` (or `snapshot_last_term` if empty).
    pub fn last_log_term(&self) -> u64 {
        self.log.last().map_or(self.snapshot_last_term, |e| e.term)
    }

    fn can_append_log(&self) -> bool {
        self.log.len() < MAX_LOG_LEN && self.last_log_index() < MAX_LOGICAL_LOG_INDEX
    }

    /// Returns a reference to the uncompacted entry at logical 1-based `index`, if present.
    #[deny(clippy::indexing_slicing)]
    pub fn entry_at(&self, index: u64) -> Option<&LogEntry> {
        let first_idx = self.snapshot_last_index.checked_add(1)?;
        let rel = index.checked_sub(first_idx)?;
        let pos = usize::try_from(rel).ok()?;
        self.log.get(pos)
    }

    /// Returns the term at 1-indexed `index` (`0` for sentinel index 0, `snapshot_last_term` at
    /// the snapshot boundary, `None` if compacted prior to the boundary or out of bounds).
    #[deny(clippy::indexing_slicing)]
    pub fn term_at(&self, index: u64) -> Option<u64> {
        if index == 0 {
            return Some(0);
        }
        if index == self.snapshot_last_index {
            return Some(self.snapshot_last_term);
        }
        if index < self.snapshot_last_index {
            return None;
        }
        self.entry_at(index).map(|e| e.term)
    }

    /// Returns true if `(cand_term, cand_idx)` is at least as up-to-date as `self.log`.
    fn is_log_up_to_date(&self, cand_term: u64, cand_idx: u64) -> bool {
        let my_term = self.last_log_term();
        let my_idx = self.last_log_index();
        cand_term > my_term || (cand_term == my_term && cand_idx >= my_idx)
    }

    /// Returns true if this node is currently `Leader` or heard from a valid leader within
    /// `election_timeout_min` local milliseconds.
    fn within_leader_lease(&self, flags: &RaftFlags) -> bool {
        if self.role == Role::Leader {
            return true;
        }
        match self.last_leader_contact_milli {
            Some(t) => {
                self.local_clock_milli.saturating_sub(t)
                    < flags.election_timeout_min.saturating_mul(1_000)
            }
            None => false,
        }
    }

    fn reset_election_timer(&mut self, flags: &RaftFlags, rng: &mut SplitMix64) {
        let timeout_ticks =
            rng.gen_range_inclusive(flags.election_timeout_min, flags.election_timeout_max);
        self.election_start_milli = self.local_clock_milli;
        self.election_deadline_milli = self
            .local_clock_milli
            .saturating_add(timeout_ticks.saturating_mul(1_000));
    }

    fn recompute_config_from_log(&mut self) {
        for entry in self.log.iter().rev() {
            match &entry.command {
                Command::ConfigJoint { c_old, c_new } => {
                    self.config = ClusterConfig::joint(
                        c_old.iter().copied().collect(),
                        c_new.iter().copied().collect(),
                        self.total_nodes,
                    );
                    return;
                }
                Command::ConfigFinal { voters } => {
                    self.config = ClusterConfig::simple(voters.iter().copied(), self.total_nodes);
                    return;
                }
                _ => {}
            }
        }
        self.config = self.snapshot_config.clone();
    }

    fn last_config_log_index(&self) -> u64 {
        for entry in self.log.iter().rev() {
            if matches!(
                entry.command,
                Command::ConfigJoint { .. } | Command::ConfigFinal { .. }
            ) {
                return entry.index.max(self.snapshot_last_config_index);
            }
        }
        self.snapshot_last_config_index
    }

    fn abort_pending_leader_ops(&mut self, effects: &mut Vec<NodeEffect>) {
        for read in self.pending_reads.drain(..) {
            effects.push(NodeEffect::ClientReadAbortedNotLeader { op_id: read.op_id });
        }
        let writes: Vec<(u64, u64)> = self
            .pending_writes
            .iter()
            .map(|(&idx, &op_id)| (idx, op_id))
            .collect();
        self.pending_writes.clear();
        for (_, op_id) in writes {
            effects.push(NodeEffect::ClientWriteUncertainAborted { op_id });
        }
    }

    fn step_down(
        &mut self,
        new_term: u64,
        flags: &RaftFlags,
        rng: &mut SplitMix64,
        effects: &mut Vec<NodeEffect>,
    ) {
        let was_leader = self.role == Role::Leader;
        if new_term > self.current_term {
            self.current_term = new_term;
            self.voted_for = None;
        }
        self.role = Role::Follower;
        self.leader_id = None;
        self.pre_votes.clear();
        self.votes_received.clear();
        self.lease_until_local = 0;
        self.lease_revoked_for_term = false;
        self.transfer_target = None;
        self.transfer_started_milli = 0;
        self.transfer_timeout_now_sent = false;
        self.pending_reconfig = None;
        self.snapshot_transfers.clear();
        self.incoming_snapshot = None;
        if was_leader {
            self.abort_pending_leader_ops(effects);
        }
        self.reset_election_timer(flags, rng);
    }

    /// Simulates an abrupt node crash: drops volatile state while preserving persistent
    /// `{current_term, voted_for, log, snapshot_*}`.
    pub fn crash(&mut self, effects: &mut Vec<NodeEffect>) {
        if self.crashed {
            return;
        }
        if self.role == Role::Leader {
            self.abort_pending_leader_ops(effects);
        }
        self.crashed = true;
        self.role = Role::Follower;
        self.leader_id = None;
        self.commit_index = 0;
        self.last_applied = 0;
        self.kv_store.clear();
        self.pre_votes.clear();
        self.votes_received.clear();
        self.next_index.clear();
        self.match_index.clear();
        self.peer_last_ack_milli.clear();
        self.peer_acked_send_milli.clear();
        self.acked_read_ctx.clear();
        self.lease_until_local = 0;
        self.lease_revoked_for_term = false;
        self.transfer_target = None;
        self.transfer_started_milli = 0;
        self.transfer_timeout_now_sent = false;
        self.pending_reconfig = None;
        self.last_leader_contact_milli = None;
        self.snapshot_transfers.clear();
        self.incoming_snapshot = None;
    }

    /// Restarts a previously crashed node, restoring persistent snapshot state and config.
    pub fn restart(&mut self, flags: &RaftFlags, rng: &mut SplitMix64) {
        if !self.crashed {
            return;
        }
        self.crashed = false;
        self.role = Role::Follower;
        self.leader_id = None;
        self.commit_index = self.snapshot_last_index;
        self.last_applied = self.snapshot_last_index;
        self.kv_store = self.snapshot_kv.clone();
        self.last_leader_contact_milli = None;
        self.lease_revoked_for_term = false;
        self.transfer_target = None;
        self.transfer_started_milli = 0;
        self.transfer_timeout_now_sent = false;
        self.pending_reconfig = None;
        self.snapshot_transfers.clear();
        self.incoming_snapshot = None;
        self.recompute_config_from_log();
        self.reset_election_timer(flags, rng);
    }

    /// Compacts all applied log entries up through `self.last_applied` into persistent snapshot state.
    pub fn compact_to_applied(&mut self, effects: &mut Vec<NodeEffect>) -> bool {
        if self.crashed || self.last_applied <= self.snapshot_last_index {
            return false;
        }
        let target_idx = self.last_applied;
        let Some(target_term) = self.term_at(target_idx) else {
            return false;
        };
        let mut latest_cfg_idx = self.snapshot_last_config_index;
        let mut latest_cfg = self.snapshot_config.clone();
        for entry in &self.log {
            if entry.index > target_idx {
                break;
            }
            match &entry.command {
                Command::ConfigJoint { c_old, c_new } => {
                    latest_cfg_idx = entry.index;
                    latest_cfg = ClusterConfig::joint(
                        c_old.iter().copied().collect(),
                        c_new.iter().copied().collect(),
                        self.total_nodes,
                    );
                }
                Command::ConfigFinal { voters } => {
                    latest_cfg_idx = entry.index;
                    latest_cfg = ClusterConfig::simple(voters.iter().copied(), self.total_nodes);
                }
                _ => {}
            }
        }
        self.snapshot_last_index = target_idx;
        self.snapshot_last_term = target_term;
        self.snapshot_kv = self.kv_store.clone();
        self.snapshot_config = latest_cfg;
        self.snapshot_last_config_index = latest_cfg_idx;
        self.log.retain(|e| e.index > target_idx);
        self.snapshot_transfers
            .retain(|(_, tr)| tr.last_included_index >= target_idx);

        effects.push(NodeEffect::SnapshotTaken {
            node: self.id,
            last_included_index: target_idx,
            last_included_term: target_term,
            snapshot_kv: self.snapshot_kv.clone(),
        });
        true
    }

    /// Advances this node's monotonic local clock by `clock_rate_milli` and processes timers.
    pub fn tick(
        &mut self,
        flags: &RaftFlags,
        rng: &mut SplitMix64,
        outbox: &mut Vec<OutboundRpc>,
        effects: &mut Vec<NodeEffect>,
    ) {
        if self.crashed {
            return;
        }
        self.local_clock_milli = self
            .local_clock_milli
            .saturating_add(u64::from(self.clock_rate_milli));

        match self.role {
            Role::Leader => {
                // CheckQuorum periodic check (§6.2)
                let min_timeout_ms = flags.election_timeout_min.saturating_mul(1_000);
                if flags.check_quorum
                    && self
                        .local_clock_milli
                        .saturating_sub(self.check_quorum_last_milli)
                        >= min_timeout_ms
                {
                    self.check_quorum_last_milli = self.local_clock_milli;
                    let mut active = BTreeSet::new();
                    if self.config.is_voter(self.id) {
                        active.insert(self.id);
                    }
                    for (&peer, &ack_milli) in &self.peer_last_ack_milli {
                        if self.local_clock_milli.saturating_sub(ack_milli) < min_timeout_ms {
                            active.insert(peer);
                        }
                    }
                    if !self.config.has_quorum(&active) {
                        self.step_down(self.current_term, flags, rng, effects);
                        return;
                    }
                }

                // Abort leadership transfer after election_timeout_max so writes resume while
                // keeping lease_revoked_for_term = true for the remainder of this term.
                if self.transfer_target.is_some()
                    && self
                        .local_clock_milli
                        .saturating_sub(self.transfer_started_milli)
                        >= flags.election_timeout_max.saturating_mul(1_000)
                {
                    self.transfer_target = None;
                    self.transfer_timeout_now_sent = false;
                }

                // Abort stalled learner catch-up gating after 2 * election_timeout_max.
                if let Some((_, started_milli)) = self.pending_reconfig {
                    if self.local_clock_milli.saturating_sub(started_milli)
                        >= flags.election_timeout_max.saturating_mul(2_000)
                    {
                        self.pending_reconfig = None;
                    }
                }

                // Periodic heartbeats / replication
                if self.local_clock_milli >= self.next_heartbeat_milli {
                    self.next_heartbeat_milli = self
                        .local_clock_milli
                        .saturating_add(flags.heartbeat_interval.saturating_mul(1_000));
                    let active_ctx = self.pending_reads.last().map(|r| r.read_ctx);
                    self.broadcast_append_entries(flags, active_ctx, outbox);
                }
            }
            Role::Follower | Role::PreCandidate | Role::Candidate => {
                if self.local_clock_milli >= self.election_deadline_milli {
                    if !self.config.is_voter(self.id) {
                        // Non-voting learners NEVER start elections.
                        self.reset_election_timer(flags, rng);
                        return;
                    }
                    if flags.pre_vote && self.role != Role::Candidate {
                        self.start_pre_vote(flags, rng, outbox, effects);
                    } else {
                        self.start_election(flags, rng, outbox, effects);
                    }
                }
            }
        }
    }

    fn start_pre_vote(
        &mut self,
        flags: &RaftFlags,
        rng: &mut SplitMix64,
        outbox: &mut Vec<OutboundRpc>,
        effects: &mut Vec<NodeEffect>,
    ) {
        self.role = Role::PreCandidate;
        self.pre_votes.clear();
        self.pre_votes.insert(self.id);
        self.reset_election_timer(flags, rng);

        let next_term = self.current_term.saturating_add(1);
        let last_log_index = self.last_log_index();
        let last_log_term = self.last_log_term();
        for peer in self.config.all_voters() {
            if peer == self.id {
                continue;
            }
            outbox.push(OutboundRpc {
                from: self.id,
                to: peer,
                payload: RpcPayload::PreVoteReq {
                    term: next_term,
                    candidate_id: self.id,
                    last_log_index,
                    last_log_term,
                },
            });
        }
        if self.config.has_quorum(&self.pre_votes) {
            self.start_election(flags, rng, outbox, effects);
        }
    }

    fn start_election(
        &mut self,
        flags: &RaftFlags,
        rng: &mut SplitMix64,
        outbox: &mut Vec<OutboundRpc>,
        effects: &mut Vec<NodeEffect>,
    ) {
        self.start_election_with_mode(false, flags, rng, outbox, effects);
    }

    fn start_election_with_mode(
        &mut self,
        is_leadership_transfer: bool,
        flags: &RaftFlags,
        rng: &mut SplitMix64,
        outbox: &mut Vec<OutboundRpc>,
        effects: &mut Vec<NodeEffect>,
    ) {
        self.current_term = self.current_term.saturating_add(1);
        self.role = Role::Candidate;
        self.leader_id = None;
        self.voted_for = Some(self.id);
        self.pre_votes.clear();
        self.votes_received.clear();
        self.votes_received.insert(self.id);
        self.lease_revoked_for_term = false;
        self.transfer_target = None;
        self.transfer_started_milli = 0;
        self.transfer_timeout_now_sent = false;
        self.pending_reconfig = None;
        self.reset_election_timer(flags, rng);

        effects.push(NodeEffect::ElectionTermStarted {
            node: self.id,
            term: self.current_term,
        });

        let last_log_index = self.last_log_index();
        let last_log_term = self.last_log_term();
        for peer in self.config.all_voters() {
            if peer == self.id {
                continue;
            }
            outbox.push(OutboundRpc {
                from: self.id,
                to: peer,
                payload: RpcPayload::RequestVoteReq {
                    term: self.current_term,
                    candidate_id: self.id,
                    last_log_index,
                    last_log_term,
                    is_leadership_transfer,
                },
            });
        }

        if self.config.has_quorum(&self.votes_received) {
            self.become_leader(flags, rng, outbox, effects);
        }
    }

    fn become_leader(
        &mut self,
        flags: &RaftFlags,
        rng: &mut SplitMix64,
        outbox: &mut Vec<OutboundRpc>,
        effects: &mut Vec<NodeEffect>,
    ) {
        self.role = Role::Leader;
        self.leader_id = Some(self.id);
        self.pre_votes.clear();
        self.votes_received.clear();
        self.check_quorum_last_milli = self.local_clock_milli;
        self.next_heartbeat_milli = self
            .local_clock_milli
            .saturating_add(flags.heartbeat_interval.saturating_mul(1_000));
        self.lease_until_local = 0;
        self.lease_revoked_for_term = false;
        self.transfer_target = None;
        self.transfer_started_milli = 0;
        self.transfer_timeout_now_sent = false;
        self.pending_reconfig = None;
        self.acked_read_ctx.clear();
        self.peer_last_ack_milli.clear();
        self.peer_acked_send_milli.clear();
        self.pending_reads.clear();
        self.pending_writes.clear();
        self.snapshot_transfers.clear();
        self.incoming_snapshot = None;

        self.current_term_first_index = self.last_log_index().saturating_add(1);
        // Ongaro §4.3 & §8: Always append a NoOp when enabled OR when an uncommitted config
        // transition exists so joint consensus cannot stall waiting for a current-term commit.
        let needs_config_noop = self.last_config_log_index() > self.commit_index;
        if (flags.append_noop_on_election || needs_config_noop) && self.can_append_log() {
            let idx = self.last_log_index().saturating_add(1);
            self.log.push(LogEntry {
                index: idx,
                term: self.current_term,
                command: Command::NoOp,
            });
        }

        // Ongaro §4.3: If newly elected leader inherited a committed joint config with no C_new,
        // automatically propose C_new immediately.
        self.maybe_propose_config_final();

        let next_idx = self.last_log_index().saturating_add(1);
        self.next_index.clear();
        self.match_index.clear();
        for member in self.config.all_members() {
            if member != self.id {
                self.next_index.insert(member, next_idx);
                self.match_index.insert(member, 0);
            }
        }
        self.peer_last_ack_milli
            .insert(self.id, self.local_clock_milli);
        self.peer_acked_send_milli
            .insert(self.id, self.local_clock_milli);

        effects.push(NodeEffect::LeaderElected {
            node: self.id,
            term: self.current_term,
        });

        // Commit immediately in single-voter configurations without waiting for learner replies.
        self.advance_leader_commit_index(flags, rng, outbox, effects);
        self.broadcast_append_entries(flags, None, outbox);
    }

    fn init_missing_peer_indices(&mut self) {
        let next_idx = self.last_log_index().saturating_add(1);
        for member in self.config.all_members() {
            if member == self.id {
                continue;
            }
            self.next_index.entry(member).or_insert(next_idx);
            self.match_index.entry(member).or_insert(0);
        }
    }

    fn broadcast_append_entries(
        &mut self,
        flags: &RaftFlags,
        read_ctx: Option<u64>,
        outbox: &mut Vec<OutboundRpc>,
    ) {
        if self.role != Role::Leader {
            return;
        }
        self.init_missing_peer_indices();
        let members: Vec<NodeId> = self
            .config
            .all_members()
            .into_iter()
            .filter(|&m| m != self.id)
            .collect();
        for peer in members {
            let next_idx = self
                .next_index
                .get(&peer)
                .copied()
                .unwrap_or_else(|| self.last_log_index().saturating_add(1))
                .max(1);
            if self.snapshot_last_index > 0 && next_idx <= self.snapshot_last_index {
                self.send_install_snapshot_to(peer, flags, outbox);
            } else {
                self.send_append_entries_to(peer, read_ctx, outbox);
            }
        }
    }

    #[deny(clippy::indexing_slicing)]
    fn send_append_entries_to(
        &self,
        peer: NodeId,
        read_ctx: Option<u64>,
        outbox: &mut Vec<OutboundRpc>,
    ) {
        let next_idx = self
            .next_index
            .get(&peer)
            .copied()
            .unwrap_or_else(|| self.last_log_index().saturating_add(1))
            .max(1);
        let prev_log_index = next_idx.saturating_sub(1);
        let prev_log_term = self.term_at(prev_log_index).unwrap_or(0);
        let entries = match prev_log_index.checked_sub(self.snapshot_last_index) {
            Some(rel_start) => match usize::try_from(rel_start) {
                Ok(start) => self
                    .log
                    .get(start..)
                    .map_or_else(Vec::new, |slice| slice.to_vec()),
                Err(_) => Vec::new(),
            },
            None => Vec::new(),
        };
        outbox.push(OutboundRpc {
            from: self.id,
            to: peer,
            payload: RpcPayload::AppendEntriesReq {
                term: self.current_term,
                leader_id: self.id,
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit: self.commit_index,
                send_local_milli: self.local_clock_milli,
                read_ctx,
            },
        });
    }

    #[deny(clippy::indexing_slicing)]
    fn send_install_snapshot_to(
        &mut self,
        peer: NodeId,
        flags: &RaftFlags,
        outbox: &mut Vec<OutboundRpc>,
    ) {
        if self.snapshot_last_index == 0 {
            return;
        }
        let kv_pairs: Vec<(String, i64)> = self
            .snapshot_kv
            .iter()
            .map(|(k, &v)| (k.clone(), v))
            .collect();
        let kv_len = kv_pairs.len() as u64;
        let min_chunk_for_cap = kv_len.div_ceil(u64::from(MAX_SNAPSHOT_CHUNKS)).max(1);
        let effective_chunk_size = flags.snapshot_chunk_entries.max(1).max(min_chunk_for_cap);
        let total_chunks = if kv_pairs.is_empty() {
            1u32
        } else {
            u32::try_from(kv_len.div_ceil(effective_chunk_size))
                .unwrap_or(MAX_SNAPSHOT_CHUNKS)
                .clamp(1, MAX_SNAPSHOT_CHUNKS)
        };

        let need_reset = self
            .snapshot_transfers
            .iter()
            .find(|(p, _)| *p == peer)
            .is_none_or(|(_, tr)| {
                tr.last_included_index != self.snapshot_last_index
                    || tr.last_included_term != self.snapshot_last_term
                    || tr.total_chunks != total_chunks
            });
        if need_reset {
            self.snapshot_transfers.retain(|(p, _)| *p != peer);
            self.snapshot_transfers.push((
                peer,
                SnapshotTransferState {
                    last_included_index: self.snapshot_last_index,
                    last_included_term: self.snapshot_last_term,
                    total_chunks,
                    acked_mask: 0,
                },
            ));
        }
        let acked_mask = self
            .snapshot_transfers
            .iter()
            .find(|(p, _)| *p == peer)
            .map_or(0, |(_, tr)| tr.acked_mask);
        let digest = canonical_snapshot_digest(
            self.snapshot_last_index,
            self.snapshot_last_term,
            &self.snapshot_kv,
            &self.snapshot_config,
        );
        let chunk_size_usize = usize::try_from(effective_chunk_size).unwrap_or(1);

        let mut sent = 0usize;
        for chunk_idx in 0..total_chunks {
            let bit = 1u64.checked_shl(chunk_idx).unwrap_or(0);
            if (acked_mask & bit) != 0 {
                continue;
            }
            let start = (chunk_idx as usize).saturating_mul(chunk_size_usize);
            let end = start.saturating_add(chunk_size_usize).min(kv_pairs.len());
            let chunk_entries = kv_pairs
                .get(start..end)
                .map_or_else(Vec::new, |slice| slice.to_vec());
            outbox.push(OutboundRpc {
                from: self.id,
                to: peer,
                payload: RpcPayload::InstallSnapshotReq {
                    term: self.current_term,
                    leader_id: self.id,
                    last_included_index: self.snapshot_last_index,
                    last_included_term: self.snapshot_last_term,
                    chunk_index: chunk_idx,
                    total_chunks,
                    entries: chunk_entries,
                    snapshot_config: self.snapshot_config.clone(),
                    snapshot_digest: digest.clone(),
                    done: chunk_idx.saturating_add(1) == total_chunks,
                },
            });
            sent += 1;
            if sent >= 4 {
                break;
            }
        }
        if sent == 0 {
            let last_idx = total_chunks.saturating_sub(1);
            let start = (last_idx as usize).saturating_mul(chunk_size_usize);
            let end = start.saturating_add(chunk_size_usize).min(kv_pairs.len());
            let chunk_entries = kv_pairs
                .get(start..end)
                .map_or_else(Vec::new, |slice| slice.to_vec());
            outbox.push(OutboundRpc {
                from: self.id,
                to: peer,
                payload: RpcPayload::InstallSnapshotReq {
                    term: self.current_term,
                    leader_id: self.id,
                    last_included_index: self.snapshot_last_index,
                    last_included_term: self.snapshot_last_term,
                    chunk_index: last_idx,
                    total_chunks,
                    entries: chunk_entries,
                    snapshot_config: self.snapshot_config.clone(),
                    snapshot_digest: digest,
                    done: true,
                },
            });
        }
    }

    /// Handles a client write (`Put` or `Cas`). Returns `true` if appended to leader log.
    pub fn handle_client_write(
        &mut self,
        op_id: u64,
        command: Command,
        flags: &RaftFlags,
        rng: &mut SplitMix64,
        outbox: &mut Vec<OutboundRpc>,
        effects: &mut Vec<NodeEffect>,
    ) -> bool {
        if self.crashed
            || self.role != Role::Leader
            || self.transfer_target.is_some()
            || !self.can_append_log()
        {
            return false;
        }
        let idx = self.last_log_index().saturating_add(1);
        self.log.push(LogEntry {
            index: idx,
            term: self.current_term,
            command,
        });
        self.pending_writes.insert(idx, op_id);
        self.advance_leader_commit_index(flags, rng, outbox, effects);
        let active_ctx = self.pending_reads.last().map(|r| r.read_ctx);
        self.broadcast_append_entries(flags, active_ctx, outbox);
        true
    }

    /// Handles a client read according to `flags.read_mode` (`StaleLocal`, `LeaseRead`, `ReadIndex`).
    /// Returns `true` if the node was `Leader` (and either answered immediately or queued ReadIndex).
    pub fn handle_client_read(
        &mut self,
        op_id: u64,
        key: String,
        flags: &RaftFlags,
        outbox: &mut Vec<OutboundRpc>,
        effects: &mut Vec<NodeEffect>,
    ) -> bool {
        if self.crashed || self.role != Role::Leader {
            return false;
        }
        match flags.read_mode {
            ReadMode::StaleLocal => {
                let value = self.kv_store.get(&key).copied();
                effects.push(NodeEffect::ClientReadCompleted { op_id, value });
                true
            }
            ReadMode::LeaseRead => {
                let committed_current_term =
                    self.term_at(self.commit_index) == Some(self.current_term);
                if !self.lease_revoked_for_term
                    && self.transfer_target.is_none()
                    && committed_current_term
                    && self.local_clock_milli <= self.lease_until_local
                {
                    let value = self.kv_store.get(&key).copied();
                    effects.push(NodeEffect::ClientReadCompleted { op_id, value });
                } else {
                    effects.push(NodeEffect::ClientReadAbortedLeaseExpired { op_id });
                }
                true
            }
            ReadMode::ReadIndex => {
                let ctx = self.next_read_ctx;
                self.next_read_ctx = self.next_read_ctx.saturating_add(1);
                let read_index = self.commit_index.max(self.current_term_first_index);
                self.pending_reads.push(PendingRead {
                    op_id,
                    key,
                    read_index,
                    read_ctx: ctx,
                });
                self.broadcast_append_entries(flags, Some(ctx), outbox);
                self.try_resolve_pending_reads(effects);
                true
            }
        }
    }

    /// Initiates a lease-safe `TimeoutNow` leadership transfer to voting peer `target` (Ongaro §3.10).
    /// Immediately revokes this leader's read lease for the remainder of the current term before
    /// emitting `TimeoutNowReq`, preventing stale `LeaseRead` responses even if transfer aborts.
    pub fn handle_transfer_leadership(
        &mut self,
        target: NodeId,
        flags: &RaftFlags,
        outbox: &mut Vec<OutboundRpc>,
        effects: &mut Vec<NodeEffect>,
    ) -> bool {
        if self.crashed
            || self.role != Role::Leader
            || target == self.id
            || !self.config.is_voter(target)
        {
            return false;
        }
        self.lease_revoked_for_term = true;
        self.lease_until_local = 0;
        self.transfer_target = Some(target);
        self.transfer_started_milli = self.local_clock_milli;
        self.transfer_timeout_now_sent = false;
        self.init_missing_peer_indices();

        let target_match = self.match_index.get(&target).copied().unwrap_or(0);
        if target_match >= self.last_log_index() {
            self.emit_timeout_now(target, outbox, effects);
        } else {
            let next_idx = self
                .next_index
                .get(&target)
                .copied()
                .unwrap_or_else(|| self.last_log_index().saturating_add(1))
                .max(1);
            if self.snapshot_last_index > 0 && next_idx <= self.snapshot_last_index {
                self.send_install_snapshot_to(target, flags, outbox);
            } else {
                let active_ctx = self.pending_reads.last().map(|r| r.read_ctx);
                self.send_append_entries_to(target, active_ctx, outbox);
            }
        }
        true
    }

    fn emit_timeout_now(
        &mut self,
        target: NodeId,
        outbox: &mut Vec<OutboundRpc>,
        effects: &mut Vec<NodeEffect>,
    ) {
        self.lease_revoked_for_term = true;
        self.lease_until_local = 0;
        self.transfer_timeout_now_sent = true;
        outbox.push(OutboundRpc {
            from: self.id,
            to: target,
            payload: RpcPayload::TimeoutNowReq {
                term: self.current_term,
                from_leader: self.id,
            },
        });
        effects.push(NodeEffect::TimeoutNowSent {
            from: self.id,
            to: target,
            term: self.current_term,
        });
    }

    fn maybe_complete_transfer_catchup(
        &mut self,
        peer: NodeId,
        outbox: &mut Vec<OutboundRpc>,
        effects: &mut Vec<NodeEffect>,
    ) {
        if self.role == Role::Leader
            && self.transfer_target == Some(peer)
            && !self.transfer_timeout_now_sent
        {
            let target_match = self.match_index.get(&peer).copied().unwrap_or(0);
            if target_match >= self.last_log_index() {
                self.emit_timeout_now(peer, outbox, effects);
            }
        }
    }

    /// Proposes a Joint Consensus membership change `C_old -> C_{old,new}` on the leader.
    pub fn handle_start_config_change(
        &mut self,
        new_voters: &[NodeId],
        flags: &RaftFlags,
        rng: &mut SplitMix64,
        outbox: &mut Vec<OutboundRpc>,
        effects: &mut Vec<NodeEffect>,
    ) -> bool {
        if self.crashed
            || self.role != Role::Leader
            || self.transfer_target.is_some()
            || !self.can_append_log()
        {
            return false;
        }
        // Reject overlapping config changes or before a current-term entry commits.
        if self.config.is_joint() || self.pending_reconfig.is_some() {
            return false;
        }
        if self.last_config_log_index() > self.commit_index {
            return false;
        }
        if self.term_at(self.commit_index) != Some(self.current_term) {
            return false;
        }
        let c_new_set: BTreeSet<NodeId> = new_voters.iter().copied().collect();
        if c_new_set.is_empty() {
            return false;
        }
        let c_new_vec: Vec<NodeId> = c_new_set.iter().copied().collect();

        if flags.require_learner_catchup {
            self.init_missing_peer_indices();
            let threshold = self.last_log_index().saturating_sub(1);
            let lagging: Vec<NodeId> = c_new_vec
                .iter()
                .copied()
                .filter(|v| {
                    !self.config.c_old.contains(v)
                        && self.match_index.get(v).copied().unwrap_or(0) < threshold
                })
                .collect();
            if !lagging.is_empty() {
                self.pending_reconfig = Some((c_new_vec, self.local_clock_milli));
                let active_ctx = self.pending_reads.last().map(|r| r.read_ctx);
                for peer in lagging {
                    let next_idx = self
                        .next_index
                        .get(&peer)
                        .copied()
                        .unwrap_or_else(|| self.last_log_index().saturating_add(1))
                        .max(1);
                    if self.snapshot_last_index > 0 && next_idx <= self.snapshot_last_index {
                        self.send_install_snapshot_to(peer, flags, outbox);
                    } else {
                        self.send_append_entries_to(peer, active_ctx, outbox);
                    }
                }
                return true;
            }
        }

        self.append_joint_config(c_new_vec, flags, rng, outbox, effects)
    }

    fn append_joint_config(
        &mut self,
        c_new_vec: Vec<NodeId>,
        flags: &RaftFlags,
        rng: &mut SplitMix64,
        outbox: &mut Vec<OutboundRpc>,
        effects: &mut Vec<NodeEffect>,
    ) -> bool {
        if self.crashed || self.role != Role::Leader || !self.can_append_log() {
            return false;
        }
        let c_old_vec: Vec<NodeId> = self.config.c_old.iter().copied().collect();
        let idx = self.last_log_index().saturating_add(1);
        self.log.push(LogEntry {
            index: idx,
            term: self.current_term,
            command: Command::ConfigJoint {
                c_old: c_old_vec,
                c_new: c_new_vec,
            },
        });
        effects.push(NodeEffect::JointConfigEntered {
            node: self.id,
            index: idx,
        });
        self.recompute_config_from_log();
        self.init_missing_peer_indices();
        self.advance_leader_commit_index(flags, rng, outbox, effects);
        let active_ctx = self.pending_reads.last().map(|r| r.read_ctx);
        self.broadcast_append_entries(flags, active_ctx, outbox);
        true
    }

    fn try_advance_pending_reconfig(
        &mut self,
        flags: &RaftFlags,
        rng: &mut SplitMix64,
        outbox: &mut Vec<OutboundRpc>,
        effects: &mut Vec<NodeEffect>,
    ) {
        if self.role != Role::Leader || self.config.is_joint() {
            return;
        }
        let ready = match &self.pending_reconfig {
            Some((target_voters, _)) => {
                let threshold = self.last_log_index().saturating_sub(1);
                self.last_config_log_index() <= self.commit_index
                    && self.term_at(self.commit_index) == Some(self.current_term)
                    && target_voters.iter().all(|v| {
                        self.config.c_old.contains(v)
                            || self.match_index.get(v).copied().unwrap_or(0) >= threshold
                    })
            }
            None => false,
        };
        if ready {
            if let Some((target_voters, _)) = self.pending_reconfig.take() {
                let _ = self.append_joint_config(target_voters, flags, rng, outbox, effects);
            }
        }
    }

    fn maybe_propose_config_final(&mut self) -> bool {
        if self.role != Role::Leader || !self.config.is_joint() || !self.can_append_log() {
            return false;
        }
        let last_cfg_idx = self.last_config_log_index();
        if last_cfg_idx == 0 || last_cfg_idx > self.commit_index {
            return false;
        }
        let c_new_vec: Vec<NodeId> = match &self.config.c_new {
            Some(s) => s.iter().copied().collect(),
            None => return false,
        };
        let idx = self.last_log_index().saturating_add(1);
        self.log.push(LogEntry {
            index: idx,
            term: self.current_term,
            command: Command::ConfigFinal { voters: c_new_vec },
        });
        self.recompute_config_from_log();
        self.init_missing_peer_indices();
        true
    }

    /// Processes a single incoming RPC delivered by `NetworkMatrix`.
    pub fn handle_rpc(
        &mut self,
        from: NodeId,
        payload: RpcPayload,
        flags: &RaftFlags,
        rng: &mut SplitMix64,
        outbox: &mut Vec<OutboundRpc>,
        effects: &mut Vec<NodeEffect>,
    ) {
        if self.crashed {
            return;
        }
        match payload {
            RpcPayload::PreVoteReq {
                term,
                candidate_id,
                last_log_index,
                last_log_term,
            } => {
                // Ongaro §9.6: PreVoteReq never mutates current_term, voted_for, role, or timer.
                if self.within_leader_lease(flags) {
                    outbox.push(OutboundRpc {
                        from: self.id,
                        to: from,
                        payload: RpcPayload::PreVoteResp {
                            term: self.current_term,
                            vote_granted: false,
                        },
                    });
                    return;
                }
                let log_ok = self.is_log_up_to_date(last_log_term, last_log_index);
                let term_ok = term > self.current_term
                    || (term == self.current_term
                        && (self.voted_for.is_none() || self.voted_for == Some(candidate_id)));
                if log_ok && term_ok {
                    outbox.push(OutboundRpc {
                        from: self.id,
                        to: from,
                        payload: RpcPayload::PreVoteResp {
                            term,
                            vote_granted: true,
                        },
                    });
                } else {
                    outbox.push(OutboundRpc {
                        from: self.id,
                        to: from,
                        payload: RpcPayload::PreVoteResp {
                            term: self.current_term,
                            vote_granted: false,
                        },
                    });
                }
            }
            RpcPayload::PreVoteResp { term, vote_granted } => {
                if self.role != Role::PreCandidate {
                    return;
                }
                if vote_granted {
                    if term == self.current_term.saturating_add(1) {
                        self.pre_votes.insert(from);
                        if self.config.has_quorum(&self.pre_votes) {
                            self.start_election(flags, rng, outbox, effects);
                        }
                    }
                } else if term > self.current_term {
                    // Ongaro §9.6: Adopt higher responder term on reject to prevent livelock.
                    self.step_down(term, flags, rng, effects);
                }
            }
            RpcPayload::RequestVoteReq {
                term,
                candidate_id,
                last_log_index,
                last_log_term,
                is_leadership_transfer,
            } => {
                // Ongaro §6.2 & §3.10: Under CheckQuorum, ignore non-transfer RequestVote while
                // leader lease holds; honor explicit TimeoutNow leadership-transfer elections even
                // on the current leader so it steps down cleanly.
                if flags.check_quorum && !is_leadership_transfer && self.within_leader_lease(flags)
                {
                    return;
                }
                if term > self.current_term {
                    if self.role == Role::Leader && !is_leadership_transfer {
                        effects.push(NodeEffect::LeaderDisruptedByRequestVote {
                            leader: self.id,
                            challenger: candidate_id,
                            old_term: self.current_term,
                            new_term: term,
                        });
                    }
                    self.step_down(term, flags, rng, effects);
                }
                let vote_granted = if term < self.current_term {
                    false
                } else if (self.voted_for.is_none() || self.voted_for == Some(candidate_id))
                    && self.is_log_up_to_date(last_log_term, last_log_index)
                {
                    self.voted_for = Some(candidate_id);
                    self.reset_election_timer(flags, rng);
                    true
                } else {
                    false
                };
                outbox.push(OutboundRpc {
                    from: self.id,
                    to: from,
                    payload: RpcPayload::RequestVoteResp {
                        term: self.current_term,
                        vote_granted,
                    },
                });
            }
            RpcPayload::RequestVoteResp { term, vote_granted } => {
                if term > self.current_term {
                    self.step_down(term, flags, rng, effects);
                    return;
                }
                if self.role == Role::Candidate && term == self.current_term && vote_granted {
                    self.votes_received.insert(from);
                    if self.config.has_quorum(&self.votes_received) {
                        self.become_leader(flags, rng, outbox, effects);
                    }
                }
            }
            RpcPayload::AppendEntriesReq {
                term,
                leader_id,
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit,
                send_local_milli,
                read_ctx,
            } => {
                if term < self.current_term {
                    outbox.push(OutboundRpc {
                        from: self.id,
                        to: from,
                        payload: RpcPayload::AppendEntriesResp {
                            term: self.current_term,
                            success: false,
                            match_index: 0,
                            conflict_term: 0,
                            conflict_index: 0,
                            send_local_milli,
                            read_ctx,
                        },
                    });
                    return;
                }

                if term > self.current_term || self.role != Role::Follower {
                    self.step_down(term, flags, rng, effects);
                } else {
                    self.reset_election_timer(flags, rng);
                }
                self.leader_id = Some(leader_id);
                self.last_leader_contact_milli = Some(self.local_clock_milli);

                // Partial-overlap guard for AppendEntries whose prev_log_index falls inside our snapshot.
                if prev_log_index < self.snapshot_last_index {
                    let mut overlap_ok = true;
                    for entry in &entries {
                        if entry.index == self.snapshot_last_index
                            && entry.term != self.snapshot_last_term
                        {
                            overlap_ok = false;
                            break;
                        }
                    }
                    if !overlap_ok {
                        outbox.push(OutboundRpc {
                            from: self.id,
                            to: from,
                            payload: RpcPayload::AppendEntriesResp {
                                term: self.current_term,
                                success: false,
                                match_index: 0,
                                conflict_term: 0,
                                conflict_index: self.snapshot_last_index.saturating_add(1),
                                send_local_milli,
                                read_ctx,
                            },
                        });
                        return;
                    }
                    let mut config_changed = false;
                    for entry in &entries {
                        if entry.index <= self.snapshot_last_index {
                            continue;
                        }
                        let Some(rel) = entry
                            .index
                            .checked_sub(self.snapshot_last_index.saturating_add(1))
                        else {
                            continue;
                        };
                        let Ok(pos) = usize::try_from(rel) else {
                            break;
                        };
                        if let Some(existing) = self.log.get(pos) {
                            if existing.term != entry.term {
                                if let Some(tail) = self.log.get(pos..) {
                                    for dropped in tail {
                                        if matches!(
                                            dropped.command,
                                            Command::ConfigJoint { .. }
                                                | Command::ConfigFinal { .. }
                                        ) {
                                            effects.push(NodeEffect::ConfigRolledBack {
                                                node: self.id,
                                                index: dropped.index,
                                            });
                                        }
                                    }
                                }
                                self.log.truncate(pos);
                                config_changed = true;
                                if self.can_append_log() {
                                    self.log.push(entry.clone());
                                }
                            }
                        } else if pos == self.log.len() && self.can_append_log() {
                            if matches!(
                                entry.command,
                                Command::ConfigJoint { .. } | Command::ConfigFinal { .. }
                            ) {
                                config_changed = true;
                            }
                            self.log.push(entry.clone());
                        }
                    }
                    if config_changed {
                        self.recompute_config_from_log();
                    }
                    let last_new_index = prev_log_index
                        .saturating_add(entries.len() as u64)
                        .min(self.last_log_index());
                    let match_idx = self.snapshot_last_index.max(last_new_index);
                    if leader_commit > self.commit_index {
                        let old_commit = self.commit_index;
                        let new_commit = leader_commit.min(match_idx);
                        if new_commit > old_commit {
                            self.commit_index = new_commit;
                            self.emit_committed_entries(old_commit, new_commit, effects);
                            self.apply_committed_entries(flags, effects);
                        }
                    }
                    outbox.push(OutboundRpc {
                        from: self.id,
                        to: from,
                        payload: RpcPayload::AppendEntriesResp {
                            term: self.current_term,
                            success: true,
                            match_index: match_idx,
                            conflict_term: 0,
                            conflict_index: 0,
                            send_local_milli,
                            read_ctx,
                        },
                    });
                    return;
                }

                // Check prev_log consistency (Fig. 2 Receiver #2 & §5.3 fast backtracking)
                match self.term_at(prev_log_index) {
                    None => {
                        outbox.push(OutboundRpc {
                            from: self.id,
                            to: from,
                            payload: RpcPayload::AppendEntriesResp {
                                term: self.current_term,
                                success: false,
                                match_index: 0,
                                conflict_term: 0,
                                conflict_index: self.last_log_index().saturating_add(1),
                                send_local_milli,
                                read_ctx,
                            },
                        });
                        return;
                    }
                    Some(existing_term) if existing_term != prev_log_term => {
                        // Find first index in our uncompacted log with `existing_term`
                        let min_log_idx = self.snapshot_last_index.saturating_add(1);
                        let mut conflict_index = prev_log_index;
                        while conflict_index > min_log_idx
                            && self.term_at(conflict_index - 1) == Some(existing_term)
                        {
                            conflict_index -= 1;
                        }
                        outbox.push(OutboundRpc {
                            from: self.id,
                            to: from,
                            payload: RpcPayload::AppendEntriesResp {
                                term: self.current_term,
                                success: false,
                                match_index: 0,
                                conflict_term: existing_term,
                                conflict_index,
                                send_local_milli,
                                read_ctx,
                            },
                        });
                        return;
                    }
                    Some(_) => {}
                }

                // Ongaro Fig. 2 Receiver #3–#4: Never truncate matching suffix from delayed prefix RPC.
                let mut config_changed = false;
                for entry in &entries {
                    if entry.index <= self.snapshot_last_index {
                        continue;
                    }
                    let Some(rel) = entry
                        .index
                        .checked_sub(self.snapshot_last_index.saturating_add(1))
                    else {
                        continue;
                    };
                    let Ok(pos) = usize::try_from(rel) else {
                        break;
                    };
                    if let Some(existing) = self.log.get(pos) {
                        if existing.term != entry.term {
                            if let Some(tail) = self.log.get(pos..) {
                                for dropped in tail {
                                    if matches!(
                                        dropped.command,
                                        Command::ConfigJoint { .. } | Command::ConfigFinal { .. }
                                    ) {
                                        effects.push(NodeEffect::ConfigRolledBack {
                                            node: self.id,
                                            index: dropped.index,
                                        });
                                    }
                                }
                            }
                            self.log.truncate(pos);
                            config_changed = true;
                            if self.can_append_log() {
                                self.log.push(entry.clone());
                            }
                        }
                    } else if pos == self.log.len() && self.can_append_log() {
                        if matches!(
                            entry.command,
                            Command::ConfigJoint { .. } | Command::ConfigFinal { .. }
                        ) {
                            config_changed = true;
                        }
                        self.log.push(entry.clone());
                    }
                }
                if config_changed {
                    self.recompute_config_from_log();
                }

                let last_new_index = prev_log_index
                    .saturating_add(entries.len() as u64)
                    .min(self.last_log_index());
                if leader_commit > self.commit_index {
                    let old_commit = self.commit_index;
                    let new_commit = leader_commit.min(last_new_index);
                    if new_commit > old_commit {
                        self.commit_index = new_commit;
                        self.emit_committed_entries(old_commit, new_commit, effects);
                        self.apply_committed_entries(flags, effects);
                    }
                }

                outbox.push(OutboundRpc {
                    from: self.id,
                    to: from,
                    payload: RpcPayload::AppendEntriesResp {
                        term: self.current_term,
                        success: true,
                        match_index: self.snapshot_last_index.max(last_new_index),
                        conflict_term: 0,
                        conflict_index: 0,
                        send_local_milli,
                        read_ctx,
                    },
                });
            }
            RpcPayload::AppendEntriesResp {
                term,
                success,
                match_index,
                conflict_term,
                conflict_index,
                send_local_milli,
                read_ctx,
            } => {
                if term > self.current_term {
                    self.step_down(term, flags, rng, effects);
                    return;
                }
                if self.role != Role::Leader || term != self.current_term {
                    return;
                }

                // Ongaro §6.2 & §6.4: Any same-term AppendEntriesResp proves peer liveness,
                // advances LeaseRead quorum timestamp, and confirms ReadIndex context.
                self.peer_last_ack_milli
                    .insert(from, self.local_clock_milli);
                self.peer_acked_send_milli
                    .entry(from)
                    .and_modify(|prev| *prev = (*prev).max(send_local_milli))
                    .or_insert(send_local_milli);
                if let Some(ctx) = read_ctx {
                    self.acked_read_ctx
                        .entry(from)
                        .and_modify(|prev| *prev = (*prev).max(ctx))
                        .or_insert(ctx);
                }
                self.update_leader_lease(flags);

                if success {
                    let prev_match = self.match_index.get(&from).copied().unwrap_or(0);
                    if match_index > prev_match {
                        self.match_index.insert(from, match_index);
                        self.next_index.insert(from, match_index + 1);
                    }
                    self.advance_leader_commit_index(flags, rng, outbox, effects);
                    self.try_advance_pending_reconfig(flags, rng, outbox, effects);
                    self.maybe_complete_transfer_catchup(from, outbox, effects);
                } else {
                    // Guard backtracking against stale out-of-order rejections.
                    let cur_match = self.match_index.get(&from).copied().unwrap_or(0);
                    let cur_next = self
                        .next_index
                        .get(&from)
                        .copied()
                        .unwrap_or(self.last_log_index() + 1);
                    let mut new_next = if conflict_term > 0 {
                        if let Some(last_with_term) =
                            self.log.iter().rev().find(|e| e.term == conflict_term)
                        {
                            last_with_term.index + 1
                        } else {
                            conflict_index.max(1)
                        }
                    } else {
                        conflict_index.max(1)
                    };
                    new_next = new_next.max(cur_match + 1).min(cur_next);
                    self.next_index.insert(from, new_next);
                }

                self.try_resolve_pending_reads(effects);
            }
            RpcPayload::InstallSnapshotReq {
                term,
                leader_id,
                last_included_index,
                last_included_term,
                chunk_index,
                total_chunks,
                entries,
                snapshot_config,
                snapshot_digest,
                done: _,
            } => {
                if term < self.current_term
                    || total_chunks == 0
                    || total_chunks > MAX_SNAPSHOT_CHUNKS
                    || chunk_index >= total_chunks
                    || last_included_index == 0
                {
                    outbox.push(OutboundRpc {
                        from: self.id,
                        to: from,
                        payload: RpcPayload::InstallSnapshotResp {
                            term: self.current_term,
                            last_included_index,
                            chunk_index,
                            accepted: false,
                            next_expected_offset: 0,
                            received_chunks_mask: 0,
                            snapshot_complete: false,
                        },
                    });
                    return;
                }

                if term > self.current_term || self.role != Role::Follower {
                    self.step_down(term, flags, rng, effects);
                } else {
                    self.reset_election_timer(flags, rng);
                }
                self.leader_id = Some(leader_id);
                self.last_leader_contact_milli = Some(self.local_clock_milli);

                // Never roll back newer committed or compacted state.
                if last_included_index <= self.commit_index
                    || last_included_index <= self.snapshot_last_index
                {
                    outbox.push(OutboundRpc {
                        from: self.id,
                        to: from,
                        payload: RpcPayload::InstallSnapshotResp {
                            term: self.current_term,
                            last_included_index,
                            chunk_index,
                            accepted: true,
                            next_expected_offset: total_chunks,
                            received_chunks_mask: full_mask(total_chunks),
                            snapshot_complete: true,
                        },
                    });
                    return;
                }

                // Stale reordered chunk guard: preserve newer staged snapshot intact.
                if let Some(staged) = &self.incoming_snapshot {
                    if staged.last_included_index > last_included_index {
                        outbox.push(OutboundRpc {
                            from: self.id,
                            to: from,
                            payload: RpcPayload::InstallSnapshotResp {
                                term: self.current_term,
                                last_included_index: staged.last_included_index,
                                chunk_index,
                                accepted: false,
                                next_expected_offset: staged.next_expected_offset(),
                                received_chunks_mask: staged.received_mask,
                                snapshot_complete: false,
                            },
                        });
                        return;
                    }
                }

                let need_fresh = match &self.incoming_snapshot {
                    None => true,
                    Some(staged) => staged.last_included_index < last_included_index,
                };
                if need_fresh {
                    self.incoming_snapshot = Some(IncomingSnapshot {
                        last_included_index,
                        last_included_term,
                        total_chunks,
                        snapshot_config: snapshot_config.clone(),
                        snapshot_digest: snapshot_digest.clone(),
                        chunks: Vec::new(),
                        received_mask: 0,
                    });
                }

                let mismatch = self.incoming_snapshot.as_ref().is_some_and(|staged| {
                    staged.total_chunks != total_chunks
                        || staged.last_included_term != last_included_term
                        || staged.snapshot_digest != snapshot_digest
                });
                if mismatch {
                    self.incoming_snapshot = None;
                    outbox.push(OutboundRpc {
                        from: self.id,
                        to: from,
                        payload: RpcPayload::InstallSnapshotResp {
                            term: self.current_term,
                            last_included_index,
                            chunk_index,
                            accepted: false,
                            next_expected_offset: 0,
                            received_chunks_mask: 0,
                            snapshot_complete: false,
                        },
                    });
                    return;
                }

                let (complete, next_offset, recv_mask) =
                    if let Some(staged) = self.incoming_snapshot.as_mut() {
                        if !staged.chunks.iter().any(|(idx, _)| *idx == chunk_index) {
                            staged.chunks.push((chunk_index, entries));
                        }
                        if let Some(bit) = 1u64.checked_shl(chunk_index) {
                            staged.received_mask |= bit;
                        }
                        let is_done = staged.received_mask == full_mask(total_chunks);
                        (is_done, staged.next_expected_offset(), staged.received_mask)
                    } else {
                        (false, 0, 0)
                    };

                if !complete {
                    outbox.push(OutboundRpc {
                        from: self.id,
                        to: from,
                        payload: RpcPayload::InstallSnapshotResp {
                            term: self.current_term,
                            last_included_index,
                            chunk_index,
                            accepted: true,
                            next_expected_offset: next_offset,
                            received_chunks_mask: recv_mask,
                            snapshot_complete: false,
                        },
                    });
                    return;
                }

                let Some(mut staged) = self.incoming_snapshot.take() else {
                    return;
                };
                staged.chunks.sort_unstable_by_key(|(idx, _)| *idx);
                let mut new_kv = BTreeMap::new();
                for (_, chunk_entries) in &staged.chunks {
                    for (k, v) in chunk_entries {
                        new_kv.insert(k.clone(), *v);
                    }
                }
                let actual_digest = canonical_snapshot_digest(
                    staged.last_included_index,
                    staged.last_included_term,
                    &new_kv,
                    &staged.snapshot_config,
                );
                if actual_digest != staged.snapshot_digest {
                    outbox.push(OutboundRpc {
                        from: self.id,
                        to: from,
                        payload: RpcPayload::InstallSnapshotResp {
                            term: self.current_term,
                            last_included_index,
                            chunk_index,
                            accepted: false,
                            next_expected_offset: 0,
                            received_chunks_mask: 0,
                            snapshot_complete: false,
                        },
                    });
                    return;
                }

                // Ongaro Fig. 13 #6–#7: retain matching suffix if boundary entry matches; else discard log.
                let keep_suffix =
                    self.term_at(staged.last_included_index) == Some(staged.last_included_term);
                if keep_suffix {
                    self.log.retain(|e| e.index > staged.last_included_index);
                } else {
                    self.log.clear();
                }

                self.snapshot_last_index = staged.last_included_index;
                self.snapshot_last_term = staged.last_included_term;
                self.snapshot_kv = new_kv.clone();
                self.snapshot_config = staged.snapshot_config;
                self.snapshot_last_config_index = staged.last_included_index;
                self.kv_store = new_kv;
                self.commit_index = self.commit_index.max(staged.last_included_index);
                self.last_applied = self.last_applied.max(staged.last_included_index);
                self.recompute_config_from_log();

                effects.push(NodeEffect::SnapshotInstalled {
                    node: self.id,
                    last_included_index: staged.last_included_index,
                    last_included_term: staged.last_included_term,
                    snapshot_kv: self.snapshot_kv.clone(),
                });

                outbox.push(OutboundRpc {
                    from: self.id,
                    to: from,
                    payload: RpcPayload::InstallSnapshotResp {
                        term: self.current_term,
                        last_included_index: staged.last_included_index,
                        chunk_index,
                        accepted: true,
                        next_expected_offset: total_chunks,
                        received_chunks_mask: full_mask(total_chunks),
                        snapshot_complete: true,
                    },
                });
            }
            RpcPayload::InstallSnapshotResp {
                term,
                last_included_index,
                chunk_index: _,
                accepted,
                next_expected_offset: _,
                received_chunks_mask,
                snapshot_complete,
            } => {
                if term > self.current_term {
                    self.step_down(term, flags, rng, effects);
                    return;
                }
                if self.role != Role::Leader || term != self.current_term {
                    return;
                }
                // Count same-term InstallSnapshotResp as CheckQuorum liveness without modifying lease.
                self.peer_last_ack_milli
                    .insert(from, self.local_clock_milli);

                if snapshot_complete {
                    if self
                        .snapshot_transfers
                        .iter()
                        .any(|(p, tr)| *p == from && tr.last_included_index <= last_included_index)
                    {
                        self.snapshot_transfers.retain(|(p, _)| *p != from);
                    }
                    let prev_match = self.match_index.get(&from).copied().unwrap_or(0);
                    let new_match = prev_match.max(last_included_index);
                    self.match_index.insert(from, new_match);
                    let cur_next = self.next_index.get(&from).copied().unwrap_or(1);
                    self.next_index
                        .insert(from, cur_next.max(new_match.saturating_add(1)));
                    self.advance_leader_commit_index(flags, rng, outbox, effects);
                    self.try_advance_pending_reconfig(flags, rng, outbox, effects);
                    self.maybe_complete_transfer_catchup(from, outbox, effects);
                    if self.role == Role::Leader {
                        let active_ctx = self.pending_reads.last().map(|r| r.read_ctx);
                        let updated_next = self.next_index.get(&from).copied().unwrap_or(1);
                        if self.snapshot_last_index > 0 && updated_next <= self.snapshot_last_index
                        {
                            self.send_install_snapshot_to(from, flags, outbox);
                        } else {
                            self.send_append_entries_to(from, active_ctx, outbox);
                        }
                    }
                } else if !accepted {
                    if self
                        .snapshot_transfers
                        .iter()
                        .any(|(p, tr)| *p == from && tr.last_included_index <= last_included_index)
                    {
                        self.snapshot_transfers.retain(|(p, _)| *p != from);
                    }
                } else if let Some((_, transfer)) =
                    self.snapshot_transfers.iter_mut().find(|(p, _)| *p == from)
                {
                    if transfer.last_included_index == last_included_index {
                        // Replace mask with follower's reported progress so wipes retransmit cleanly.
                        transfer.acked_mask = received_chunks_mask;
                    }
                }
            }
            RpcPayload::TimeoutNowReq {
                term,
                from_leader: _,
            } => {
                // Ongaro §3.10: Equal-term voter immediately initiates a single-round transfer
                // election without waiting for election timeout or PreVote.
                if term == self.current_term
                    && self.config.is_voter(self.id)
                    && self.role != Role::Leader
                {
                    self.start_election_with_mode(true, flags, rng, outbox, effects);
                }
            }
        }
    }

    fn update_leader_lease(&mut self, flags: &RaftFlags) {
        if self.lease_revoked_for_term {
            self.lease_until_local = 0;
            return;
        }
        self.peer_acked_send_milli
            .insert(self.id, self.local_clock_milli);
        let quorum_send = self.config.quorum_value(&self.peer_acked_send_milli);
        if quorum_send > 0 {
            let candidate_until =
                quorum_send.saturating_add(flags.lease_duration.saturating_mul(1_000));
            self.lease_until_local = self.lease_until_local.max(candidate_until);
        }
    }

    fn advance_leader_commit_index(
        &mut self,
        flags: &RaftFlags,
        rng: &mut SplitMix64,
        outbox: &mut Vec<OutboundRpc>,
        effects: &mut Vec<NodeEffect>,
    ) {
        if self.role != Role::Leader {
            return;
        }
        let mut replicated = self.match_index.clone();
        replicated.insert(self.id, self.last_log_index());
        let candidate_n = self.config.quorum_value(&replicated);

        // Figure 8 commit rule (§5.4.2): ONLY commit if log[N].term == self.current_term!
        if candidate_n > self.commit_index && self.term_at(candidate_n) == Some(self.current_term) {
            let old_commit = self.commit_index;
            self.commit_index = candidate_n;
            self.emit_committed_entries(old_commit, candidate_n, effects);
            self.apply_committed_entries(flags, effects);

            // Joint consensus phase 2: once C_{old,new} commits, propose C_new automatically.
            if self.maybe_propose_config_final() {
                self.advance_leader_commit_index(flags, rng, outbox, effects);
                let active_ctx = self.pending_reads.last().map(|r| r.read_ctx);
                self.broadcast_append_entries(flags, active_ctx, outbox);
            }

            // Ongaro §4.3: Once C_new commits and leader is no longer a voter, optionally hand off
            // via lease-safe TimeoutNow before stepping down cleanly.
            if !self.config.is_joint()
                && !self.config.is_voter(self.id)
                && self.last_config_log_index() <= self.commit_index
            {
                if flags.transfer_leadership_on_stepdown {
                    if let Some(best_voter) = self
                        .config
                        .all_voters()
                        .into_iter()
                        .filter(|&v| v != self.id)
                        .max_by_key(|v| {
                            (
                                self.match_index.get(v).copied().unwrap_or(0),
                                std::cmp::Reverse(v.0),
                            )
                        })
                    {
                        self.emit_timeout_now(best_voter, outbox, effects);
                    }
                }
                self.step_down(self.current_term, flags, rng, effects);
            }
        }
    }

    fn emit_committed_entries(
        &self,
        old_commit: u64,
        new_commit: u64,
        effects: &mut Vec<NodeEffect>,
    ) {
        let mut newly = Vec::new();
        for idx in old_commit.saturating_add(1)..=new_commit {
            if let Some(entry) = self.entry_at(idx) {
                newly.push(entry.clone());
            }
        }
        if !newly.is_empty() {
            effects.push(NodeEffect::EntriesCommitted {
                node: self.id,
                entries: newly,
            });
        }
    }

    fn apply_committed_entries(&mut self, flags: &RaftFlags, effects: &mut Vec<NodeEffect>) {
        while self.last_applied < self.commit_index {
            let next_idx = self.last_applied.saturating_add(1);
            let entry = match self.entry_at(next_idx) {
                Some(e) => e.clone(),
                None => break,
            };
            self.last_applied = next_idx;
            match entry.command.clone() {
                Command::NoOp | Command::ConfigJoint { .. } | Command::ConfigFinal { .. } => {}
                Command::Put {
                    key,
                    value,
                    client_op_id,
                } => {
                    self.kv_store.insert(key, value);
                    if self.pending_writes.remove(&next_idx) == Some(client_op_id) {
                        effects.push(NodeEffect::ClientWriteCompleted {
                            op_id: client_op_id,
                            committed_index: next_idx,
                            value: Some(value),
                            cas_ok: None,
                        });
                    }
                }
                Command::Cas {
                    key,
                    expected,
                    new_value,
                    client_op_id,
                } => {
                    let cur = self.kv_store.get(&key).copied();
                    let ok = cur == expected;
                    if ok {
                        self.kv_store.insert(key, new_value);
                    }
                    if self.pending_writes.remove(&next_idx) == Some(client_op_id) {
                        effects.push(NodeEffect::ClientWriteCompleted {
                            op_id: client_op_id,
                            committed_index: next_idx,
                            value: None,
                            cas_ok: Some(ok),
                        });
                    }
                }
            }
            effects.push(NodeEffect::EntryApplied {
                node: self.id,
                entry,
            });
            if flags.snapshot_threshold > 0
                && self.last_applied.saturating_sub(self.snapshot_last_index)
                    >= flags.snapshot_threshold
            {
                self.compact_to_applied(effects);
            }
        }
    }

    fn try_resolve_pending_reads(&mut self, effects: &mut Vec<NodeEffect>) {
        if self.role != Role::Leader || self.pending_reads.is_empty() {
            return;
        }
        let mut remaining = Vec::with_capacity(self.pending_reads.len());
        for read in self.pending_reads.drain(..) {
            let mut acks = BTreeSet::new();
            if self.config.is_voter(self.id) {
                acks.insert(self.id);
            }
            for (&peer, &ctx) in &self.acked_read_ctx {
                if ctx >= read.read_ctx {
                    acks.insert(peer);
                }
            }
            if self.config.has_quorum(&acks) && self.last_applied >= read.read_index {
                let value = self.kv_store.get(&read.key).copied();
                effects.push(NodeEffect::ClientReadCompleted {
                    op_id: read.op_id,
                    value,
                });
            } else {
                remaining.push(read);
            }
        }
        self.pending_reads = remaining;
    }

    /// Produces a compact summary for tick-by-tick UI scrubbing.
    pub fn summary(&self) -> NodeSummary {
        let election_progress_pct = if self.crashed || self.role == Role::Leader {
            0
        } else {
            let span = self
                .election_deadline_milli
                .saturating_sub(self.election_start_milli);
            if span == 0 {
                100
            } else {
                let elapsed = self
                    .local_clock_milli
                    .saturating_sub(self.election_start_milli)
                    .min(span);
                u8::try_from((elapsed.saturating_mul(100)) / span).unwrap_or(100)
            }
        };
        NodeSummary {
            id: self.id,
            role: self.role,
            current_term: self.current_term,
            commit_index: self.commit_index,
            last_applied: self.last_applied,
            log_len: self.last_log_index(),
            leader_id: self.leader_id,
            crashed: self.crashed,
            clock_rate_milli: self.clock_rate_milli,
            is_joint: self.config.is_joint(),
            is_learner: !self.config.is_voter(self.id),
            election_progress_pct,
            snapshot_last_index: self.snapshot_last_index,
            snapshot_last_term: self.snapshot_last_term,
        }
    }

    /// Produces a complete inspection snapshot of this node's persistent & volatile state.
    pub fn detail(&self) -> NodeDetail {
        NodeDetail {
            id: self.id,
            role: self.role,
            current_term: self.current_term,
            voted_for: self.voted_for,
            leader_id: self.leader_id,
            commit_index: self.commit_index,
            last_applied: self.last_applied,
            crashed: self.crashed,
            clock_rate_milli: self.clock_rate_milli,
            local_clock_milli: self.local_clock_milli,
            lease_until_local: self.lease_until_local,
            config: self.config.clone(),
            log: self.log.clone(),
            kv_store: self.kv_store.clone(),
            snapshot_last_index: self.snapshot_last_index,
            snapshot_last_term: self.snapshot_last_term,
            snapshot_kv_count: u32::try_from(self.snapshot_kv.len()).unwrap_or(u32::MAX),
        }
    }
}
