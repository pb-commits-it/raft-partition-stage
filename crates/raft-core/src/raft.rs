//! Ongaro Raft consensus node state machine (`PreVote`, `CheckQuorum`, `ReadIndex`,
//! `LeaseRead`, Joint Consensus `C_old -> C_{old,new} -> C_new`, Figure 8 commit rule,
//! and crash/restart persistence).

use crate::model::{
    ClusterConfig, Command, LogEntry, NodeDetail, NodeId, NodeSummary, RaftFlags, ReadMode, Role,
    RpcPayload, MAX_LOG_LEN,
};
use crate::rng::SplitMix64;
use std::collections::{BTreeMap, BTreeSet};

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
    initial_voters: Vec<NodeId>,

    // Persistent state (survives CrashNode / RestartNode)
    pub current_term: u64,
    pub voted_for: Option<NodeId>,
    pub log: Vec<LogEntry>,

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
            initial_voters: initial_voters.to_vec(),
            current_term: 0,
            voted_for: None,
            log: Vec::new(),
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
        };
        node.reset_election_timer(flags, rng);
        node
    }

    /// Returns the index of the last entry in `self.log` (or `0` if empty).
    pub fn last_log_index(&self) -> u64 {
        self.log.last().map_or(0, |e| e.index)
    }

    /// Returns the term of the last entry in `self.log` (or `0` if empty).
    pub fn last_log_term(&self) -> u64 {
        self.log.last().map_or(0, |e| e.term)
    }

    /// Returns the term at 1-indexed `index` (`0` for sentinel index 0, `None` if out of bounds).
    pub fn term_at(&self, index: u64) -> Option<u64> {
        if index == 0 {
            return Some(0);
        }
        usize::try_from(index - 1)
            .ok()
            .and_then(|i| self.log.get(i))
            .map(|e| e.term)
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
        self.config = ClusterConfig::simple(self.initial_voters.iter().copied(), self.total_nodes);
    }

    fn last_config_log_index(&self) -> u64 {
        for entry in self.log.iter().rev() {
            if matches!(
                entry.command,
                Command::ConfigJoint { .. } | Command::ConfigFinal { .. }
            ) {
                return entry.index;
            }
        }
        0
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
        if was_leader {
            self.abort_pending_leader_ops(effects);
        }
        self.reset_election_timer(flags, rng);
    }

    /// Simulates an abrupt node crash: drops volatile state while preserving persistent
    /// `{current_term, voted_for, log}`.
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
        self.last_leader_contact_milli = None;
    }

    /// Restarts a previously crashed node, restoring volatile config from persistent log.
    pub fn restart(&mut self, flags: &RaftFlags, rng: &mut SplitMix64) {
        if !self.crashed {
            return;
        }
        self.crashed = false;
        self.role = Role::Follower;
        self.leader_id = None;
        self.commit_index = 0;
        self.last_applied = 0;
        self.kv_store.clear();
        self.last_leader_contact_milli = None;
        self.recompute_config_from_log();
        self.reset_election_timer(flags, rng);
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

                // Periodic heartbeats / replication
                if self.local_clock_milli >= self.next_heartbeat_milli {
                    self.next_heartbeat_milli = self
                        .local_clock_milli
                        .saturating_add(flags.heartbeat_interval.saturating_mul(1_000));
                    let active_ctx = self.pending_reads.last().map(|r| r.read_ctx);
                    self.broadcast_append_entries(active_ctx, outbox);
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
        self.current_term = self.current_term.saturating_add(1);
        self.role = Role::Candidate;
        self.leader_id = None;
        self.voted_for = Some(self.id);
        self.pre_votes.clear();
        self.votes_received.clear();
        self.votes_received.insert(self.id);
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
        self.acked_read_ctx.clear();
        self.peer_last_ack_milli.clear();
        self.peer_acked_send_milli.clear();
        self.pending_reads.clear();
        self.pending_writes.clear();

        self.current_term_first_index = self.last_log_index().saturating_add(1);
        // Ongaro §4.3 & §8: Always append a NoOp when enabled OR when an uncommitted config
        // transition exists so joint consensus cannot stall waiting for a current-term commit.
        let needs_config_noop = self.last_config_log_index() > self.commit_index;
        if (flags.append_noop_on_election || needs_config_noop) && self.log.len() < MAX_LOG_LEN {
            let idx = self.last_log_index() + 1;
            self.log.push(LogEntry {
                index: idx,
                term: self.current_term,
                command: Command::NoOp,
            });
        }

        // Ongaro §4.3: If newly elected leader inherited a committed joint config with no C_new,
        // automatically propose C_new immediately.
        self.maybe_propose_config_final();

        let next_idx = self.last_log_index() + 1;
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
        self.broadcast_append_entries(None, outbox);
    }

    fn init_missing_peer_indices(&mut self) {
        let next_idx = self.last_log_index() + 1;
        for member in self.config.all_members() {
            if member == self.id {
                continue;
            }
            self.next_index.entry(member).or_insert(next_idx);
            self.match_index.entry(member).or_insert(0);
        }
    }

    fn broadcast_append_entries(&mut self, read_ctx: Option<u64>, outbox: &mut Vec<OutboundRpc>) {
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
            self.send_append_entries_to(peer, read_ctx, outbox);
        }
    }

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
            .unwrap_or(self.last_log_index() + 1)
            .max(1);
        let prev_log_index = next_idx - 1;
        let prev_log_term = self.term_at(prev_log_index).unwrap_or(0);
        let start = usize::try_from(prev_log_index).unwrap_or(self.log.len());
        let entries = if start < self.log.len() {
            self.log[start..].to_vec()
        } else {
            Vec::new()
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
        if self.crashed || self.role != Role::Leader || self.log.len() >= MAX_LOG_LEN {
            return false;
        }
        let idx = self.last_log_index() + 1;
        self.log.push(LogEntry {
            index: idx,
            term: self.current_term,
            command,
        });
        self.pending_writes.insert(idx, op_id);
        self.advance_leader_commit_index(flags, rng, outbox, effects);
        let active_ctx = self.pending_reads.last().map(|r| r.read_ctx);
        self.broadcast_append_entries(active_ctx, outbox);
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
                if committed_current_term && self.local_clock_milli <= self.lease_until_local {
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
                self.broadcast_append_entries(Some(ctx), outbox);
                self.try_resolve_pending_reads(effects);
                true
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
        if self.crashed || self.role != Role::Leader || self.log.len() >= MAX_LOG_LEN {
            return false;
        }
        // Reject overlapping config changes or before a current-term entry commits.
        if self.config.is_joint() {
            return false;
        }
        if self.last_config_log_index() > self.commit_index {
            return false;
        }
        if self.term_at(self.commit_index) != Some(self.current_term) {
            return false;
        }
        let c_old_vec: Vec<NodeId> = self.config.c_old.iter().copied().collect();
        let c_new_set: BTreeSet<NodeId> = new_voters.iter().copied().collect();
        if c_new_set.is_empty() {
            return false;
        }
        let c_new_vec: Vec<NodeId> = c_new_set.iter().copied().collect();
        let idx = self.last_log_index() + 1;
        self.log.push(LogEntry {
            index: idx,
            term: self.current_term,
            command: Command::ConfigJoint {
                c_old: c_old_vec,
                c_new: c_new_vec,
            },
        });
        self.recompute_config_from_log();
        self.init_missing_peer_indices();
        self.advance_leader_commit_index(flags, rng, outbox, effects);
        let active_ctx = self.pending_reads.last().map(|r| r.read_ctx);
        self.broadcast_append_entries(active_ctx, outbox);
        true
    }

    fn maybe_propose_config_final(&mut self) -> bool {
        if self.role != Role::Leader || !self.config.is_joint() || self.log.len() >= MAX_LOG_LEN {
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
        let idx = self.last_log_index() + 1;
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
            } => {
                // Ongaro §6.2: Under CheckQuorum, ignore RequestVote while leader lease holds.
                if flags.check_quorum && self.within_leader_lease(flags) {
                    return;
                }
                if term > self.current_term {
                    if self.role == Role::Leader {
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
                                conflict_index: self.last_log_index() + 1,
                                send_local_milli,
                                read_ctx,
                            },
                        });
                        return;
                    }
                    Some(existing_term) if existing_term != prev_log_term => {
                        // Find first index in our log with `existing_term`
                        let mut conflict_index = prev_log_index;
                        while conflict_index > 1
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
                    let pos = match usize::try_from(entry.index.saturating_sub(1)) {
                        Ok(p) => p,
                        Err(_) => break,
                    };
                    if let Some(existing) = self.log.get(pos) {
                        if existing.term != entry.term {
                            self.log.truncate(pos);
                            config_changed = true;
                            if self.log.len() < MAX_LOG_LEN {
                                self.log.push(entry.clone());
                            }
                        }
                    } else if self.log.len() < MAX_LOG_LEN {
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

                let last_new_index = prev_log_index.saturating_add(entries.len() as u64);
                if leader_commit > self.commit_index {
                    self.commit_index = leader_commit.min(last_new_index);
                    self.apply_committed_entries(effects);
                }

                outbox.push(OutboundRpc {
                    from: self.id,
                    to: from,
                    payload: RpcPayload::AppendEntriesResp {
                        term: self.current_term,
                        success: true,
                        match_index: last_new_index,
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
        }
    }

    fn update_leader_lease(&mut self, flags: &RaftFlags) {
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
            self.commit_index = candidate_n;
            self.apply_committed_entries(effects);

            // Joint consensus phase 2: once C_{old,new} commits, propose C_new automatically.
            if self.maybe_propose_config_final() {
                self.advance_leader_commit_index(flags, rng, outbox, effects);
                let active_ctx = self.pending_reads.last().map(|r| r.read_ctx);
                self.broadcast_append_entries(active_ctx, outbox);
            }

            // Ongaro §4.3: Once C_new commits and leader is no longer a voter, step down cleanly.
            if !self.config.is_joint()
                && !self.config.is_voter(self.id)
                && self.last_config_log_index() <= self.commit_index
            {
                self.step_down(self.current_term, flags, rng, effects);
            }
        }
    }

    fn apply_committed_entries(&mut self, effects: &mut Vec<NodeEffect>) {
        while self.last_applied < self.commit_index {
            let next_idx = self.last_applied + 1;
            let pos = match usize::try_from(next_idx - 1) {
                Ok(p) => p,
                Err(_) => break,
            };
            let entry = match self.log.get(pos) {
                Some(e) => e.clone(),
                None => break,
            };
            self.last_applied = next_idx;
            match entry.command {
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
        }
    }
}
