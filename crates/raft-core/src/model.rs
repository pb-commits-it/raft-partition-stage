//! Core data models for Raft consensus, joint consensus, asymmetric links, and trace snapshots.

use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

/// Maximum ticks permitted in a single simulation run.
pub const MAX_TICKS: u64 = 400;
/// Maximum scheduled events permitted in a scenario specification.
pub const MAX_EVENTS: usize = 128;
/// Maximum log entries permitted per node to bound memory and runtime.
pub const MAX_LOG_LEN: usize = 512;
/// Maximum register key length in bytes.
pub const MAX_KEY_LEN: usize = 32;
/// Maximum link propagation delay in ticks.
pub const MAX_DELAY_TICKS: u64 = 50;
/// Maximum link jitter in ticks.
pub const MAX_JITTER_TICKS: u64 = 20;
/// Maximum node clock rate in milli-ticks per global tick (4.0x).
pub const MAX_CLOCK_RATE_MILLI: u32 = 4_000;
/// Maximum JavaScript IEEE-754 exact unsigned integer (`2^53 - 1`) for lossless JSON/URL parity.
pub const MAX_SAFE_U64: u64 = 9_007_199_254_740_991;
/// Maximum signed safe integer (`2^53 - 1`) for lossless JSON/URL register values.
pub const MAX_SAFE_I64: i64 = 9_007_199_254_740_991;
/// Minimum signed safe integer (`-(2^53 - 1)`) for lossless JSON/URL register values.
pub const MIN_SAFE_I64: i64 = -9_007_199_254_740_991;
/// Maximum logical Raft timer value in ticks (prevents overflow when scaling to milli-ticks).
pub const MAX_TIMER_TICKS: u64 = 1_000;
/// Maximum automatic log-compaction snapshot threshold in entries.
pub const MAX_SNAPSHOT_THRESHOLD: u64 = 128;
/// Maximum key-value entries carried per `InstallSnapshot` chunk.
pub const MAX_SNAPSHOT_CHUNK_ENTRIES: u64 = 64;
/// Maximum total chunks allowed for a single snapshot transfer (64-bit ack bitmap).
pub const MAX_SNAPSHOT_CHUNKS: u32 = 64;
/// Maximum logical log index across compacted and uncompacted entries.
pub const MAX_LOGICAL_LOG_INDEX: u64 = 4_096;

/// Zero-indexed cluster node identifier (`0..5`, displayed as `A..E`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct NodeId(pub u8);

impl NodeId {
    /// Human-readable single-letter cluster label (`A`..`E`).
    pub fn label(self) -> &'static str {
        match self.0 {
            0 => "A",
            1 => "B",
            2 => "C",
            3 => "D",
            4 => "E",
            _ => "?",
        }
    }
}

impl fmt::Display for NodeId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.label())
    }
}

/// Consensus role of a Raft server.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum Role {
    Follower,
    PreCandidate,
    Candidate,
    Leader,
}

/// Client read consistency strategy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ReadMode {
    /// Serves local KV state immediately without quorum confirmation (unsafe under partitions).
    StaleLocal,
    /// Serves local KV state while monotonic leader lease holds (requires leader-lease vote
    /// rejection via `check_quorum` or `pre_vote` plus bounded clock drift; unsafe under clock skew).
    LeaseRead,
    /// Confirms leadership via a quorum heartbeat round and waits for `last_applied >= read_index`.
    ReadIndex,
}

fn default_snapshot_chunk_entries() -> u64 {
    2
}

fn default_clock_drift_bound_milli() -> u32 {
    1_000
}

/// Configurable Raft protocol flags and timers (in logical ticks).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct RaftFlags {
    pub pre_vote: bool,
    pub check_quorum: bool,
    pub read_mode: ReadMode,
    pub append_noop_on_election: bool,
    pub election_timeout_min: u64,
    pub election_timeout_max: u64,
    pub heartbeat_interval: u64,
    pub lease_duration: u64,
    #[serde(default)]
    pub snapshot_threshold: u64,
    #[serde(default = "default_snapshot_chunk_entries")]
    pub snapshot_chunk_entries: u64,
    #[serde(default)]
    pub require_learner_catchup: bool,
    #[serde(default)]
    pub transfer_leadership_on_stepdown: bool,
    /// Relative clock-drift safety margin (`1000` = 1.0x, `1500` = 1.5x, `2000` = 2.0x).
    /// Bounds relative rate divergence between the lease holder and voters.
    #[serde(default = "default_clock_drift_bound_milli")]
    pub clock_drift_bound_milli: u32,
}

impl RaftFlags {
    /// Computes the effective leader lease window in local milli-ticks adjusted by the
    /// configured relative clock-drift bound (`lease_duration * 1_000_000 / bound`).
    pub fn effective_lease_milli(&self) -> u64 {
        self.lease_duration.saturating_mul(1_000_000)
            / u64::from(self.clock_drift_bound_milli.max(1_000))
    }
}

impl Default for RaftFlags {
    fn default() -> Self {
        Self {
            pre_vote: false,
            check_quorum: false,
            read_mode: ReadMode::ReadIndex,
            append_noop_on_election: true,
            election_timeout_min: 15,
            election_timeout_max: 28,
            heartbeat_interval: 5,
            lease_duration: 12,
            snapshot_threshold: 0,
            snapshot_chunk_entries: 2,
            require_learner_catchup: false,
            transfer_leadership_on_stepdown: false,
            clock_drift_bound_milli: 1_000,
        }
    }
}

/// Joint-consensus cluster membership configuration (Ongaro PhD §4.3).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterConfig {
    pub c_old: BTreeSet<NodeId>,
    pub c_new: Option<BTreeSet<NodeId>>,
    pub learners: BTreeSet<NodeId>,
}

impl ClusterConfig {
    /// Creates a simple non-joint configuration with voters and non-voting learners.
    pub fn simple(voters: impl IntoIterator<Item = NodeId>, total_nodes: u8) -> Self {
        let c_old: BTreeSet<NodeId> = voters.into_iter().collect();
        let mut learners = BTreeSet::new();
        for i in 0..total_nodes {
            let id = NodeId(i);
            if !c_old.contains(&id) {
                learners.insert(id);
            }
        }
        Self {
            c_old,
            c_new: None,
            learners,
        }
    }

    /// Creates a joint configuration `C_{old,new}` keeping non-voters as learners.
    pub fn joint(c_old: BTreeSet<NodeId>, c_new: BTreeSet<NodeId>, total_nodes: u8) -> Self {
        let mut learners = BTreeSet::new();
        for i in 0..total_nodes {
            let id = NodeId(i);
            if !c_old.contains(&id) && !c_new.contains(&id) {
                learners.insert(id);
            }
        }
        Self {
            c_old,
            c_new: Some(c_new),
            learners,
        }
    }

    /// Returns true if the cluster is currently in a joint `C_{old,new}` configuration.
    pub fn is_joint(&self) -> bool {
        self.c_new.is_some()
    }

    /// Returns true if `node` has voting rights in `c_old` or `c_new`.
    pub fn is_voter(&self, node: NodeId) -> bool {
        self.c_old.contains(&node)
            || self
                .c_new
                .as_ref()
                .is_some_and(|new_set| new_set.contains(&node))
    }

    /// Returns the union of all voting nodes (`c_old ∪ c_new`).
    pub fn all_voters(&self) -> BTreeSet<NodeId> {
        let mut all = self.c_old.clone();
        if let Some(ref new_set) = self.c_new {
            all.extend(new_set.iter().copied());
        }
        all
    }

    /// Returns all cluster members including voters and non-voting learners.
    pub fn all_members(&self) -> BTreeSet<NodeId> {
        let mut all = self.all_voters();
        all.extend(self.learners.iter().copied());
        all
    }

    /// Checks whether `acks` satisfies a majority in `c_old` AND (if joint) a majority in `c_new`.
    pub fn has_quorum(&self, acks: &BTreeSet<NodeId>) -> bool {
        let old_ok = Self::set_has_majority(&self.c_old, acks);
        if !old_ok {
            return false;
        }
        match &self.c_new {
            Some(new_set) => Self::set_has_majority(new_set, acks),
            None => true,
        }
    }

    fn set_has_majority(voters: &BTreeSet<NodeId>, acks: &BTreeSet<NodeId>) -> bool {
        if voters.is_empty() {
            return false;
        }
        let count = voters.intersection(acks).count();
        count * 2 > voters.len()
    }

    /// Computes the highest `u64` value acknowledged by a valid quorum (median threshold).
    /// Under joint consensus, returns `min(quorum_value(c_old), quorum_value(c_new))`.
    pub fn quorum_value(&self, values: &BTreeMap<NodeId, u64>) -> u64 {
        let old_val = Self::set_quorum_value(&self.c_old, values);
        match &self.c_new {
            Some(new_set) => old_val.min(Self::set_quorum_value(new_set, values)),
            None => old_val,
        }
    }

    fn set_quorum_value(voters: &BTreeSet<NodeId>, values: &BTreeMap<NodeId, u64>) -> u64 {
        if voters.is_empty() {
            return 0;
        }
        let mut vals: Vec<u64> = voters
            .iter()
            .map(|id| values.get(id).copied().unwrap_or(0))
            .collect();
        vals.sort_unstable_by(|a, b| b.cmp(a));
        let quorum_idx = voters.len() / 2;
        vals[quorum_idx]
    }
}

/// Replicated state-machine command stored in a Raft log entry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub enum Command {
    NoOp,
    Put {
        key: String,
        value: i64,
        client_op_id: u64,
    },
    Cas {
        key: String,
        expected: Option<i64>,
        new_value: i64,
        client_op_id: u64,
    },
    ConfigJoint {
        c_old: Vec<NodeId>,
        c_new: Vec<NodeId>,
    },
    ConfigFinal {
        voters: Vec<NodeId>,
    },
}

/// Single entry in a Raft node's replicated log (1-indexed).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct LogEntry {
    pub index: u64,
    pub term: u64,
    pub command: Command,
}

/// Raft RPC payload transmitted across the virtual network matrix.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub enum RpcPayload {
    PreVoteReq {
        term: u64,
        candidate_id: NodeId,
        last_log_index: u64,
        last_log_term: u64,
    },
    PreVoteResp {
        term: u64,
        vote_granted: bool,
    },
    RequestVoteReq {
        term: u64,
        candidate_id: NodeId,
        last_log_index: u64,
        last_log_term: u64,
        #[serde(default)]
        is_leadership_transfer: bool,
    },
    RequestVoteResp {
        term: u64,
        vote_granted: bool,
    },
    AppendEntriesReq {
        term: u64,
        leader_id: NodeId,
        prev_log_index: u64,
        prev_log_term: u64,
        entries: Vec<LogEntry>,
        leader_commit: u64,
        send_local_milli: u64,
        read_ctx: Option<u64>,
    },
    AppendEntriesResp {
        term: u64,
        success: bool,
        match_index: u64,
        conflict_term: u64,
        conflict_index: u64,
        send_local_milli: u64,
        read_ctx: Option<u64>,
    },
    InstallSnapshotReq {
        term: u64,
        leader_id: NodeId,
        last_included_index: u64,
        last_included_term: u64,
        chunk_index: u32,
        total_chunks: u32,
        entries: Vec<(String, i64)>,
        snapshot_config: ClusterConfig,
        snapshot_digest: String,
        done: bool,
    },
    InstallSnapshotResp {
        term: u64,
        last_included_index: u64,
        chunk_index: u32,
        accepted: bool,
        next_expected_offset: u32,
        received_chunks_mask: u64,
        snapshot_complete: bool,
    },
    TimeoutNowReq {
        term: u64,
        from_leader: NodeId,
    },
}

impl RpcPayload {
    /// Short display tag for traces and visualizations.
    pub fn kind_tag(&self) -> &'static str {
        match self {
            Self::PreVoteReq { .. } => "PreVoteReq",
            Self::PreVoteResp { .. } => "PreVoteResp",
            Self::RequestVoteReq { .. } => "RequestVoteReq",
            Self::RequestVoteResp { .. } => "RequestVoteResp",
            Self::AppendEntriesReq { entries, .. } => {
                if entries.is_empty() {
                    "Heartbeat"
                } else {
                    "AppendEntries"
                }
            }
            Self::AppendEntriesResp { .. } => "AppendResp",
            Self::InstallSnapshotReq { .. } => "InstallSnapshot",
            Self::InstallSnapshotResp { .. } => "InstallSnapshotResp",
            Self::TimeoutNowReq { .. } => "TimeoutNow",
        }
    }

    /// Returns the RPC's term field.
    pub fn term(&self) -> u64 {
        match self {
            Self::PreVoteReq { term, .. }
            | Self::PreVoteResp { term, .. }
            | Self::RequestVoteReq { term, .. }
            | Self::RequestVoteResp { term, .. }
            | Self::AppendEntriesReq { term, .. }
            | Self::AppendEntriesResp { term, .. }
            | Self::InstallSnapshotReq { term, .. }
            | Self::InstallSnapshotResp { term, .. }
            | Self::TimeoutNowReq { term, .. } => *term,
        }
    }

    /// Returns true if this message is an empty-entries `AppendEntriesReq` heartbeat.
    pub fn is_heartbeat(&self) -> bool {
        matches!(self, Self::AppendEntriesReq { entries, .. } if entries.is_empty())
    }
}

/// Directed link configuration for `(from -> to)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct LinkState {
    pub up: bool,
    pub drop_heartbeats_only: bool,
    pub delay_ticks: u64,
    pub jitter_ticks: u64,
    pub drop_rate_pct: u8,
}

impl Default for LinkState {
    fn default() -> Self {
        Self {
            up: true,
            drop_heartbeats_only: false,
            delay_ticks: 2,
            jitter_ticks: 0,
            drop_rate_pct: 0,
        }
    }
}

/// Final delivery outcome of a virtual network RPC message.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum MsgStatus {
    InFlight,
    Delivered,
    DroppedByLink,
    DroppedByHeartbeatFilter,
    DroppedByLossRate,
    DroppedByUser,
    DroppedNodeCrashed,
    DroppedByChunkFault,
}

/// Recorded network RPC trace entry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct MessageTrace {
    pub msg_id: u64,
    pub from: NodeId,
    pub to: NodeId,
    pub send_tick: u64,
    pub deliver_tick: u64,
    pub kind: String,
    pub term: u64,
    pub entry_count: u32,
    pub vote_granted: Option<bool>,
    pub success: Option<bool>,
    pub read_ctx: Option<u64>,
    pub status: MsgStatus,
    pub chunk_index: Option<u32>,
    pub total_chunks: Option<u32>,
    pub reordered: bool,
    pub duplicated: bool,
}

/// Kind of client register operation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub enum ClientOpKind {
    Put {
        value: i64,
    },
    Get,
    Cas {
        expected: Option<i64>,
        new_value: i64,
    },
}

/// Result value returned by a completed client operation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub enum ClientOutput {
    Ack(i64),
    Value(Option<i64>),
    CasOk(bool),
}

/// Lifecycle state of a client operation for display and Porcupine linearizability checking.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum ClientOpStatus {
    Pending,
    Completed,
    UncertainAborted,
    RejectedNotLeader,
    ReadAbortedNotLeader,
    ReadAbortedLeaseExpired,
}

/// Complete client operation history entry with strictly monotonic sequence numbers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ClientOpRecord {
    pub op_id: u64,
    pub key: String,
    pub kind: ClientOpKind,
    pub target_node: NodeId,
    pub invoke_tick: u64,
    pub invoke_seq: u64,
    pub return_tick: Option<u64>,
    pub return_seq: Option<u64>,
    pub status: ClientOpStatus,
    pub output: Option<ClientOutput>,
    pub appended_to_log: bool,
    pub committed_index: Option<u64>,
}

/// Scheduled external fault or client action injected at a specific simulation tick.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScheduledEvent {
    pub at_tick: u64,
    pub action: EventAction,
}

/// Action injected into the deterministic Raft cluster at `at_tick`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum EventAction {
    SetLink {
        from: NodeId,
        to: NodeId,
        up: bool,
        drop_heartbeats_only: bool,
        delay_ticks: u64,
        jitter_ticks: u64,
        drop_rate_pct: u8,
    },
    ClientPut {
        target: Option<NodeId>,
        key: String,
        value: i64,
    },
    ClientGet {
        target: Option<NodeId>,
        key: String,
    },
    ClientCas {
        target: Option<NodeId>,
        key: String,
        expected: Option<i64>,
        new_value: i64,
    },
    SetClockRate {
        node: NodeId,
        rate_milli: u32,
    },
    CrashNode {
        node: NodeId,
    },
    RestartNode {
        node: NodeId,
    },
    StartConfigChange {
        new_voters: Vec<NodeId>,
    },
    DropInFlightMsg {
        msg_id: u64,
    },
    TriggerSnapshot {
        node: NodeId,
    },
    SetSnapshotChunkFault {
        from: NodeId,
        to: NodeId,
        drop_chunk: Option<u32>,
        reorder_delay_ticks: u64,
        duplicate_chunk: Option<u32>,
    },
    TransferLeadership {
        target: NodeId,
    },
}

/// Complete deterministic input specification for a cluster simulation run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScenarioSpec {
    pub preset_id: String,
    pub node_count: u8,
    pub seed: u64,
    pub max_ticks: u64,
    pub flags: RaftFlags,
    pub initial_voters: Vec<NodeId>,
    pub events: Vec<ScheduledEvent>,
}

impl ScenarioSpec {
    /// Creates a standard scenario where all `node_count` nodes start as voters.
    pub fn new(node_count: u8, seed: u64, max_ticks: u64, flags: RaftFlags) -> Self {
        let initial_voters = (0..node_count).map(NodeId).collect();
        Self {
            preset_id: "custom".to_string(),
            node_count,
            seed,
            max_ticks,
            flags,
            initial_voters,
            events: Vec::new(),
        }
    }

    /// Validates all safety and resource bounds before execution.
    pub fn validate(&self) -> Result<(), String> {
        if self.node_count != 3 && self.node_count != 5 {
            return Err(format!(
                "node_count must be 3 or 5, got {}",
                self.node_count
            ));
        }
        if self.seed > MAX_SAFE_U64 {
            return Err(format!(
                "seed {} exceeds safe JS integer limit {MAX_SAFE_U64}",
                self.seed
            ));
        }
        if self.max_ticks == 0 || self.max_ticks > MAX_TICKS {
            return Err(format!(
                "max_ticks must be in 1..={MAX_TICKS}, got {}",
                self.max_ticks
            ));
        }
        if self.events.len() > MAX_EVENTS {
            return Err(format!(
                "events length {} exceeds maximum {MAX_EVENTS}",
                self.events.len()
            ));
        }
        if self.flags.election_timeout_min < 3
            || self.flags.election_timeout_min > self.flags.election_timeout_max
            || self.flags.election_timeout_max > MAX_TIMER_TICKS
            || self.flags.heartbeat_interval == 0
            || self.flags.heartbeat_interval >= self.flags.election_timeout_min
            || self.flags.lease_duration == 0
            || self.flags.lease_duration >= self.flags.election_timeout_min
        {
            return Err("invalid Raft timer configuration".to_string());
        }
        if self.flags.snapshot_threshold > MAX_SNAPSHOT_THRESHOLD {
            return Err(format!(
                "snapshot_threshold {} exceeds maximum {MAX_SNAPSHOT_THRESHOLD}",
                self.flags.snapshot_threshold
            ));
        }
        if self.flags.snapshot_chunk_entries == 0
            || self.flags.snapshot_chunk_entries > MAX_SNAPSHOT_CHUNK_ENTRIES
        {
            return Err(format!(
                "snapshot_chunk_entries must be in 1..={MAX_SNAPSHOT_CHUNK_ENTRIES}"
            ));
        }
        if self.flags.clock_drift_bound_milli < 1_000
            || self.flags.clock_drift_bound_milli > MAX_CLOCK_RATE_MILLI
        {
            return Err(format!(
                "clock_drift_bound_milli must be in 1000..={MAX_CLOCK_RATE_MILLI}"
            ));
        }
        if self.initial_voters.is_empty() {
            return Err("initial_voters cannot be empty".to_string());
        }
        for &v in &self.initial_voters {
            if v.0 >= self.node_count {
                return Err(format!("initial voter {} out of range", v.0));
            }
        }
        for ev in &self.events {
            if ev.at_tick > self.max_ticks {
                return Err(format!(
                    "event tick {} exceeds max_ticks {}",
                    ev.at_tick, self.max_ticks
                ));
            }
            validate_action(&ev.action, self.node_count)?;
        }
        Ok(())
    }

    /// Returns `true` iff this scenario enables any v0.2 protocol flags or events.
    /// Derived strictly from input specification fields so v0.1 digests remain stable.
    pub fn uses_v2_features(&self) -> bool {
        self.flags.snapshot_threshold != 0
            || self.flags.snapshot_chunk_entries != 2
            || self.flags.require_learner_catchup
            || self.flags.transfer_leadership_on_stepdown
            || self.flags.clock_drift_bound_milli != 1_000
            || self.events.iter().any(|ev| {
                matches!(
                    ev.action,
                    EventAction::TriggerSnapshot { .. }
                        | EventAction::SetSnapshotChunkFault { .. }
                        | EventAction::TransferLeadership { .. }
                )
            })
    }
}

/// Validates register key syntax (`^[A-Za-z0-9_-]{1,32}$`).
pub fn is_valid_key(key: &str) -> bool {
    !key.is_empty()
        && key.len() <= MAX_KEY_LEN
        && key
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

fn validate_action(action: &EventAction, node_count: u8) -> Result<(), String> {
    match action {
        EventAction::SetLink {
            from,
            to,
            delay_ticks,
            jitter_ticks,
            drop_rate_pct,
            ..
        } => {
            if from.0 >= node_count || to.0 >= node_count {
                return Err("SetLink node out of range".to_string());
            }
            if *delay_ticks == 0 || *delay_ticks > MAX_DELAY_TICKS {
                return Err(format!("delay_ticks must be in 1..={MAX_DELAY_TICKS}"));
            }
            if *jitter_ticks > MAX_JITTER_TICKS {
                return Err(format!("jitter_ticks must be <= {MAX_JITTER_TICKS}"));
            }
            if *drop_rate_pct > 100 {
                return Err("drop_rate_pct must be <= 100".to_string());
            }
        }
        EventAction::ClientPut { target, key, value } => {
            if let Some(t) = target {
                if t.0 >= node_count {
                    return Err("client target node out of range".to_string());
                }
            }
            if !is_valid_key(key) {
                return Err(format!("invalid register key: {key:?}"));
            }
            if *value < MIN_SAFE_I64 || *value > MAX_SAFE_I64 {
                return Err("ClientPut value outside safe integer range".to_string());
            }
        }
        EventAction::ClientGet { target, key } => {
            if let Some(t) = target {
                if t.0 >= node_count {
                    return Err("client target node out of range".to_string());
                }
            }
            if !is_valid_key(key) {
                return Err(format!("invalid register key: {key:?}"));
            }
        }
        EventAction::ClientCas {
            target,
            key,
            expected,
            new_value,
        } => {
            if let Some(t) = target {
                if t.0 >= node_count {
                    return Err("client target node out of range".to_string());
                }
            }
            if !is_valid_key(key) {
                return Err(format!("invalid register key: {key:?}"));
            }
            if let Some(exp) = expected {
                if *exp < MIN_SAFE_I64 || *exp > MAX_SAFE_I64 {
                    return Err("ClientCas expected value outside safe integer range".to_string());
                }
            }
            if *new_value < MIN_SAFE_I64 || *new_value > MAX_SAFE_I64 {
                return Err("ClientCas new_value outside safe integer range".to_string());
            }
        }
        EventAction::SetClockRate { node, rate_milli } => {
            if node.0 >= node_count {
                return Err("SetClockRate node out of range".to_string());
            }
            if *rate_milli == 0 || *rate_milli > MAX_CLOCK_RATE_MILLI {
                return Err(format!(
                    "clock_rate_milli must be in 1..={MAX_CLOCK_RATE_MILLI}"
                ));
            }
        }
        EventAction::CrashNode { node } | EventAction::RestartNode { node } => {
            if node.0 >= node_count {
                return Err("Crash/Restart node out of range".to_string());
            }
        }
        EventAction::StartConfigChange { new_voters } => {
            if new_voters.is_empty() {
                return Err("StartConfigChange new_voters cannot be empty".to_string());
            }
            for &v in new_voters {
                if v.0 >= node_count {
                    return Err("StartConfigChange voter out of range".to_string());
                }
            }
        }
        EventAction::DropInFlightMsg { msg_id } => {
            if *msg_id > MAX_SAFE_U64 {
                return Err("DropInFlightMsg msg_id exceeds safe integer limit".to_string());
            }
        }
        EventAction::TriggerSnapshot { node } => {
            if node.0 >= node_count {
                return Err("TriggerSnapshot node out of range".to_string());
            }
        }
        EventAction::SetSnapshotChunkFault {
            from,
            to,
            drop_chunk,
            reorder_delay_ticks,
            duplicate_chunk,
        } => {
            if from.0 >= node_count || to.0 >= node_count {
                return Err("SetSnapshotChunkFault node out of range".to_string());
            }
            if from == to {
                return Err("SetSnapshotChunkFault requires distinct nodes".to_string());
            }
            if *reorder_delay_ticks > MAX_DELAY_TICKS {
                return Err(format!("reorder_delay_ticks must be <= {MAX_DELAY_TICKS}"));
            }
            if let Some(c) = drop_chunk {
                if *c >= MAX_SNAPSHOT_CHUNKS {
                    return Err(format!("drop_chunk must be < {MAX_SNAPSHOT_CHUNKS}"));
                }
            }
            if let Some(c) = duplicate_chunk {
                if *c >= MAX_SNAPSHOT_CHUNKS {
                    return Err(format!("duplicate_chunk must be < {MAX_SNAPSHOT_CHUNKS}"));
                }
            }
        }
        EventAction::TransferLeadership { target } => {
            if target.0 >= node_count {
                return Err("TransferLeadership target node out of range".to_string());
            }
        }
    }
    Ok(())
}

/// Compact per-node state stored inside every tick summary for fast scrubbing.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct NodeSummary {
    pub id: NodeId,
    pub role: Role,
    pub current_term: u64,
    pub commit_index: u64,
    pub last_applied: u64,
    pub log_len: u64,
    pub leader_id: Option<NodeId>,
    pub crashed: bool,
    pub clock_rate_milli: u32,
    pub is_joint: bool,
    pub is_learner: bool,
    pub election_progress_pct: u8,
    pub snapshot_last_index: u64,
    pub snapshot_last_term: u64,
}

/// Compact snapshot emitted for every tick `0..=max_ticks`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct TickSummary {
    pub tick: u64,
    pub max_term: u64,
    pub active_leaders: Vec<NodeId>,
    pub nodes: Vec<NodeSummary>,
}

/// Single directed matrix cell `(from -> to)` in a tick snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct LinkMatrixCell {
    pub from: NodeId,
    pub to: NodeId,
    pub up: bool,
    pub drop_heartbeats_only: bool,
    pub delay_ticks: u64,
    pub drop_rate_pct: u8,
}

/// Full per-node inspection detail for a single tick (served on demand in WASM).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct NodeDetail {
    pub id: NodeId,
    pub role: Role,
    pub current_term: u64,
    pub voted_for: Option<NodeId>,
    pub leader_id: Option<NodeId>,
    pub commit_index: u64,
    pub last_applied: u64,
    pub crashed: bool,
    pub clock_rate_milli: u32,
    pub local_clock_milli: u64,
    pub lease_until_local: u64,
    pub config: ClusterConfig,
    pub log: Vec<LogEntry>,
    pub kv_store: BTreeMap<String, i64>,
    pub snapshot_last_index: u64,
    pub snapshot_last_term: u64,
    pub snapshot_kv_count: u32,
}

/// Complete single-tick inspection payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct TickDetail {
    pub tick: u64,
    pub nodes: Vec<NodeDetail>,
    pub links: Vec<LinkMatrixCell>,
    pub in_flight_msg_ids: Vec<u64>,
}

/// Continuous audit report for all 5 Ongaro Figure 3 safety invariants.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SafetyAudit {
    pub election_safety: bool,
    pub leader_append_only: bool,
    pub log_matching: bool,
    pub leader_completeness: bool,
    pub state_machine_safety: bool,
    pub violations: Vec<String>,
}

impl SafetyAudit {
    /// Initializes a clean passing safety audit.
    pub fn new() -> Self {
        Self {
            election_safety: true,
            leader_append_only: true,
            log_matching: true,
            leader_completeness: true,
            state_machine_safety: true,
            violations: Vec::new(),
        }
    }

    /// Returns true iff all 5 Raft safety invariants held at every simulated tick.
    pub fn all_passed(&self) -> bool {
        self.election_safety
            && self.leader_append_only
            && self.log_matching
            && self.leader_completeness
            && self.state_machine_safety
            && self.violations.is_empty()
    }
}

impl Default for SafetyAudit {
    fn default() -> Self {
        Self::new()
    }
}

/// Aggregate simulation metrics surfaced in the UI and benchmarks.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SimMetrics {
    pub max_term: u64,
    pub leader_elections: u32,
    pub leader_disruptions: u32,
    pub spurious_term_bumps: u32,
    pub committed_entries: u64,
    pub total_messages: u64,
    pub delivered_messages: u64,
    pub dropped_by_link: u64,
    pub dropped_by_heartbeat_filter: u64,
    pub dropped_by_loss_rate: u64,
    pub dropped_by_user: u64,
    pub dropped_node_crashed: u64,
    pub snapshots_taken: u32,
    pub snapshots_installed: u32,
    pub snapshot_chunks_sent: u64,
    pub snapshot_chunks_dropped: u64,
    pub snapshot_chunks_reordered: u64,
    pub snapshot_chunks_duplicated: u64,
    pub split_vote_rounds: u32,
    pub timeout_now_transfers: u32,
    pub joint_config_transitions: u32,
    pub config_rollbacks: u32,
}

/// Full output produced by `run_simulation`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SimulationResult {
    pub spec: ScenarioSpec,
    pub trace_sha256: String,
    pub metrics: SimMetrics,
    pub safety: SafetyAudit,
    pub tick_summaries: Vec<TickSummary>,
    pub tick_details: Vec<TickDetail>,
    pub messages: Vec<MessageTrace>,
    pub client_ops: Vec<ClientOpRecord>,
}
