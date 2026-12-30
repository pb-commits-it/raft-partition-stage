//! Built-in production Raft failure presets and 3-configuration counterfactual sweeps.

use crate::linearizability::{check_linearizability, LinearizabilityStatus};
use crate::model::{EventAction, NodeId, RaftFlags, ReadMode, ScenarioSpec, ScheduledEvent};
use crate::sim::run_simulation_opts;
use serde::Serialize;

/// Metadata describing one built-in reproducible Raft failure scenario.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct PresetMetadata {
    pub id: String,
    pub label: String,
    pub short_label: String,
    pub category: String,
    pub summary: String,
    pub default_scrub_tick: u64,
    pub default_spec: ScenarioSpec,
}

/// Summary card emitted by the 3-mode counterfactual sweep for the active topology & seed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CounterfactualSummary {
    pub id: String,
    pub label: String,
    pub pre_vote: bool,
    pub check_quorum: bool,
    pub read_mode: ReadMode,
    pub max_term: u64,
    pub leader_disruptions: u32,
    pub spurious_term_bumps: u32,
    pub committed_entries: u64,
    pub safety_passed: bool,
    pub linearizability_status: LinearizabilityStatus,
    pub headline: String,
}

fn base_flags() -> RaftFlags {
    RaftFlags {
        pre_vote: false,
        check_quorum: false,
        read_mode: ReadMode::ReadIndex,
        append_noop_on_election: true,
        election_timeout_min: 15,
        election_timeout_max: 28,
        heartbeat_interval: 5,
        lease_duration: 12,
        ..RaftFlags::default()
    }
}

fn link_event(at_tick: u64, from: u8, to: u8, up: bool, drop_hb: bool) -> ScheduledEvent {
    ScheduledEvent {
        at_tick,
        action: EventAction::SetLink {
            from: NodeId(from),
            to: NodeId(to),
            up,
            drop_heartbeats_only: drop_hb,
            delay_ticks: 2,
            jitter_ticks: 0,
            drop_rate_pct: 0,
        },
    }
}

/// Returns all built-in production Raft failure presets in canonical order.
pub fn all_presets() -> Vec<PresetMetadata> {
    vec![
        preset_asymmetric_prevote(),
        preset_asymmetric_triangle(),
        preset_stale_leader_read(),
        preset_lease_clock_skew(),
        preset_joint_consensus(),
        preset_figure8_commit(),
        preset_snapshot_chunk_chaos(),
        preset_joint_split_vote_transfer(),
        preset_read_drift_boundary(),
    ]
}

/// Looks up a built-in preset's `ScenarioSpec` by slug ID.
pub fn preset_spec(id: &str) -> Option<ScenarioSpec> {
    all_presets()
        .into_iter()
        .find(|p| p.id == id)
        .map(|p| p.default_spec)
}

fn preset_asymmetric_prevote() -> PresetMetadata {
    let mut events = vec![ScheduledEvent {
        at_tick: 34,
        action: EventAction::ClientPut {
            target: None,
            key: "x".to_string(),
            value: 1,
        },
    }];
    // Asymmetric partition: {A,B,C,D} -/-> E cut while E -> {A,B,C,D} stays open.
    for from in 0..4u8 {
        events.push(link_event(42, from, 4, false, false));
    }
    events.push(ScheduledEvent {
        at_tick: 96,
        action: EventAction::ClientPut {
            target: None,
            key: "x".to_string(),
            value: 2,
        },
    });
    let mut spec = ScenarioSpec::new(5, 19, 160, base_flags());
    spec.preset_id = "asymmetric-prevote".to_string();
    spec.events = events;

    PresetMetadata {
        id: "asymmetric-prevote".to_string(),
        label: "01 · Asymmetric Partition Term-Inflation Storm".to_string(),
        short_label: "Asymmetric PreVote".to_string(),
        category: "Liveness / PreVote".to_string(),
        summary: "Inbound links to E are severed while E's outbound RequestVote packets still reach leader A, triggering repeated term inflation and leader step-downs until PreVote is enabled.".to_string(),
        default_scrub_tick: 63,
        default_spec: spec,
    }
}

fn preset_asymmetric_triangle() -> PresetMetadata {
    let mut flags = base_flags();
    flags.check_quorum = true;
    flags.pre_vote = false;
    let mut spec = ScenarioSpec::new(3, 7, 150, flags);
    spec.preset_id = "asymmetric-triangle-liveness".to_string();
    spec.events = vec![
        ScheduledEvent {
            at_tick: 28,
            action: EventAction::ClientPut {
                target: None,
                key: "x".to_string(),
                value: 1,
            },
        },
        // Non-transitive triangle: A <-> B up, B <-> C up, A <-> C severed.
        link_event(32, 0, 2, false, false),
        link_event(32, 2, 0, false, false),
        ScheduledEvent {
            at_tick: 92,
            action: EventAction::ClientPut {
                target: None,
                key: "x".to_string(),
                value: 2,
            },
        },
    ];

    PresetMetadata {
        id: "asymmetric-triangle-liveness".to_string(),
        label: "02 · 3-Node Asymmetric Triangle (A↔B↔C, A↮C)".to_string(),
        short_label: "Triangle A↔B↔C".to_string(),
        category: "CheckQuorum vs PreVote".to_string(),
        summary: "A reaches B and B reaches C while A↔C is cut. CheckQuorum shields bridge B and leader C from disruption, yet isolated A still inflates its local term until PreVote stops the loop.".to_string(),
        default_scrub_tick: 84,
        default_spec: spec,
    }
}

fn preset_stale_leader_read() -> PresetMetadata {
    let mut flags = base_flags();
    flags.pre_vote = true;
    flags.check_quorum = false;
    flags.read_mode = ReadMode::StaleLocal;

    let mut events = vec![ScheduledEvent {
        at_tick: 34,
        action: EventAction::ClientPut {
            target: None,
            key: "x".to_string(),
            value: 1,
        },
    }];
    // Partition initial leader A(0) bidirectionally from {B,C,D,E} at tick 46.
    for p in 1..5u8 {
        events.push(link_event(46, 0, p, false, false));
        events.push(link_event(46, p, 0, false, false));
    }
    events.push(ScheduledEvent {
        at_tick: 98,
        action: EventAction::ClientPut {
            target: None,
            key: "x".to_string(),
            value: 2,
        },
    });
    events.push(ScheduledEvent {
        at_tick: 124,
        action: EventAction::ClientGet {
            target: Some(NodeId(0)),
            key: "x".to_string(),
        },
    });

    let mut spec = ScenarioSpec::new(5, 19, 150, flags);
    spec.preset_id = "stale-leader-read".to_string();
    spec.events = events;

    PresetMetadata {
        id: "stale-leader-read".to_string(),
        label: "03 · Stale-Leader Read vs ReadIndex".to_string(),
        short_label: "Stale Read".to_string(),
        category: "Linearizability / ReadIndex".to_string(),
        summary: "Deposed leader A stays partitioned while majority {B,C,D,E} commits x=2. A local read on A returns stale x=1 (Porcupine violation), whereas ReadIndex requires quorum confirmation.".to_string(),
        default_scrub_tick: 126,
        default_spec: spec,
    }
}

fn preset_lease_clock_skew() -> PresetMetadata {
    let mut flags = base_flags();
    flags.pre_vote = true;
    flags.check_quorum = true;
    flags.read_mode = ReadMode::LeaseRead;

    let mut events = vec![
        ScheduledEvent {
            at_tick: 34,
            action: EventAction::ClientPut {
                target: None,
                key: "x".to_string(),
                value: 1,
            },
        },
        ScheduledEvent {
            at_tick: 45,
            action: EventAction::SetClockRate {
                node: NodeId(0),
                rate_milli: 50,
            },
        },
    ];
    for p in 1..5u8 {
        events.push(link_event(46, 0, p, false, false));
        events.push(link_event(46, p, 0, false, false));
    }
    events.push(ScheduledEvent {
        at_tick: 98,
        action: EventAction::ClientPut {
            target: None,
            key: "x".to_string(),
            value: 2,
        },
    });
    events.push(ScheduledEvent {
        at_tick: 124,
        action: EventAction::ClientGet {
            target: Some(NodeId(0)),
            key: "x".to_string(),
        },
    });

    let mut spec = ScenarioSpec::new(5, 19, 150, flags);
    spec.preset_id = "lease-clock-skew".to_string();
    spec.events = events;

    PresetMetadata {
        id: "lease-clock-skew".to_string(),
        label: "04 · Lease-Read Clock Skew / GC Pause".to_string(),
        short_label: "Lease Clock Skew".to_string(),
        category: "Linearizability / Leases".to_string(),
        summary: "A 20x clock stall on partitioned leader A keeps its local lease unexpired after {B,C,D,E} elect a new leader and commit x=2, breaking LeaseRead linearizability while ReadIndex stays safe.".to_string(),
        default_scrub_tick: 126,
        default_spec: spec,
    }
}

fn preset_joint_consensus() -> PresetMetadata {
    let mut flags = base_flags();
    flags.pre_vote = true;
    flags.check_quorum = true;
    flags.read_mode = ReadMode::ReadIndex;

    let mut events = vec![ScheduledEvent {
        at_tick: 34,
        action: EventAction::ClientPut {
            target: None,
            key: "x".to_string(),
            value: 1,
        },
    }];
    // Partition incoming voters {D,E} before proposing joint config so dual-quorum barrier is visible.
    for p in [3u8, 4] {
        for q in 0..3u8 {
            events.push(link_event(44, p, q, false, false));
            events.push(link_event(44, q, p, false, false));
        }
    }
    events.push(ScheduledEvent {
        at_tick: 46,
        action: EventAction::StartConfigChange {
            new_voters: vec![NodeId(2), NodeId(3), NodeId(4)],
        },
    });
    for p in [3u8, 4] {
        for q in 0..3u8 {
            events.push(link_event(80, p, q, true, false));
            events.push(link_event(80, q, p, true, false));
        }
    }
    events.push(ScheduledEvent {
        at_tick: 150,
        action: EventAction::ClientPut {
            target: None,
            key: "x".to_string(),
            value: 2,
        },
    });

    let mut spec = ScenarioSpec::new(5, 19, 190, flags);
    spec.preset_id = "joint-consensus".to_string();
    spec.initial_voters = vec![NodeId(0), NodeId(1), NodeId(2)];
    spec.events = events;

    PresetMetadata {
        id: "joint-consensus".to_string(),
        label: "05 · Joint Consensus Migration ({A,B,C} → {C,D,E})".to_string(),
        short_label: "Joint Consensus".to_string(),
        category: "Reconfiguration §4.3".to_string(),
        summary: "Migrates voters from {A,B,C} to {C,D,E} with learners catching up. Partitioning {D,E} stalls commit inside C_{old,new} until both quorums agree, then hands off and steps down A.".to_string(),
        default_scrub_tick: 70,
        default_spec: spec,
    }
}

fn preset_figure8_commit() -> PresetMetadata {
    let mut flags = base_flags();
    flags.append_noop_on_election = false;
    flags.pre_vote = false;
    flags.check_quorum = false;

    let mut events = Vec::new();
    for a in [0u8, 1] {
        for b in [2u8, 3, 4] {
            events.push(link_event(22, a, b, false, false));
            events.push(link_event(22, b, a, false, false));
        }
    }
    events.push(ScheduledEvent {
        at_tick: 25,
        action: EventAction::ClientPut {
            target: Some(NodeId(0)),
            key: "x".to_string(),
            value: 10,
        },
    });
    events.push(ScheduledEvent {
        at_tick: 34,
        action: EventAction::CrashNode { node: NodeId(0) },
    });
    events.push(ScheduledEvent {
        at_tick: 55,
        action: EventAction::CrashNode { node: NodeId(3) },
    });
    events.push(ScheduledEvent {
        at_tick: 55,
        action: EventAction::CrashNode { node: NodeId(4) },
    });
    events.push(ScheduledEvent {
        at_tick: 60,
        action: EventAction::RestartNode { node: NodeId(0) },
    });
    for (u, v) in [(0u8, 2), (2, 0), (1, 2), (2, 1)] {
        events.push(link_event(60, u, v, true, false));
    }
    events.push(ScheduledEvent {
        at_tick: 130,
        action: EventAction::ClientPut {
            target: None,
            key: "x".to_string(),
            value: 20,
        },
    });

    let mut spec = ScenarioSpec::new(5, 19, 170, flags);
    spec.preset_id = "figure8-commit".to_string();
    spec.events = events;

    PresetMetadata {
        id: "figure8-commit".to_string(),
        label: "06 · Ongaro Figure 8 Indirect Commit Rule".to_string(),
        short_label: "Figure 8 Commit".to_string(),
        category: "Safety §5.4.2".to_string(),
        summary: "Leader A replicates a prior-term entry to a majority after crash/recovery, yet refuses to commit it directly until a current-term entry replicates, preserving Leader Completeness.".to_string(),
        default_scrub_tick: 95,
        default_spec: spec,
    }
}

fn preset_snapshot_chunk_chaos() -> PresetMetadata {
    let mut flags = base_flags();
    flags.pre_vote = true;
    flags.check_quorum = true;
    flags.read_mode = ReadMode::ReadIndex;
    flags.snapshot_threshold = 4;
    flags.snapshot_chunk_entries = 2;

    let mut events = Vec::new();
    // Partition follower E bidirectionally at tick 26 so it lags behind compaction.
    for p in 0..4u8 {
        events.push(link_event(26, p, 4, false, false));
        events.push(link_event(26, 4, p, false, false));
    }
    // Commit 6 distinct keys so leader A compacts its prefix into a multi-chunk snapshot.
    for (idx, (at_tick, key, value)) in [
        (32u64, "k1", 10i64),
        (38, "k2", 20),
        (44, "k3", 30),
        (50, "k4", 40),
        (56, "k5", 50),
        (62, "k6", 60),
    ]
    .into_iter()
    .enumerate()
    {
        let _ = idx;
        events.push(ScheduledEvent {
            at_tick,
            action: EventAction::ClientPut {
                target: None,
                key: key.to_string(),
                value,
            },
        });
    }
    // Heal {A..D} <-> E at tick 78 and inject chunk drop, reorder, and duplicate faults on A -> E.
    for p in 0..4u8 {
        events.push(link_event(78, p, 4, true, false));
        events.push(link_event(78, 4, p, true, false));
    }
    events.push(ScheduledEvent {
        at_tick: 78,
        action: EventAction::SetSnapshotChunkFault {
            from: NodeId(0),
            to: NodeId(4),
            drop_chunk: Some(1),
            reorder_delay_ticks: 6,
            duplicate_chunk: Some(0),
        },
    });
    events.push(ScheduledEvent {
        at_tick: 150,
        action: EventAction::ClientGet {
            target: None,
            key: "k6".to_string(),
        },
    });

    let mut spec = ScenarioSpec::new(5, 19, 180, flags);
    spec.preset_id = "snapshot-chunk-chaos".to_string();
    spec.events = events;

    PresetMetadata {
        id: "snapshot-chunk-chaos".to_string(),
        label: "07 · Snapshot Compaction & Chunked InstallSnapshot Chaos".to_string(),
        short_label: "Snapshot Chaos".to_string(),
        category: "Compaction §7".to_string(),
        summary: "Leader A compacts committed entries while E is partitioned, then transfers a chunked InstallSnapshot across dropped, reordered, and duplicated chunks before replicating the tail.".to_string(),
        default_scrub_tick: 84,
        default_spec: spec,
    }
}

fn preset_joint_split_vote_transfer() -> PresetMetadata {
    let mut flags = base_flags();
    flags.pre_vote = true;
    flags.check_quorum = true;
    flags.read_mode = ReadMode::ReadIndex;
    flags.require_learner_catchup = true;
    flags.transfer_leadership_on_stepdown = true;

    let mut events = vec![
        ScheduledEvent {
            at_tick: 30,
            action: EventAction::ClientPut {
                target: None,
                key: "x".to_string(),
                value: 1,
            },
        },
        ScheduledEvent {
            at_tick: 46,
            action: EventAction::StartConfigChange {
                new_voters: vec![NodeId(2), NodeId(3), NodeId(4)],
            },
        },
    ];
    // Tick 47 (after ConfigJoint is emitted toward {D,E}, before majority acks commit it):
    // cut {D,E} -> {A,B,C} and {A,B} <-> {C}, creating a 3-way split across C_old and C_new.
    for from in [3u8, 4] {
        for to in 0..3u8 {
            events.push(link_event(47, from, to, false, false));
        }
    }
    for u in [0u8, 1] {
        events.push(link_event(47, u, 2, false, false));
        events.push(link_event(47, 2, u, false, false));
    }
    // Tick 105: heal all links so dual-quorum election commits ConfigJoint and transitions to C_new.
    for from in [3u8, 4] {
        for to in 0..3u8 {
            events.push(link_event(105, from, to, true, false));
        }
    }
    for u in [0u8, 1] {
        events.push(link_event(105, u, 2, true, false));
        events.push(link_event(105, 2, u, true, false));
    }
    // Tick 170: explicit TimeoutNow leadership transfer to voter D(3) in {C,D,E}.
    events.push(ScheduledEvent {
        at_tick: 170,
        action: EventAction::TransferLeadership { target: NodeId(3) },
    });
    events.push(ScheduledEvent {
        at_tick: 190,
        action: EventAction::ClientPut {
            target: None,
            key: "x".to_string(),
            value: 2,
        },
    });

    let mut spec = ScenarioSpec::new(5, 19, 220, flags);
    spec.preset_id = "joint-split-vote-transfer".to_string();
    spec.initial_voters = vec![NodeId(0), NodeId(1), NodeId(2)];
    spec.events = events;

    PresetMetadata {
        id: "joint-split-vote-transfer".to_string(),
        label: "08 · Joint Split-Vote Safety & TimeoutNow Transfer".to_string(),
        short_label: "Joint Transfer".to_string(),
        category: "Reconfig & Transfer §3.10".to_string(),
        summary: "Splits {A,B}, bridge C, and {D,E} mid-C_{old,new} so no dual-quorum split-brain can elect, then heals to commit C_new with lease-safe TimeoutNow handoff.".to_string(),
        default_scrub_tick: 174,
        default_spec: spec,
    }
}

fn preset_read_drift_boundary() -> PresetMetadata {
    let mut flags = base_flags();
    flags.pre_vote = true;
    flags.check_quorum = true;
    flags.read_mode = ReadMode::LeaseRead;
    flags.lease_duration = 12;
    flags.election_timeout_min = 15;
    flags.election_timeout_max = 28;
    flags.heartbeat_interval = 5;
    flags.clock_drift_bound_milli = 1_000;

    let mut events = vec![
        ScheduledEvent {
            at_tick: 34,
            action: EventAction::ClientPut {
                target: None,
                key: "x".to_string(),
                value: 1,
            },
        },
        ScheduledEvent {
            at_tick: 45,
            action: EventAction::SetClockRate {
                node: NodeId(0),
                rate_milli: 50,
            },
        },
    ];
    for p in 1..5u8 {
        events.push(link_event(46, 0, p, false, false));
        events.push(link_event(46, p, 0, false, false));
    }
    events.push(ScheduledEvent {
        at_tick: 96,
        action: EventAction::ClientPut {
            target: None,
            key: "x".to_string(),
            value: 2,
        },
    });
    events.push(ScheduledEvent {
        at_tick: 118,
        action: EventAction::ClientGet {
            target: Some(NodeId(0)),
            key: "x".to_string(),
        },
    });
    events.push(ScheduledEvent {
        at_tick: 136,
        action: EventAction::ClientGet {
            target: None,
            key: "x".to_string(),
        },
    });

    let mut spec = ScenarioSpec::new(5, 19, 160, flags);
    spec.preset_id = "read-drift-boundary".to_string();
    spec.events = events;

    PresetMetadata {
        id: "read-drift-boundary".to_string(),
        label: "09 · LeaseRead vs ReadIndex Clock-Drift Boundary".to_string(),
        short_label: "Read Drift Probe".to_string(),
        category: "Linearizability / Drift".to_string(),
        summary: "Calibrates the exact relative clock-drift phase boundary where LeaseRead flips to stale reads (50/25/10 milli-ticks at 1.0×/1.5×/2.0× drift bounds) while ReadIndex remains linearizable.".to_string(),
        default_scrub_tick: 120,
        default_spec: spec,
    }
}

/// Runs a 3-configuration counterfactual comparison over the same topology, seed, and faults.
pub fn compute_counterfactuals(base: &ScenarioSpec) -> Result<Vec<CounterfactualSummary>, String> {
    let configs = [
        (
            "vanilla",
            "Vanilla Raft",
            false,
            false,
            ReadMode::StaleLocal,
        ),
        (
            "prevote-lease",
            "PreVote + CheckQuorum Lease",
            true,
            true,
            ReadMode::LeaseRead,
        ),
        (
            "full-guard",
            "PreVote + ReadIndex",
            true,
            true,
            ReadMode::ReadIndex,
        ),
    ];

    let mut out = Vec::with_capacity(configs.len());
    for (id, label, pv, cq, rm) in configs {
        let mut s = base.clone();
        s.flags.pre_vote = pv;
        s.flags.check_quorum = cq;
        s.flags.read_mode = rm;
        let sim = run_simulation_opts(&s, false)?;
        let lin = check_linearizability(&sim.client_ops);

        let headline = if lin.status == LinearizabilityStatus::NonLinearizable {
            format!("NON-LINEARIZABLE · RUN MAX T{}", sim.metrics.max_term)
        } else if sim.metrics.leader_disruptions > 0 {
            format!(
                "RUN MAX T{} · {} disrupts",
                sim.metrics.max_term, sim.metrics.leader_disruptions
            )
        } else if sim.metrics.spurious_term_bumps > 0 {
            format!(
                "RUN MAX T{} · {} bumps",
                sim.metrics.max_term, sim.metrics.spurious_term_bumps
            )
        } else {
            format!("RUN MAX T{} · LINEARIZABLE", sim.metrics.max_term)
        };

        out.push(CounterfactualSummary {
            id: id.to_string(),
            label: label.to_string(),
            pre_vote: pv,
            check_quorum: cq,
            read_mode: rm,
            max_term: sim.metrics.max_term,
            leader_disruptions: sim.metrics.leader_disruptions,
            spurious_term_bumps: sim.metrics.spurious_term_bumps,
            committed_entries: sim.metrics.committed_entries,
            safety_passed: sim.safety.all_passed(),
            linearizability_status: lin.status,
            headline,
        });
    }
    Ok(out)
}
