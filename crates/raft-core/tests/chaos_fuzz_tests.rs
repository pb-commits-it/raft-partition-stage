use raft_core::rng::SplitMix64;
use raft_core::{
    all_presets, check_linearizability, preset_spec, run_simulation, EventAction,
    LinearizabilityStatus, NodeId, RaftFlags, ReadMode, ScenarioSpec, ScheduledEvent,
};

#[test]
fn all_presets_satisfy_safety_and_expected_signatures() {
    let presets = all_presets();
    assert_eq!(presets.len(), 9, "expected exactly 9 built-in presets");

    for meta in &presets {
        let spec = preset_spec(&meta.id).expect("preset must load");
        let res = run_simulation(&spec).expect("preset must run");
        assert!(
            res.safety.all_passed(),
            "preset {} violated Raft safety: {:?}",
            meta.id,
            res.safety
        );
    }

    // Verify asymmetric-prevote term-inflation vs PreVote-protected signatures.
    let asym = preset_spec("asymmetric-prevote").unwrap();
    let r_off = run_simulation(&asym).unwrap();
    assert!(r_off.metrics.max_term >= 3);
    assert!(r_off.metrics.leader_disruptions >= 2);
    assert!(r_off.metrics.spurious_term_bumps >= 3);

    let mut asym_on = asym;
    asym_on.flags.pre_vote = true;
    let r_on = run_simulation(&asym_on).unwrap();
    assert_eq!(r_on.metrics.max_term, 1);
    assert_eq!(r_on.metrics.leader_disruptions, 0);
    assert_eq!(r_on.metrics.spurious_term_bumps, 0);

    // Verify asymmetric-triangle-liveness signature
    let tri = preset_spec("asymmetric-triangle-liveness").unwrap();
    let r_tri = run_simulation(&tri).unwrap();
    assert_eq!(r_tri.metrics.leader_disruptions, 0);
    assert!(r_tri.metrics.spurious_term_bumps >= 2);
    let mut tri_pv = tri;
    tri_pv.flags.pre_vote = true;
    let r_tri_pv = run_simulation(&tri_pv).unwrap();
    assert_eq!(r_tri_pv.metrics.max_term, 1);
    assert_eq!(r_tri_pv.metrics.spurious_term_bumps, 0);
}

#[test]
fn chaos_fuzz_500_seeds_preserves_all_five_raft_invariants_and_read_index_linearizability() {
    let mut total_ticks: u64 = 0;

    for seed in 1..=500u64 {
        let mut rng = SplitMix64::new(seed ^ 0xA5A5_5A5A_1234_5678);
        let node_count = if seed % 3 == 0 { 3 } else { 5 };
        let max_ticks = 120;
        let flags = RaftFlags {
            pre_vote: seed % 2 == 0,
            check_quorum: (seed / 2) % 2 == 0,
            read_mode: ReadMode::ReadIndex,
            append_noop_on_election: seed % 7 != 0,
            election_timeout_min: 14,
            election_timeout_max: 26,
            heartbeat_interval: 5,
            lease_duration: 11,
            ..RaftFlags::default()
        };

        let mut spec = ScenarioSpec::new(node_count, seed, max_ticks, flags);
        if node_count == 5 && seed % 11 == 0 {
            spec.initial_voters = vec![NodeId(0), NodeId(1), NodeId(2)];
        }
        let mut events = Vec::new();

        // Inject 6-10 randomized asymmetric cuts, heartbeat filters, crashes, CAS, clock skew,
        // packet drops, joint reconfigurations, writes, and reads.
        let num_faults = rng.gen_range_inclusive(6, 10);
        for f in 0..num_faults {
            let tick = rng.gen_range_inclusive(18, max_ticks - 10);
            let roll = rng.gen_range_inclusive(0, 99);
            let action = if roll < 28 {
                let from = NodeId(rng.gen_range_inclusive(0, u64::from(node_count - 1)) as u8);
                let mut to = NodeId(rng.gen_range_inclusive(0, u64::from(node_count - 1)) as u8);
                if to == from {
                    to = NodeId((from.0 + 1) % node_count);
                }
                EventAction::SetLink {
                    from,
                    to,
                    up: rng.gen_range_inclusive(0, 1) == 1,
                    drop_heartbeats_only: rng.gen_range_inclusive(0, 3) == 0,
                    delay_ticks: rng.gen_range_inclusive(1, 5),
                    jitter_ticks: rng.gen_range_inclusive(0, 2),
                    drop_rate_pct: if rng.gen_range_inclusive(0, 3) == 0 {
                        20
                    } else {
                        0
                    },
                }
            } else if roll < 42 {
                let n = NodeId(rng.gen_range_inclusive(0, u64::from(node_count - 1)) as u8);
                if f % 2 == 0 {
                    EventAction::CrashNode { node: n }
                } else {
                    EventAction::RestartNode { node: n }
                }
            } else if roll < 50 {
                let n = NodeId(rng.gen_range_inclusive(0, u64::from(node_count - 1)) as u8);
                EventAction::SetClockRate {
                    node: n,
                    rate_milli: rng.gen_range_inclusive(250, 1500) as u32,
                }
            } else if roll < 56 {
                EventAction::DropInFlightMsg {
                    msg_id: rng.gen_range_inclusive(1, 40),
                }
            } else if roll < 62 && node_count == 5 {
                EventAction::StartConfigChange {
                    new_voters: vec![NodeId(2), NodeId(3), NodeId(4)],
                }
            } else if roll < 76 {
                EventAction::ClientPut {
                    target: None,
                    key: if f % 2 == 0 { "x" } else { "y" }.to_string(),
                    value: rng.gen_range_inclusive(1, 50) as i64,
                }
            } else if roll < 86 {
                EventAction::ClientCas {
                    target: None,
                    key: if f % 2 == 0 { "x" } else { "y" }.to_string(),
                    expected: if f % 3 == 0 {
                        None
                    } else {
                        Some(rng.gen_range_inclusive(1, 5) as i64)
                    },
                    new_value: rng.gen_range_inclusive(1, 50) as i64,
                }
            } else {
                EventAction::ClientGet {
                    target: Some(NodeId(
                        rng.gen_range_inclusive(0, u64::from(node_count - 1)) as u8,
                    )),
                    key: if f % 2 == 0 { "x" } else { "y" }.to_string(),
                }
            };
            events.push(ScheduledEvent {
                at_tick: tick,
                action,
            });
        }
        events.sort_by_key(|e| e.at_tick);
        spec.events = events;

        let res = run_simulation(&spec).expect("chaos sim must succeed");
        total_ticks += max_ticks;
        assert!(
            res.safety.all_passed(),
            "seed {seed} violated Raft safety invariants: {:?}",
            res.safety
        );

        let lin = check_linearizability(&res.client_ops);
        assert_eq!(
            lin.status,
            LinearizabilityStatus::Linearizable,
            "seed {seed} under ReadIndex violated linearizability: {:?}\nops={:?}",
            lin,
            res.client_ops
        );
    }

    assert!(total_ticks >= 60_000, "expected >= 60,000 simulated ticks");
}

#[test]
fn single_voter_commits_without_learners_and_joint_config_completes_when_noop_disabled() {
    // Single-voter quorum: sole voter A commits even while non-voting learners B and C are crashed.
    let flags = RaftFlags {
        pre_vote: true,
        check_quorum: true,
        read_mode: ReadMode::ReadIndex,
        append_noop_on_election: true,
        election_timeout_min: 14,
        election_timeout_max: 24,
        heartbeat_interval: 5,
        lease_duration: 10,
        ..RaftFlags::default()
    };
    let mut single = ScenarioSpec::new(3, 19, 80, flags);
    single.initial_voters = vec![NodeId(0)];
    single.events = vec![
        ScheduledEvent {
            at_tick: 10,
            action: EventAction::CrashNode { node: NodeId(1) },
        },
        ScheduledEvent {
            at_tick: 10,
            action: EventAction::CrashNode { node: NodeId(2) },
        },
        ScheduledEvent {
            at_tick: 45,
            action: EventAction::ClientPut {
                target: Some(NodeId(0)),
                key: "solo".to_string(),
                value: 99,
            },
        },
    ];
    let r_solo = run_simulation(&single).expect("single voter sim");
    assert!(r_solo.safety.all_passed());
    assert_eq!(r_solo.client_ops.len(), 1);
    assert_eq!(
        r_solo.client_ops[0].status,
        raft_core::ClientOpStatus::Completed
    );

    // Joint-reconfiguration recovery: leader crash during uncommitted C_{old,new} with noop=false still completes migration.
    let mut noop_off = flags;
    noop_off.append_noop_on_election = false;
    let mut joint_stall = ScenarioSpec::new(5, 19, 240, noop_off);
    joint_stall.initial_voters = vec![NodeId(0), NodeId(1), NodeId(2)];
    joint_stall.events = vec![
        ScheduledEvent {
            at_tick: 30,
            action: EventAction::ClientPut {
                target: None,
                key: "k".to_string(),
                value: 1,
            },
        },
        ScheduledEvent {
            at_tick: 55,
            action: EventAction::StartConfigChange {
                new_voters: vec![NodeId(2), NodeId(3), NodeId(4)],
            },
        },
        ScheduledEvent {
            at_tick: 58,
            action: EventAction::CrashNode { node: NodeId(0) },
        },
    ];
    let r_joint = run_simulation(&joint_stall).expect("joint noop=false sim");
    assert!(r_joint.safety.all_passed());
    let end = r_joint.tick_details.last().expect("final tick");
    for id in [2usize, 3, 4] {
        assert!(
            !end.nodes[id].config.is_joint(),
            "node {} stayed stuck in joint config when noop=false",
            id
        );
    }
}
