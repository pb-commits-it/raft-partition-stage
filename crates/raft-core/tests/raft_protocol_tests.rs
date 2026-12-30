use raft_core::{
    ClientOpKind, ClientOpStatus, ClientOutput, EventAction, NodeId, RaftFlags, ReadMode, Role,
    ScenarioSpec, ScheduledEvent,
};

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

#[test]
fn asymmetric_partition_prevote_stops_term_inflation_and_leader_disruption() {
    let mut events = Vec::new();
    // Cut inbound links to node E (NodeId(4)) at tick 42 while keeping E -> {A,B,C,D} open.
    for from in 0..4u8 {
        events.push(ScheduledEvent {
            at_tick: 42,
            action: EventAction::SetLink {
                from: NodeId(from),
                to: NodeId(4),
                up: false,
                drop_heartbeats_only: false,
                delay_ticks: 2,
                jitter_ticks: 0,
                drop_rate_pct: 0,
            },
        });
    }
    // Issue writes after initial 2-RTT PreVote election completes.
    events.push(ScheduledEvent {
        at_tick: 34,
        action: EventAction::ClientPut {
            target: None,
            key: "x".to_string(),
            value: 1,
        },
    });
    events.push(ScheduledEvent {
        at_tick: 95,
        action: EventAction::ClientPut {
            target: None,
            key: "x".to_string(),
            value: 2,
        },
    });

    // Vanilla Raft (PreVote=OFF, CheckQuorum=OFF): E inflates terms and disrupts the leader.
    let mut vanilla = ScenarioSpec::new(5, 19, 160, base_flags());
    vanilla.events = events.clone();
    let res_vanilla = raft_core::run_simulation(&vanilla).expect("vanilla simulation should run");
    assert!(
        res_vanilla.safety.all_passed(),
        "safety invariants failed: {:?}",
        res_vanilla.safety
    );
    assert!(
        res_vanilla.metrics.max_term >= 3,
        "expected vanilla term inflation >= 3, got {}",
        res_vanilla.metrics.max_term
    );
    assert!(
        res_vanilla.metrics.leader_disruptions >= 2,
        "expected >= 2 leader disruptions, got {}",
        res_vanilla.metrics.leader_disruptions
    );
    assert!(
        res_vanilla.metrics.spurious_term_bumps >= 3,
        "expected >= 3 spurious term bumps, got {}",
        res_vanilla.metrics.spurious_term_bumps
    );

    // PreVote=ON, CheckQuorum=OFF: E probes PreVote without bumping term; leader stays uninterrupted.
    let mut pv_flags = base_flags();
    pv_flags.pre_vote = true;
    let mut with_pv = ScenarioSpec::new(5, 19, 160, pv_flags);
    with_pv.events = events;
    let res_pv = raft_core::run_simulation(&with_pv).expect("prevote simulation should run");
    assert!(res_pv.safety.all_passed());
    assert_eq!(
        res_pv.metrics.max_term, 1,
        "PreVote should keep max_term pinned at 1"
    );
    assert_eq!(
        res_pv.metrics.leader_disruptions, 0,
        "PreVote should eliminate leader disruptions"
    );
    assert_eq!(
        res_pv.metrics.spurious_term_bumps, 0,
        "PreVote should eliminate spurious term bumps"
    );
    assert!(res_pv
        .client_ops
        .iter()
        .all(|op| op.status == ClientOpStatus::Completed));
}

#[test]
fn asymmetric_triangle_contrasts_check_quorum_only_vs_prevote() {
    // 3-node cluster A(0), B(1), C(2): A <-> B up, B <-> C up, A <-> C cut after election.
    let cut_ac = vec![
        ScheduledEvent {
            at_tick: 32,
            action: EventAction::SetLink {
                from: NodeId(0),
                to: NodeId(2),
                up: false,
                drop_heartbeats_only: false,
                delay_ticks: 2,
                jitter_ticks: 0,
                drop_rate_pct: 0,
            },
        },
        ScheduledEvent {
            at_tick: 32,
            action: EventAction::SetLink {
                from: NodeId(2),
                to: NodeId(0),
                up: false,
                drop_heartbeats_only: false,
                delay_ticks: 2,
                jitter_ticks: 0,
                drop_rate_pct: 0,
            },
        },
    ];

    // CheckQuorum=ON, PreVote=OFF: active leader C (NodeId(2)) keeps quorum through bridge follower B
    // (NodeId(1)), which ignores isolated A's (NodeId(0)) RequestVote within C's lease, so
    // leader_disruptions == 0, YET isolated A still locally inflates its own term to T6.
    let mut cq_flags = base_flags();
    cq_flags.check_quorum = true;
    cq_flags.pre_vote = false;
    let mut cq_spec = ScenarioSpec::new(3, 7, 150, cq_flags);
    cq_spec.events = cut_ac.clone();
    let res_cq = raft_core::run_simulation(&cq_spec).expect("cq simulation");
    assert!(res_cq.safety.all_passed());
    assert_eq!(res_cq.metrics.leader_disruptions, 0);
    assert!(
        res_cq.metrics.spurious_term_bumps >= 2 && res_cq.metrics.max_term >= 3,
        "CheckQuorum alone should still let isolated A inflate its own term; got bumps={} max_term={}",
        res_cq.metrics.spurious_term_bumps,
        res_cq.metrics.max_term
    );
    for tick in res_cq.tick_details.iter().filter(|d| d.tick > 32) {
        let leaders: Vec<NodeId> = tick
            .nodes
            .iter()
            .filter(|n| n.role == Role::Leader)
            .map(|n| n.id)
            .collect();
        assert_eq!(
            leaders,
            vec![NodeId(2)],
            "leader C (NodeId(2)) must remain sole leader at tick {}",
            tick.tick
        );
    }
    let last_cq = res_cq.tick_details.last().expect("final cq tick");
    assert_eq!(last_cq.nodes[0].current_term, 6, "isolated A must reach T6");
    assert_eq!(last_cq.nodes[1].current_term, 1, "bridge B must stay at T1");
    assert_eq!(last_cq.nodes[2].current_term, 1, "leader C must stay at T1");

    // PreVote=ON, CheckQuorum=ON: zero disruptions AND zero local term inflation!
    let mut both_flags = cq_flags;
    both_flags.pre_vote = true;
    let mut both_spec = ScenarioSpec::new(3, 7, 150, both_flags);
    both_spec.events = cut_ac;
    let res_both = raft_core::run_simulation(&both_spec).expect("both simulation");
    assert!(res_both.safety.all_passed());
    assert_eq!(res_both.metrics.leader_disruptions, 0);
    assert_eq!(res_both.metrics.spurious_term_bumps, 0);
    assert_eq!(res_both.metrics.max_term, 1);
}

#[test]
fn stale_leader_local_read_vs_read_index_and_lease_clock_skew() {
    // Elect leader (Node A on seed 19), commit x=1 at tick 26, isolate A from {B,C,D,E} at tick 42,
    // commit x=2 on new majority leader at tick 88, then read x from deposed leader A at tick 115.
    let mut events = vec![ScheduledEvent {
        at_tick: 26,
        action: EventAction::ClientPut {
            target: None,
            key: "x".to_string(),
            value: 1,
        },
    }];
    // Isolate node 0 bidirectionally from 1..5 at tick 42.
    for p in 1..5u8 {
        events.push(ScheduledEvent {
            at_tick: 42,
            action: EventAction::SetLink {
                from: NodeId(0),
                to: NodeId(p),
                up: false,
                drop_heartbeats_only: false,
                delay_ticks: 2,
                jitter_ticks: 0,
                drop_rate_pct: 0,
            },
        });
        events.push(ScheduledEvent {
            at_tick: 42,
            action: EventAction::SetLink {
                from: NodeId(p),
                to: NodeId(0),
                up: false,
                drop_heartbeats_only: false,
                delay_ticks: 2,
                jitter_ticks: 0,
                drop_rate_pct: 0,
            },
        });
    }
    events.push(ScheduledEvent {
        at_tick: 92,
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

    // 1. StaleLocal returns stale x=1 from deposed leader A after x=2 committed.
    let mut stale_flags = base_flags();
    stale_flags.read_mode = ReadMode::StaleLocal;
    stale_flags.check_quorum = false;
    let mut stale_spec = ScenarioSpec::new(5, 19, 150, stale_flags);
    stale_spec.events = events.clone();
    let res_stale = raft_core::run_simulation(&stale_spec).expect("stale sim");
    assert!(res_stale.safety.all_passed());
    let get_op = res_stale
        .client_ops
        .iter()
        .find(|op| matches!(op.kind, ClientOpKind::Get))
        .expect("get op");
    assert_eq!(get_op.status, ClientOpStatus::Completed);
    assert_eq!(get_op.output, Some(ClientOutput::Value(Some(1))));

    // 2. ReadIndex refuses to serve stale x=1 because deposed leader cannot confirm quorum.
    let mut ri_flags = stale_flags;
    ri_flags.read_mode = ReadMode::ReadIndex;
    let mut ri_spec = ScenarioSpec::new(5, 19, 150, ri_flags);
    ri_spec.events = events.clone();
    let res_ri = raft_core::run_simulation(&ri_spec).expect("read_index sim");
    assert!(res_ri.safety.all_passed());
    let get_ri = res_ri
        .client_ops
        .iter()
        .find(|op| matches!(op.kind, ClientOpKind::Get))
        .expect("get op");
    assert_ne!(
        get_ri.output,
        Some(ClientOutput::Value(Some(1))),
        "ReadIndex must never return stale value 1"
    );

    // 3. LeaseRead with normal clock expires lease cleanly; LeaseRead with 0.1x clock skew returns stale 1!
    let mut lease_flags = base_flags();
    lease_flags.read_mode = ReadMode::LeaseRead;
    lease_flags.check_quorum = true;
    let mut normal_lease_spec = ScenarioSpec::new(5, 19, 150, lease_flags);
    normal_lease_spec.events = events.clone();
    let res_normal_lease = raft_core::run_simulation(&normal_lease_spec).expect("normal lease sim");
    let get_normal_lease = res_normal_lease
        .client_ops
        .iter()
        .find(|op| matches!(op.kind, ClientOpKind::Get))
        .expect("get op");
    assert_ne!(
        get_normal_lease.output,
        Some(ClientOutput::Value(Some(1))),
        "normal clock LeaseRead must not return stale 1 after lease expires"
    );

    let mut skewed_events = events;
    skewed_events.push(ScheduledEvent {
        at_tick: 41,
        action: EventAction::SetClockRate {
            node: NodeId(0),
            rate_milli: 50, // 20x slow clock / GC stop-the-world pause
        },
    });
    let mut skewed_spec = ScenarioSpec::new(5, 19, 150, lease_flags);
    skewed_spec.events = skewed_events;
    let res_skewed = raft_core::run_simulation(&skewed_spec).expect("skewed lease sim");
    let get_skewed = res_skewed
        .client_ops
        .iter()
        .find(|op| matches!(op.kind, ClientOpKind::Get))
        .expect("get op");
    assert_eq!(get_skewed.status, ClientOpStatus::Completed);
    assert_eq!(
        get_skewed.output,
        Some(ClientOutput::Value(Some(1))),
        "clock-skewed LeaseRead should expose stale read bug"
    );
}

#[test]
fn joint_consensus_migrates_voters_with_learners_and_steps_down_old_leader() {
    let mut flags = base_flags();
    flags.pre_vote = true;
    flags.check_quorum = true;
    let mut spec = ScenarioSpec::new(5, 19, 180, flags);
    // Start with C_old = {A, B, C} and learners = {D, E}.
    spec.initial_voters = vec![NodeId(0), NodeId(1), NodeId(2)];
    spec.events = vec![
        ScheduledEvent {
            at_tick: 30,
            action: EventAction::ClientPut {
                target: None,
                key: "k".to_string(),
                value: 10,
            },
        },
        ScheduledEvent {
            at_tick: 45,
            action: EventAction::StartConfigChange {
                new_voters: vec![NodeId(2), NodeId(3), NodeId(4)],
            },
        },
        ScheduledEvent {
            at_tick: 120,
            action: EventAction::ClientPut {
                target: None,
                key: "k".to_string(),
                value: 20,
            },
        },
    ];

    let res = raft_core::run_simulation(&spec).expect("joint consensus sim");
    assert!(res.safety.all_passed(), "safety failed: {:?}", res.safety);
    let final_detail = res.tick_details.last().expect("final tick");
    // Final active voters on C, D, E must be {C, D, E}, and A (old leader) must not be Leader.
    assert_ne!(final_detail.nodes[0].role, Role::Leader);
    for id in [2usize, 3, 4] {
        assert_eq!(
            final_detail.nodes[id].config.c_old,
            vec![NodeId(2), NodeId(3), NodeId(4)].into_iter().collect()
        );
        assert!(final_detail.nodes[id].config.c_new.is_none());
        assert_eq!(final_detail.nodes[id].kv_store.get("k"), Some(&20));
    }
}

#[test]
fn figure8_leader_does_not_commit_prior_term_entry_before_current_term_replicates() {
    let mut flags = base_flags();
    flags.append_noop_on_election = false;
    flags.pre_vote = false;
    flags.check_quorum = false;

    // 5-node cluster: elect leader A in term 1, write x=10 while {C,D,E} are partitioned
    // so only {A, B} hold index 1 (term 1). Then isolate A,B so {C,D,E} elect in term 2,
    // crash that leader, heal A with {B,C} so A wins term 3 with index 1 (term 1) replicated to
    // majority {A, B, C} — verify index 1 does NOT commit until a term-3 write commits!
    let mut spec = ScenarioSpec::new(5, 19, 170, flags);
    let mut events = Vec::new();
    // At tick 22 (right after A wins term 1), partition {0,1} from {2,3,4}.
    for a in [0u8, 1] {
        for b in [2u8, 3, 4] {
            for (u, v) in [(a, b), (b, a)] {
                events.push(ScheduledEvent {
                    at_tick: 22,
                    action: EventAction::SetLink {
                        from: NodeId(u),
                        to: NodeId(v),
                        up: false,
                        drop_heartbeats_only: false,
                        delay_ticks: 2,
                        jitter_ticks: 0,
                        drop_rate_pct: 0,
                    },
                });
            }
        }
    }
    // Client writes x=10 to A at tick 25 (replicates only to A & B, stays uncommitted in term 1).
    events.push(ScheduledEvent {
        at_tick: 25,
        action: EventAction::ClientPut {
            target: Some(NodeId(0)),
            key: "x".to_string(),
            value: 10,
        },
    });
    // Crash A at tick 34 so {2,3,4} elect a term-2 leader without x=10, then crash {3,4} and restart A,
    // heal {0,1,2} so A wins a higher term carrying term-1 entry at index 1.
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
        events.push(ScheduledEvent {
            at_tick: 60,
            action: EventAction::SetLink {
                from: NodeId(u),
                to: NodeId(v),
                up: true,
                drop_heartbeats_only: false,
                delay_ticks: 2,
                jitter_ticks: 0,
                drop_rate_pct: 0,
            },
        });
    }
    // Deliver a current-term write at tick 130 so both index 1 and index 2 commit safely.
    events.push(ScheduledEvent {
        at_tick: 130,
        action: EventAction::ClientPut {
            target: None,
            key: "x".to_string(),
            value: 20,
        },
    });
    spec.events = events;

    let res = raft_core::run_simulation(&spec).expect("figure8 sim");
    assert!(res.safety.all_passed(), "safety failed: {:?}", res.safety);
    // Check that before tick 130, no leader in term > 1 directly committed an index whose term < leader.term
    // without a current-term entry at or above it.
    for tick in &res.tick_details {
        for node in &tick.nodes {
            if node.role == Role::Leader && node.commit_index > 0 {
                let committed = node
                    .log
                    .iter()
                    .find(|e| e.index == node.commit_index)
                    .expect("committed entry must exist");
                assert!(
                    committed.term == node.current_term || node.current_term == 1,
                    "Figure 8 violation at tick {}: leader {} in term {} committed index {} from prior term {}",
                    tick.tick,
                    node.id,
                    node.current_term,
                    committed.index,
                    committed.term
                );
            }
        }
    }
}

#[test]
fn heartbeat_only_drop_and_crash_restart_preserve_persistence() {
    let mut flags = base_flags();
    flags.pre_vote = true;
    flags.check_quorum = true;
    let mut spec = ScenarioSpec::new(3, 19, 140, flags);
    spec.events = vec![
        ScheduledEvent {
            at_tick: 28,
            action: EventAction::ClientPut {
                target: None,
                key: "a".to_string(),
                value: 42,
            },
        },
        ScheduledEvent {
            at_tick: 45,
            action: EventAction::SetLink {
                from: NodeId(0),
                to: NodeId(1),
                up: true,
                drop_heartbeats_only: true,
                delay_ticks: 2,
                jitter_ticks: 0,
                drop_rate_pct: 0,
            },
        },
        ScheduledEvent {
            at_tick: 45,
            action: EventAction::SetLink {
                from: NodeId(1),
                to: NodeId(0),
                up: true,
                drop_heartbeats_only: true,
                delay_ticks: 2,
                jitter_ticks: 0,
                drop_rate_pct: 0,
            },
        },
        ScheduledEvent {
            at_tick: 55,
            action: EventAction::CrashNode { node: NodeId(2) },
        },
        ScheduledEvent {
            at_tick: 85,
            action: EventAction::RestartNode { node: NodeId(2) },
        },
    ];

    let res = raft_core::run_simulation(&spec).expect("hb + crash sim");
    assert!(res.safety.all_passed());
    assert!(
        res.metrics.dropped_by_heartbeat_filter > 0,
        "expected heartbeat filter drops > 0"
    );
    // Restarted node C (2) must replay persistent log and recover a=42.
    let last = res.tick_details.last().expect("final tick");
    assert_eq!(last.nodes[2].kv_store.get("a"), Some(&42));
}

#[test]
fn scenario_validation_rejects_out_of_bounds_inputs() {
    let flags = base_flags();
    assert!(ScenarioSpec::new(4, 1, 100, flags).validate().is_err());
    assert!(ScenarioSpec::new(5, 1, 0, flags).validate().is_err());
    assert!(ScenarioSpec::new(5, 1, 401, flags).validate().is_err());

    let mut bad_key = ScenarioSpec::new(3, 1, 50, flags);
    bad_key.events.push(ScheduledEvent {
        at_tick: 10,
        action: EventAction::ClientPut {
            target: None,
            key: "bad key!".to_string(),
            value: 1,
        },
    });
    assert!(bad_key.validate().is_err());

    let mut bad_clock = ScenarioSpec::new(3, 1, 50, flags);
    bad_clock.events.push(ScheduledEvent {
        at_tick: 10,
        action: EventAction::SetClockRate {
            node: NodeId(0),
            rate_milli: 5_000,
        },
    });
    assert!(bad_clock.validate().is_err());
}

#[test]
fn joint_consensus_blocks_commit_when_new_quorum_is_partitioned() {
    let mut flags = base_flags();
    flags.pre_vote = true;
    flags.check_quorum = true;
    let mut spec = ScenarioSpec::new(5, 19, 190, flags);
    spec.initial_voters = vec![NodeId(0), NodeId(1), NodeId(2)];
    let mut events = vec![
        ScheduledEvent {
            at_tick: 32,
            action: EventAction::ClientPut {
                target: None,
                key: "v".to_string(),
                value: 1,
            },
        },
        // Partition D(3) and E(4) before proposing C_{old,new} -> {C,D,E} so C_new has only {C} (1/3 < majority).
    ];
    for p in [3u8, 4] {
        for q in 0..3u8 {
            for (u, v) in [(p, q), (q, p)] {
                events.push(ScheduledEvent {
                    at_tick: 44,
                    action: EventAction::SetLink {
                        from: NodeId(u),
                        to: NodeId(v),
                        up: false,
                        drop_heartbeats_only: false,
                        delay_ticks: 2,
                        jitter_ticks: 0,
                        drop_rate_pct: 0,
                    },
                });
            }
        }
    }
    events.push(ScheduledEvent {
        at_tick: 46,
        action: EventAction::StartConfigChange {
            new_voters: vec![NodeId(2), NodeId(3), NodeId(4)],
        },
    });
    // Heal at tick 80 so C_{old,new} and C_new can commit cleanly.
    for p in [3u8, 4] {
        for q in 0..3u8 {
            for (u, v) in [(p, q), (q, p)] {
                events.push(ScheduledEvent {
                    at_tick: 80,
                    action: EventAction::SetLink {
                        from: NodeId(u),
                        to: NodeId(v),
                        up: true,
                        drop_heartbeats_only: false,
                        delay_ticks: 2,
                        jitter_ticks: 0,
                        drop_rate_pct: 0,
                    },
                });
            }
        }
    }
    events.push(ScheduledEvent {
        at_tick: 150,
        action: EventAction::ClientPut {
            target: None,
            key: "v".to_string(),
            value: 2,
        },
    });
    spec.events = events;

    let res = raft_core::run_simulation(&spec).expect("joint partition sim");
    assert!(res.safety.all_passed(), "safety failed: {:?}", res.safety);
    // At tick 70 (while D and E are partitioned), config MUST still be joint (cannot commit C_{old,new} without C_new quorum).
    let mid = &res.tick_details[70];
    assert!(
        mid.nodes[0].config.is_joint(),
        "C_{{old,new}} must remain joint while C_new lacks majority"
    );
    // By tick 190 after heal, C_new = {C,D,E} owns the cluster and committed v=2.
    let end = res.tick_details.last().expect("final tick");
    for id in [2usize, 3, 4] {
        assert!(!end.nodes[id].config.is_joint());
        assert_eq!(end.nodes[id].kv_store.get("v"), Some(&2));
    }
}

#[test]
fn deterministic_trace_hash_matches_across_repeated_runs() {
    let flags = base_flags();
    let spec = ScenarioSpec::new(5, 42, 120, flags);
    let r1 = raft_core::run_simulation(&spec).expect("run 1");
    let r2 = raft_core::run_simulation(&spec).expect("run 2");
    assert_eq!(r1.trace_sha256, r2.trace_sha256);
    assert_eq!(r1.trace_sha256.len(), 64);
}

#[test]
fn v01_six_presets_preserve_canonical_trace_hashes() {
    let pinned = [
        (
            "asymmetric-prevote",
            "17bd46f2496d6277bdbae52a550e7753081d28b90f9c6858df59f065ad915997",
        ),
        (
            "asymmetric-triangle-liveness",
            "d13312c7fb5be00cd798a653639432932c328931325bc5301bbb9974291e9d2d",
        ),
        (
            "figure8-commit",
            "a975608cac74d71861ea82e9f61c834f6e7a8009ec59a8109614be64468ed68f",
        ),
        (
            "joint-consensus",
            "7b4230b649b9ba1e7b0f8a6840d1cb409e3cd4341dea4ea1d92d5d4d260778f4",
        ),
        (
            "lease-clock-skew",
            "fb7db44e96f267602d41dd81e07af2e3bec3367a82e2cc8e6c2d5d59bc42b89f",
        ),
        (
            "stale-leader-read",
            "f96e320612e94e9fbe43d66ba6702cb3a34dbaa644e14bca312f9df5a208cc9e",
        ),
    ];
    for (id, expected_sha) in pinned {
        let spec = raft_core::preset_spec(id).expect("v0.1 preset must exist");
        let sim = raft_core::run_simulation(&spec).expect("v0.1 preset must run");
        assert_eq!(
            sim.trace_sha256, expected_sha,
            "v0.1 preset {id} trace digest drifted from pinned canonical value"
        );
    }
}
