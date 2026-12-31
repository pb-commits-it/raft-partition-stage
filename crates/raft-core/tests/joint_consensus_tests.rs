use raft_core::rng::SplitMix64;
use raft_core::{
    check_linearizability, preset_spec, run_simulation, ClientOpKind, ClientOpStatus, ClientOutput,
    EventAction, LinearizabilityStatus, NodeId, RaftFlags, ReadMode, Role, ScenarioSpec,
    ScheduledEvent,
};

fn link_ev(at_tick: u64, from: u8, to: u8, up: bool, delay_ticks: u64) -> ScheduledEvent {
    ScheduledEvent {
        at_tick,
        action: EventAction::SetLink {
            from: NodeId(from),
            to: NodeId(to),
            up,
            drop_heartbeats_only: false,
            delay_ticks,
            jitter_ticks: 0,
            drop_rate_pct: 0,
        },
    }
}

#[test]
fn transfer_leadership_preserves_lease_read_linearizability_with_return_path_cut() {
    // 1. Direct return-path cut immediately after TimeoutNow fires at 1.0x clock (zero drift).
    let flags = RaftFlags {
        pre_vote: false,
        check_quorum: true,
        read_mode: ReadMode::LeaseRead,
        append_noop_on_election: true,
        election_timeout_min: 15,
        election_timeout_max: 28,
        heartbeat_interval: 5,
        lease_duration: 12,
        ..RaftFlags::default()
    };

    let mut events = Vec::new();
    // Set uniform 1-tick propagation across all directed links at tick 0.
    for u in 0..5u8 {
        for v in 0..5u8 {
            if u != v {
                events.push(link_ev(0, u, v, true, 1));
            }
        }
    }
    events.push(ScheduledEvent {
        at_tick: 34,
        action: EventAction::ClientPut {
            target: None,
            key: "x".to_string(),
            value: 1,
        },
    });
    // Trigger leadership transfer from A(0) to C(2) at tick 42, then cut all return paths into A
    // at tick 43 so A stays unaware of term 2 inside its former 12-tick lease window.
    events.push(ScheduledEvent {
        at_tick: 42,
        action: EventAction::TransferLeadership { target: NodeId(2) },
    });
    for p in 1..5u8 {
        events.push(link_ev(43, p, 0, false, 1));
    }
    events.push(ScheduledEvent {
        at_tick: 48,
        action: EventAction::ClientPut {
            target: Some(NodeId(2)),
            key: "x".to_string(),
            value: 2,
        },
    });
    for get_tick in [50u64, 51, 52, 53] {
        events.push(ScheduledEvent {
            at_tick: get_tick,
            action: EventAction::ClientGet {
                target: Some(NodeId(0)),
                key: "x".to_string(),
            },
        });
    }

    let mut spec = ScenarioSpec::new(5, 19, 90, flags);
    spec.events = events;
    let res = run_simulation(&spec).expect("lease transfer cut sim");
    assert!(res.safety.all_passed(), "safety failed: {:?}", res.safety);
    assert!(res.metrics.timeout_now_transfers >= 1);

    let put2 = res
        .client_ops
        .iter()
        .find(|op| matches!(op.kind, ClientOpKind::Put { value: 2 }))
        .expect("PUT x=2 op");
    assert_eq!(
        put2.status,
        ClientOpStatus::Completed,
        "new leader C must commit x=2"
    );

    let lin = check_linearizability(&res.client_ops);
    assert_eq!(
        lin.status,
        LinearizabilityStatus::Linearizable,
        "LeaseRead must remain linearizable across TimeoutNow transfer: {:?}",
        lin
    );
    for op in res
        .client_ops
        .iter()
        .filter(|op| matches!(op.kind, ClientOpKind::Get) && op.target_node == NodeId(0))
    {
        assert_ne!(
            op.output,
            Some(ClientOutput::Value(Some(1))),
            "old leader A must never serve stale value 1 after initiating transfer: {:?}",
            op
        );
        assert!(
            matches!(
                op.status,
                ClientOpStatus::ReadAbortedLeaseExpired | ClientOpStatus::RejectedNotLeader
            ),
            "expected lease-expired abort or not-leader rejection, got {:?}",
            op
        );
    }

    // 2. Aborted transfer + delayed TimeoutNowReq variant: TimeoutNow delayed 35 ticks (> election_timeout_max=28)
    // so A aborts its transfer first, yet keeps lease_revoked_for_term = true so a delayed TimeoutNow
    // electing C still cannot cause a stale LeaseRead on A.
    let mut delayed_events = Vec::new();
    for u in 0..5u8 {
        for v in 0..5u8 {
            if u != v {
                delayed_events.push(link_ev(0, u, v, true, 1));
            }
        }
    }
    delayed_events.push(ScheduledEvent {
        at_tick: 34,
        action: EventAction::ClientPut {
            target: None,
            key: "x".to_string(),
            value: 1,
        },
    });
    // Slow A -> C link to 35 ticks right before TransferLeadership so TimeoutNowReq lands at tick 77
    // AFTER A's transfer aborts at tick 42 + 28 = 70.
    delayed_events.push(link_ev(41, 0, 2, true, 35));
    delayed_events.push(ScheduledEvent {
        at_tick: 42,
        action: EventAction::TransferLeadership { target: NodeId(2) },
    });
    // Restore A -> C latency after TimeoutNow is sent, then cut return paths to A right before t77.
    delayed_events.push(link_ev(43, 0, 2, true, 1));
    for p in 1..5u8 {
        delayed_events.push(link_ev(76, p, 0, false, 1));
    }
    delayed_events.push(ScheduledEvent {
        at_tick: 80,
        action: EventAction::ClientPut {
            target: Some(NodeId(2)),
            key: "x".to_string(),
            value: 2,
        },
    });
    // Probe old leader A across ticks 81..=90 (spanning inside A's pre-cut heartbeat lease window)
    // so re-arming the lease after transfer abort would serve stale value 1 and fail linearizability.
    for get_tick in 81..=90u64 {
        delayed_events.push(ScheduledEvent {
            at_tick: get_tick,
            action: EventAction::ClientGet {
                target: Some(NodeId(0)),
                key: "x".to_string(),
            },
        });
    }

    let mut delayed_spec = ScenarioSpec::new(5, 19, 120, flags);
    delayed_spec.events = delayed_events;
    let delayed_res = run_simulation(&delayed_spec).expect("delayed timeout_now sim");
    assert!(
        delayed_res.safety.all_passed(),
        "delayed safety failed: {:?}",
        delayed_res.safety
    );
    let delayed_put2 = delayed_res
        .client_ops
        .iter()
        .find(|op| matches!(op.kind, ClientOpKind::Put { value: 2 }))
        .expect("delayed PUT x=2 op");
    assert_eq!(
        delayed_put2.status,
        ClientOpStatus::Completed,
        "new leader C must commit x=2 after delayed TimeoutNow"
    );
    let gets_on_a_after_put_while_a_leads = delayed_res
        .client_ops
        .iter()
        .filter(|op| matches!(op.kind, ClientOpKind::Get) && op.target_node == NodeId(0))
        .filter(|op| op.invoke_tick > delayed_put2.return_tick.unwrap_or(u64::MAX))
        .filter(|op| {
            delayed_res.tick_details[op.invoke_tick as usize].nodes[0].role == Role::Leader
        })
        .count();
    assert!(
        gets_on_a_after_put_while_a_leads >= 1,
        "expected at least one GET on old leader A after PUT x=2 completed while A still believed it led"
    );
    let delayed_lin = check_linearizability(&delayed_res.client_ops);
    assert_eq!(
        delayed_lin.status,
        LinearizabilityStatus::Linearizable,
        "LeaseRead must stay linearizable even after transfer abort + delayed TimeoutNow: {:?}",
        delayed_lin
    );
    for op in delayed_res
        .client_ops
        .iter()
        .filter(|op| matches!(op.kind, ClientOpKind::Get) && op.target_node == NodeId(0))
    {
        assert_ne!(
            op.output,
            Some(ClientOutput::Value(Some(1))),
            "old leader A served stale value 1 after post-abort delayed TimeoutNow: {:?}",
            op
        );
        assert!(
            matches!(
                op.status,
                ClientOpStatus::ReadAbortedLeaseExpired | ClientOpStatus::RejectedNotLeader
            ),
            "expected lease-expired abort or not-leader rejection on old leader A, got {:?}",
            op
        );
    }
}

#[test]
fn lease_read_plus_random_transfer_leadership_100_seed_fuzz_stays_linearizable() {
    for seed in 1..=100u64 {
        let mut rng = SplitMix64::new(seed ^ 0xBEEF_CAFE_2026_0202);
        let node_count = if seed % 4 == 0 { 3 } else { 5 };
        let flags = RaftFlags {
            pre_vote: seed % 2 == 0,
            check_quorum: true,
            read_mode: ReadMode::LeaseRead,
            append_noop_on_election: true,
            election_timeout_min: 15,
            election_timeout_max: 26,
            heartbeat_interval: 5,
            lease_duration: 11,
            snapshot_threshold: if seed % 3 == 0 { 4 } else { 0 },
            snapshot_chunk_entries: 2,
            require_learner_catchup: seed % 5 == 0,
            transfer_leadership_on_stepdown: true,
            ..RaftFlags::default()
        };
        let mut spec = ScenarioSpec::new(node_count, seed, 130, flags);
        if node_count == 5 && seed % 7 == 0 {
            spec.initial_voters = vec![NodeId(0), NodeId(1), NodeId(2)];
        }
        let mut events = Vec::new();
        let num_events = rng.gen_range_inclusive(8, 14);
        for e in 0..num_events {
            let at_tick = rng.gen_range_inclusive(20, 118);
            let roll = rng.gen_range_inclusive(0, 99);
            let action = if roll < 22 {
                // Random directional cut / heal (including return-path cuts), clocks fixed at 1.0x.
                let from = NodeId(rng.gen_range_inclusive(0, u64::from(node_count - 1)) as u8);
                let mut to = NodeId(rng.gen_range_inclusive(0, u64::from(node_count - 1)) as u8);
                if to == from {
                    to = NodeId((from.0 + 1) % node_count);
                }
                EventAction::SetLink {
                    from,
                    to,
                    up: rng.gen_range_inclusive(0, 1) == 1,
                    drop_heartbeats_only: false,
                    delay_ticks: rng.gen_range_inclusive(1, 6),
                    jitter_ticks: rng.gen_range_inclusive(0, 1),
                    drop_rate_pct: 0,
                }
            } else if roll < 40 {
                EventAction::TransferLeadership {
                    target: NodeId(rng.gen_range_inclusive(0, u64::from(node_count - 1)) as u8),
                }
            } else if roll < 48 && node_count == 5 {
                EventAction::StartConfigChange {
                    new_voters: vec![NodeId(2), NodeId(3), NodeId(4)],
                }
            } else if roll < 74 {
                EventAction::ClientPut {
                    target: None,
                    key: if e % 2 == 0 { "x" } else { "y" }.to_string(),
                    value: rng.gen_range_inclusive(1, 50) as i64,
                }
            } else {
                EventAction::ClientGet {
                    target: Some(NodeId(
                        rng.gen_range_inclusive(0, u64::from(node_count - 1)) as u8,
                    )),
                    key: if e % 2 == 0 { "x" } else { "y" }.to_string(),
                }
            };
            events.push(ScheduledEvent { at_tick, action });
        }
        events.sort_by_key(|ev| ev.at_tick);
        spec.events = events;

        let res = run_simulation(&spec).expect("lease transfer fuzz sim");
        assert!(
            res.safety.all_passed(),
            "seed {seed} violated Raft safety under LeaseRead + TransferLeadership: {:?}",
            res.safety
        );
        let lin = check_linearizability(&res.client_ops);
        assert_eq!(
            lin.status,
            LinearizabilityStatus::Linearizable,
            "seed {seed} violated linearizability under LeaseRead + TransferLeadership (all clocks 1.0x): {:?}\nops={:?}",
            lin,
            res.client_ops
        );
    }
}

#[test]
fn disjoint_joint_quorum_split_vote_prevents_dual_leaders_and_preset_08_passes() {
    let spec = preset_spec("joint-split-vote-transfer")
        .expect("joint-split-vote-transfer preset must exist");
    let res = run_simulation(&spec).expect("preset 08 sim");
    assert!(
        res.safety.all_passed(),
        "preset 08 violated Raft safety: {:?}",
        res.safety
    );
    let lin = check_linearizability(&res.client_ops);
    assert_eq!(lin.status, LinearizabilityStatus::Linearizable);
    assert!(
        res.metrics.joint_config_transitions >= 1,
        "expected joint_config_transitions >= 1"
    );
    assert!(
        res.metrics.timeout_now_transfers >= 1,
        "expected timeout_now_transfers >= 1, got {}",
        res.metrics.timeout_now_transfers
    );

    // Verify no term ever has dual leaders.
    for td in &res.tick_details {
        let leaders_same_term: Vec<(u64, NodeId)> = td
            .nodes
            .iter()
            .filter(|n| !n.crashed && n.role == Role::Leader)
            .map(|n| (n.current_term, n.id))
            .collect();
        for i in 0..leaders_same_term.len() {
            for j in (i + 1)..leaders_same_term.len() {
                assert_ne!(
                    leaders_same_term[i].0, leaders_same_term[j].0,
                    "dual leaders in same term at tick {}",
                    td.tick
                );
            }
        }
    }

    let end = res.tick_details.last().expect("final tick");
    for id in [2usize, 3, 4] {
        assert!(!end.nodes[id].config.is_joint());
        assert_eq!(end.nodes[id].kv_store.get("x"), Some(&2));
    }
}

#[test]
fn uncommitted_joint_config_is_rolled_back_by_higher_term_leader() {
    let flags = RaftFlags {
        pre_vote: false,
        check_quorum: false,
        read_mode: ReadMode::ReadIndex,
        ..RaftFlags::default()
    };
    let mut events = vec![ScheduledEvent {
        at_tick: 30,
        action: EventAction::ClientPut {
            target: None,
            key: "x".to_string(),
            value: 1,
        },
    }];
    // Partition leader A(0) completely from {B, C, D, E} at tick 42, then propose ConfigJoint on A
    // at tick 44 so ConfigJoint is appended only on A and never committed.
    for p in 1..5u8 {
        events.push(link_ev(42, 0, p, false, 2));
        events.push(link_ev(42, p, 0, false, 2));
    }
    events.push(ScheduledEvent {
        at_tick: 44,
        action: EventAction::StartConfigChange {
            new_voters: vec![NodeId(2), NodeId(3), NodeId(4)],
        },
    });
    // Majority {B, C} in C_old={A,B,C} elect a term-2 leader and commit x=2 at tick 92.
    events.push(ScheduledEvent {
        at_tick: 92,
        action: EventAction::ClientPut {
            target: None,
            key: "x".to_string(),
            value: 2,
        },
    });
    // Heal A at tick 110 -> A rolls back its uncommitted ConfigJoint entry!
    for p in 1..5u8 {
        events.push(link_ev(110, 0, p, true, 2));
        events.push(link_ev(110, p, 0, true, 2));
    }

    let mut spec = ScenarioSpec::new(5, 19, 160, flags);
    spec.initial_voters = vec![NodeId(0), NodeId(1), NodeId(2)];
    spec.events = events;

    let res = run_simulation(&spec).expect("config rollback sim");
    assert!(res.safety.all_passed(), "safety failed: {:?}", res.safety);
    assert!(
        res.metrics.config_rollbacks >= 1,
        "expected config_rollbacks >= 1 when isolated A's uncommitted ConfigJoint is truncated"
    );
    let end = res.tick_details.last().expect("final tick");
    assert!(!end.nodes[0].config.is_joint());
    assert_eq!(end.nodes[0].kv_store.get("x"), Some(&2));
}

#[test]
fn timeout_now_handoff_completes_quickly_with_prevote_and_check_quorum() {
    let flags = RaftFlags {
        pre_vote: true,
        check_quorum: true,
        read_mode: ReadMode::ReadIndex,
        ..RaftFlags::default()
    };
    let mut spec = ScenarioSpec::new(5, 19, 100, flags);
    spec.events = vec![
        ScheduledEvent {
            at_tick: 30,
            action: EventAction::ClientPut {
                target: None,
                key: "k".to_string(),
                value: 7,
            },
        },
        ScheduledEvent {
            at_tick: 45,
            action: EventAction::TransferLeadership { target: NodeId(2) },
        },
    ];

    let res = run_simulation(&spec).expect("timeout_now handoff sim");
    assert!(res.safety.all_passed(), "safety failed: {:?}", res.safety);
    assert!(res.metrics.timeout_now_transfers >= 1);

    let elected_tick = res
        .tick_details
        .iter()
        .find(|td| td.tick >= 45 && td.nodes[2].role == Role::Leader)
        .map(|td| td.tick)
        .expect("target node C must become leader via TimeoutNow");
    assert!(
        elected_tick <= 53,
        "TimeoutNow handoff took {} ticks (expected <= 8 ticks)",
        elected_tick - 45
    );
}

#[test]
fn learner_catchup_gating_defers_joint_config_rejects_overlap_and_times_out() {
    // Part 1: Defer while learner E is partitioned, reject overlap, proceed once E heals and catches up.
    let flags = RaftFlags {
        pre_vote: true,
        check_quorum: true,
        read_mode: ReadMode::ReadIndex,
        require_learner_catchup: true,
        transfer_leadership_on_stepdown: true,
        ..RaftFlags::default()
    };
    let mut events = Vec::new();
    for p in 0..4u8 {
        events.push(link_ev(24, p, 4, false, 2));
        events.push(link_ev(24, 4, p, false, 2));
    }
    for (i, tick) in [30u64, 36, 42].into_iter().enumerate() {
        events.push(ScheduledEvent {
            at_tick: tick,
            action: EventAction::ClientPut {
                target: None,
                key: format!("k{i}"),
                value: (i as i64) + 1,
            },
        });
    }
    // Propose {C, D, E} while learner E is partitioned and lagging.
    events.push(ScheduledEvent {
        at_tick: 50,
        action: EventAction::StartConfigChange {
            new_voters: vec![NodeId(2), NodeId(3), NodeId(4)],
        },
    });
    // Overlapping config change while pending must be ignored/rejected.
    events.push(ScheduledEvent {
        at_tick: 54,
        action: EventAction::StartConfigChange {
            new_voters: vec![NodeId(0), NodeId(1), NodeId(3)],
        },
    });
    // Heal E at tick 62 (within 2 * election_timeout_max = 56 ticks of tick 50).
    for p in 0..4u8 {
        events.push(link_ev(62, p, 4, true, 2));
        events.push(link_ev(62, 4, p, true, 2));
    }

    let mut spec = ScenarioSpec::new(5, 19, 180, flags);
    spec.initial_voters = vec![NodeId(0), NodeId(1), NodeId(2)];
    spec.events = events;

    let res = run_simulation(&spec).expect("learner catchup gating sim");
    assert!(res.safety.all_passed(), "safety failed: {:?}", res.safety);
    // At tick 60 (while E is still partitioned), leader A must NOT yet have entered joint config.
    assert!(
        !res.tick_details[60].nodes[0].config.is_joint(),
        "leader entered joint config before lagging learner E caught up"
    );
    // After heal, migration to {C, D, E} completes cleanly.
    let end = res.tick_details.last().expect("final tick");
    for id in [2usize, 3, 4] {
        assert_eq!(
            end.nodes[id].config.c_old,
            vec![NodeId(2), NodeId(3), NodeId(4)].into_iter().collect()
        );
        assert!(!end.nodes[id].config.is_joint());
    }

    // Part 2: Pending reconfig aborts cleanly after 2 * election_timeout_max when learner stays dead.
    let mut timeout_events = Vec::new();
    for p in 0..4u8 {
        timeout_events.push(link_ev(24, p, 4, false, 2));
        timeout_events.push(link_ev(24, 4, p, false, 2));
    }
    for (i, tick) in [30u64, 36, 42].into_iter().enumerate() {
        timeout_events.push(ScheduledEvent {
            at_tick: tick,
            action: EventAction::ClientPut {
                target: None,
                key: format!("t{i}"),
                value: (i as i64) + 1,
            },
        });
    }
    timeout_events.push(ScheduledEvent {
        at_tick: 50,
        action: EventAction::StartConfigChange {
            new_voters: vec![NodeId(2), NodeId(3), NodeId(4)],
        },
    });
    // Wait past 50 + 2 * 28 = 106 ticks -> at tick 112 pending_reconfig has timed out, so a new
    // reconfiguration to caught-up voters {A, B, D} succeeds!
    timeout_events.push(ScheduledEvent {
        at_tick: 112,
        action: EventAction::StartConfigChange {
            new_voters: vec![NodeId(0), NodeId(1), NodeId(3)],
        },
    });
    let mut timeout_spec = ScenarioSpec::new(5, 19, 190, flags);
    timeout_spec.initial_voters = vec![NodeId(0), NodeId(1), NodeId(2)];
    timeout_spec.events = timeout_events;

    let res_to = run_simulation(&timeout_spec).expect("catchup timeout sim");
    assert!(res_to.safety.all_passed());
    let end_to = res_to.tick_details.last().expect("final tick");
    for id in [0usize, 1, 3] {
        assert_eq!(
            end_to.nodes[id].config.c_old,
            vec![NodeId(0), NodeId(1), NodeId(3)].into_iter().collect()
        );
    }
}
