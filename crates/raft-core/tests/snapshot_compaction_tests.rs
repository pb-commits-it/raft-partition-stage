use raft_core::raft::{canonical_snapshot_digest, NodeEffect, OutboundRpc, RaftNode};
use raft_core::rng::SplitMix64;
use raft_core::{
    check_linearizability, preset_spec, run_simulation, ClientOpStatus, ClusterConfig, Command,
    EventAction, LinearizabilityStatus, LogEntry, MsgStatus, NodeId, RaftFlags, ReadMode, Role,
    RpcPayload, ScenarioSpec, ScheduledEvent,
};
use std::collections::BTreeMap;

fn link_ev_delay(at_tick: u64, from: u8, to: u8, up: bool, delay_ticks: u64) -> ScheduledEvent {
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

fn link_ev(at_tick: u64, from: u8, to: u8, up: bool) -> ScheduledEvent {
    link_ev_delay(at_tick, from, to, up, 2)
}

#[test]
fn preset_snapshot_chunk_chaos_recovers_under_drop_reorder_and_duplicate_faults() {
    let spec = preset_spec("snapshot-chunk-chaos").expect("snapshot-chunk-chaos preset must exist");
    let res = run_simulation(&spec).expect("snapshot-chunk-chaos simulation must succeed");

    assert!(
        res.safety.all_passed(),
        "snapshot-chunk-chaos violated safety: {:?}",
        res.safety
    );
    let lin = check_linearizability(&res.client_ops);
    assert_eq!(
        lin.status,
        LinearizabilityStatus::Linearizable,
        "snapshot-chunk-chaos must be linearizable: {:?}",
        lin
    );

    assert!(
        res.metrics.snapshots_taken >= 1,
        "expected snapshots_taken >= 1, got {}",
        res.metrics.snapshots_taken
    );
    assert!(
        res.metrics.snapshots_installed >= 1,
        "expected snapshots_installed >= 1, got {}",
        res.metrics.snapshots_installed
    );
    assert!(
        res.metrics.snapshot_chunks_dropped >= 1,
        "expected snapshot_chunks_dropped >= 1, got {}",
        res.metrics.snapshot_chunks_dropped
    );
    assert!(
        res.metrics.snapshot_chunks_reordered >= 1,
        "expected snapshot_chunks_reordered >= 1, got {}",
        res.metrics.snapshot_chunks_reordered
    );
    assert!(
        res.metrics.snapshot_chunks_duplicated >= 1,
        "expected snapshot_chunks_duplicated >= 1, got {}",
        res.metrics.snapshot_chunks_duplicated
    );

    // Every chunk fault must fire on live chunks transmitted at or after the heal tick (78).
    let faulted_chunks: Vec<_> = res
        .messages
        .iter()
        .filter(|m| m.status == MsgStatus::DroppedByChunkFault || m.reordered || m.duplicated)
        .collect();
    assert!(
        faulted_chunks.len() >= 3,
        "expected >= 3 faulted snapshot chunks, got {}",
        faulted_chunks.len()
    );
    for m in faulted_chunks {
        assert!(
            m.send_tick >= 78,
            "chunk fault fired before heal tick 78 on msg #{}: send_tick={}",
            m.msg_id,
            m.send_tick
        );
    }

    let final_tick = res.tick_details.last().expect("final tick detail");
    let node_e = &final_tick.nodes[4];
    assert!(
        node_e.snapshot_last_index >= 4,
        "node E must install snapshot at index >= 4, got {}",
        node_e.snapshot_last_index
    );
    for (k, expected_v) in [
        ("k1", 10),
        ("k2", 20),
        ("k3", 30),
        ("k4", 40),
        ("k5", 50),
        ("k6", 60),
    ] {
        assert_eq!(
            node_e.kv_store.get(k),
            Some(&expected_v),
            "node E missing or mismatched key {k}"
        );
    }

    let get_op = res
        .client_ops
        .iter()
        .find(|op| op.key == "k6" && matches!(op.kind, raft_core::ClientOpKind::Get))
        .expect("final GET(k6) op");
    assert_eq!(get_op.status, ClientOpStatus::Completed);
}

#[test]
fn snapshot_threshold_one_audits_cleanly_on_three_and_five_node_clusters() {
    for node_count in [3u8, 5u8] {
        let flags = RaftFlags {
            pre_vote: true,
            check_quorum: true,
            read_mode: ReadMode::ReadIndex,
            snapshot_threshold: 1,
            snapshot_chunk_entries: 1,
            ..RaftFlags::default()
        };
        let mut spec = ScenarioSpec::new(node_count, 19, 140, flags);
        spec.events = vec![
            ScheduledEvent {
                at_tick: 28,
                action: EventAction::ClientPut {
                    target: None,
                    key: "a".to_string(),
                    value: 1,
                },
            },
            ScheduledEvent {
                at_tick: 38,
                action: EventAction::ClientPut {
                    target: None,
                    key: "b".to_string(),
                    value: 2,
                },
            },
            ScheduledEvent {
                at_tick: 48,
                action: EventAction::ClientCas {
                    target: None,
                    key: "a".to_string(),
                    expected: Some(1),
                    new_value: 11,
                },
            },
            ScheduledEvent {
                at_tick: 60,
                action: EventAction::ClientPut {
                    target: None,
                    key: "c".to_string(),
                    value: 3,
                },
            },
            ScheduledEvent {
                at_tick: 90,
                action: EventAction::ClientGet {
                    target: None,
                    key: "a".to_string(),
                },
            },
        ];

        let res = run_simulation(&spec).expect("threshold=1 simulation must succeed");
        assert!(
            res.safety.all_passed(),
            "node_count={node_count} threshold=1 safety failed: {:?}",
            res.safety
        );
        assert!(
            res.metrics.snapshots_taken >= 4,
            "node_count={node_count} expected >= 4 snapshots taken, got {}",
            res.metrics.snapshots_taken
        );
        let lin = check_linearizability(&res.client_ops);
        assert_eq!(lin.status, LinearizabilityStatus::Linearizable);
        let end = res.tick_details.last().expect("final tick");
        for node in &end.nodes {
            assert_eq!(node.kv_store.get("a"), Some(&11));
            assert_eq!(node.kv_store.get("b"), Some(&2));
            assert_eq!(node.kv_store.get("c"), Some(&3));
        }
    }
}

#[test]
fn crash_and_restart_preserves_persistent_snapshot_and_replays_suffix() {
    let flags = RaftFlags {
        pre_vote: true,
        check_quorum: true,
        read_mode: ReadMode::ReadIndex,
        snapshot_threshold: 0,
        snapshot_chunk_entries: 2,
        ..RaftFlags::default()
    };
    let mut spec = ScenarioSpec::new(5, 19, 170, flags);
    spec.events = vec![
        ScheduledEvent {
            at_tick: 30,
            action: EventAction::ClientPut {
                target: None,
                key: "k1".to_string(),
                value: 100,
            },
        },
        ScheduledEvent {
            at_tick: 38,
            action: EventAction::ClientPut {
                target: None,
                key: "k2".to_string(),
                value: 200,
            },
        },
        ScheduledEvent {
            at_tick: 52,
            action: EventAction::TriggerSnapshot { node: NodeId(1) },
        },
        ScheduledEvent {
            at_tick: 60,
            action: EventAction::ClientPut {
                target: None,
                key: "k3".to_string(),
                value: 300,
            },
        },
        ScheduledEvent {
            at_tick: 76,
            action: EventAction::CrashNode { node: NodeId(1) },
        },
        ScheduledEvent {
            at_tick: 95,
            action: EventAction::RestartNode { node: NodeId(1) },
        },
        ScheduledEvent {
            at_tick: 120,
            action: EventAction::ClientPut {
                target: None,
                key: "k4".to_string(),
                value: 400,
            },
        },
    ];

    let res = run_simulation(&spec).expect("crash/restart snapshot sim");
    assert!(res.safety.all_passed(), "safety failed: {:?}", res.safety);
    let end = res.tick_details.last().expect("final tick");
    let node_b = &end.nodes[1];
    assert!(node_b.snapshot_last_index >= 3);
    assert_eq!(node_b.kv_store.get("k1"), Some(&100));
    assert_eq!(node_b.kv_store.get("k2"), Some(&200));
    assert_eq!(node_b.kv_store.get("k3"), Some(&300));
    assert_eq!(node_b.kv_store.get("k4"), Some(&400));
}

#[test]
fn follower_crash_and_restart_mid_transfer_completes_without_stalling() {
    let flags = RaftFlags {
        pre_vote: true,
        check_quorum: true,
        read_mode: ReadMode::ReadIndex,
        snapshot_threshold: 0,
        snapshot_chunk_entries: 1,
        ..RaftFlags::default()
    };
    // Sweep crash offsets across the entire transfer window (ticks 81..=96) so crashes land
    // after the leader has already recorded acknowledged chunks; if the leader OR-merged instead
    // of replacing its ack bitmap with the follower's reported progress, wiped chunks would never
    // be retransmitted and E would stall with an incomplete snapshot.
    let mut stalled = Vec::new();
    for crash_at in 81..=96u64 {
        let mut events = Vec::new();
        for p in 0..4u8 {
            events.push(link_ev_delay(24, p, 4, false, 1));
            events.push(link_ev_delay(24, 4, p, false, 1));
        }
        for i in 0..12u64 {
            events.push(ScheduledEvent {
                at_tick: 30 + i * 3,
                action: EventAction::ClientPut {
                    target: None,
                    key: format!("k{i:02}"),
                    value: (i as i64) + 1,
                },
            });
        }
        for n in 0..4u8 {
            events.push(ScheduledEvent {
                at_tick: 76,
                action: EventAction::TriggerSnapshot { node: NodeId(n) },
            });
        }
        for p in 0..4u8 {
            events.push(link_ev_delay(80, p, 4, true, 1));
            events.push(link_ev_delay(80, 4, p, true, 1));
        }
        events.push(ScheduledEvent {
            at_tick: crash_at,
            action: EventAction::CrashNode { node: NodeId(4) },
        });
        events.push(ScheduledEvent {
            at_tick: crash_at + 4,
            action: EventAction::RestartNode { node: NodeId(4) },
        });

        let mut spec = ScenarioSpec::new(5, 19, 260, flags);
        spec.events = events;
        let res = run_simulation(&spec).expect("mid-transfer crash sim");
        assert!(
            res.safety.all_passed(),
            "crash_at={crash_at} safety failed: {:?}",
            res.safety
        );

        let end = res.tick_details.last().expect("final tick");
        let node_e = &end.nodes[4];
        let all_keys_ok = res.metrics.snapshots_installed >= 1
            && node_e.snapshot_last_index >= 12
            && node_e.kv_store.len() == 12
            && (0..12u64)
                .all(|i| node_e.kv_store.get(&format!("k{i:02}")) == Some(&((i as i64) + 1)));
        if !all_keys_ok {
            stalled.push((crash_at, node_e.snapshot_last_index, node_e.kv_store.len()));
        }
    }
    assert!(
        stalled.is_empty(),
        "snapshot transfer stalled after follower wipe for crash offsets: {stalled:?}"
    );
}

#[test]
fn leader_recompaction_mid_transfer_resets_and_completes_newer_snapshot() {
    let flags = RaftFlags {
        pre_vote: true,
        check_quorum: true,
        read_mode: ReadMode::ReadIndex,
        snapshot_threshold: 0,
        snapshot_chunk_entries: 1,
        ..RaftFlags::default()
    };
    let mut events = Vec::new();
    for p in 0..4u8 {
        events.push(link_ev(24, p, 4, false));
        events.push(link_ev(24, 4, p, false));
    }
    for i in 0..6u64 {
        events.push(ScheduledEvent {
            at_tick: 30 + i * 5,
            action: EventAction::ClientPut {
                target: None,
                key: format!("a{i}"),
                value: (i as i64) + 10,
            },
        });
    }
    events.push(ScheduledEvent {
        at_tick: 66,
        action: EventAction::TriggerSnapshot { node: NodeId(0) },
    });
    for p in 0..4u8 {
        events.push(link_ev(70, p, 4, true));
        events.push(link_ev(70, 4, p, true));
    }
    // Delay chunk 0 by 20 ticks so snapshot #1 is still mid-transfer while leader writes and re-compacts.
    events.push(ScheduledEvent {
        at_tick: 70,
        action: EventAction::SetSnapshotChunkFault {
            from: NodeId(0),
            to: NodeId(4),
            drop_chunk: Some(2),
            reorder_delay_ticks: 20,
            duplicate_chunk: None,
        },
    });
    events.push(ScheduledEvent {
        at_tick: 71,
        action: EventAction::ClientPut {
            target: None,
            key: "b0".to_string(),
            value: 99,
        },
    });
    events.push(ScheduledEvent {
        at_tick: 74,
        action: EventAction::ClientPut {
            target: None,
            key: "b1".to_string(),
            value: 100,
        },
    });
    events.push(ScheduledEvent {
        at_tick: 79,
        action: EventAction::TriggerSnapshot { node: NodeId(0) },
    });

    let mut spec = ScenarioSpec::new(5, 19, 210, flags);
    spec.events = events;
    let res = run_simulation(&spec).expect("leader re-compaction mid-transfer sim");
    assert!(res.safety.all_passed(), "safety failed: {:?}", res.safety);
    let end = res.tick_details.last().expect("final tick");
    let node_e = &end.nodes[4];
    assert!(
        node_e.snapshot_last_index >= 9,
        "node E did not complete newer snapshot after leader re-compaction; idx={}",
        node_e.snapshot_last_index
    );
    assert_eq!(node_e.kv_store.get("b0"), Some(&99));
    assert_eq!(node_e.kv_store.get("b1"), Some(&100));
}

#[test]
fn stale_reordered_chunk_from_older_snapshot_does_not_wipe_newer_staging() {
    let flags = RaftFlags::default();
    let mut rng = SplitMix64::new(7);
    let voters = vec![NodeId(0), NodeId(1), NodeId(2)];
    let mut follower = RaftNode::new(NodeId(2), 3, &voters, &flags, &mut rng);
    let cfg = ClusterConfig::simple(voters, 3);

    let mut kv_new = BTreeMap::new();
    kv_new.insert("k1".to_string(), 1);
    kv_new.insert("k2".to_string(), 2);
    let digest_new = canonical_snapshot_digest(8, 2, &kv_new, &cfg);

    let mut kv_old = BTreeMap::new();
    kv_old.insert("k1".to_string(), 1);
    let digest_old = canonical_snapshot_digest(4, 1, &kv_old, &cfg);

    let mut outbox: Vec<OutboundRpc> = Vec::new();
    let mut effects: Vec<NodeEffect> = Vec::new();

    // 1. Stage chunk 0 of newer snapshot (index 8, 2 chunks).
    follower.handle_rpc(
        NodeId(0),
        RpcPayload::InstallSnapshotReq {
            term: 2,
            leader_id: NodeId(0),
            last_included_index: 8,
            last_included_term: 2,
            chunk_index: 0,
            total_chunks: 2,
            entries: vec![("k1".to_string(), 1)],
            snapshot_config: cfg.clone(),
            snapshot_digest: digest_new.clone(),
            done: false,
        },
        &flags,
        &mut rng,
        &mut outbox,
        &mut effects,
    );
    assert_eq!(outbox.len(), 1);
    match &outbox[0].payload {
        RpcPayload::InstallSnapshotResp {
            accepted,
            received_chunks_mask,
            next_expected_offset,
            snapshot_complete,
            ..
        } => {
            assert!(*accepted);
            assert_eq!(*received_chunks_mask, 0b01);
            assert_eq!(*next_expected_offset, 1);
            assert!(!*snapshot_complete);
        }
        other => panic!("unexpected response: {other:?}"),
    }

    // 2. Deliver stale reordered chunk from older snapshot (index 4).
    outbox.clear();
    follower.handle_rpc(
        NodeId(0),
        RpcPayload::InstallSnapshotReq {
            term: 2,
            leader_id: NodeId(0),
            last_included_index: 4,
            last_included_term: 1,
            chunk_index: 0,
            total_chunks: 1,
            entries: vec![("k1".to_string(), 1)],
            snapshot_config: cfg.clone(),
            snapshot_digest: digest_old,
            done: true,
        },
        &flags,
        &mut rng,
        &mut outbox,
        &mut effects,
    );
    assert_eq!(outbox.len(), 1);
    match &outbox[0].payload {
        RpcPayload::InstallSnapshotResp {
            accepted,
            last_included_index,
            received_chunks_mask,
            next_expected_offset,
            snapshot_complete,
            ..
        } => {
            assert!(!*accepted);
            assert_eq!(*last_included_index, 8);
            assert_eq!(*received_chunks_mask, 0b01);
            assert_eq!(*next_expected_offset, 1);
            assert!(!*snapshot_complete);
        }
        other => panic!("unexpected response: {other:?}"),
    }

    // 3. Deliver chunk 1 of newer snapshot -> must complete immediately because chunk 0 was preserved.
    outbox.clear();
    follower.handle_rpc(
        NodeId(0),
        RpcPayload::InstallSnapshotReq {
            term: 2,
            leader_id: NodeId(0),
            last_included_index: 8,
            last_included_term: 2,
            chunk_index: 1,
            total_chunks: 2,
            entries: vec![("k2".to_string(), 2)],
            snapshot_config: cfg,
            snapshot_digest: digest_new,
            done: true,
        },
        &flags,
        &mut rng,
        &mut outbox,
        &mut effects,
    );
    assert_eq!(outbox.len(), 1);
    match &outbox[0].payload {
        RpcPayload::InstallSnapshotResp {
            accepted,
            snapshot_complete,
            received_chunks_mask,
            ..
        } => {
            assert!(*accepted);
            assert!(*snapshot_complete);
            assert_eq!(*received_chunks_mask, 0b11);
        }
        other => panic!("unexpected response: {other:?}"),
    }
    assert_eq!(follower.snapshot_last_index, 8);
    assert_eq!(follower.kv_store, kv_new);
}

#[test]
fn three_node_check_quorum_leader_retains_leadership_during_snapshot_transfer() {
    let flags = RaftFlags {
        pre_vote: true,
        check_quorum: true,
        read_mode: ReadMode::ReadIndex,
        snapshot_threshold: 0,
        snapshot_chunk_entries: 1,
        ..RaftFlags::default()
    };
    // Transfer a 64-chunk snapshot (spanning multiple CheckQuorum intervals) to node C(2) while
    // the third voter is crashed, verifying InstallSnapshotResp counts toward CheckQuorum liveness.
    let mut events = vec![
        link_ev_delay(24, 0, 2, false, 2),
        link_ev_delay(24, 2, 0, false, 2),
        link_ev_delay(24, 1, 2, false, 2),
        link_ev_delay(24, 2, 1, false, 2),
    ];
    for i in 0..64u64 {
        events.push(ScheduledEvent {
            at_tick: 28 + i * 2,
            action: EventAction::ClientPut {
                target: None,
                key: format!("k{i:02}"),
                value: (i as i64) + 100,
            },
        });
    }
    events.push(ScheduledEvent {
        at_tick: 170,
        action: EventAction::TriggerSnapshot { node: NodeId(0) },
    });
    events.push(ScheduledEvent {
        at_tick: 170,
        action: EventAction::TriggerSnapshot { node: NodeId(1) },
    });

    // Identify the active leader among {A, B} at tick 170 before crashing its peer at tick 174.
    let mut probe = ScenarioSpec::new(3, 19, 172, flags);
    probe.events = events.clone();
    let pre = run_simulation(&probe).expect("probe sim");
    let at170 = &pre.tick_details[170];
    let leader = at170
        .nodes
        .iter()
        .position(|n| n.role == Role::Leader)
        .expect("active leader at tick 170") as u8;
    assert!(leader < 2, "expected leader among A/B, got {leader}");
    let other = 1 - leader;
    let leader_term = at170.nodes[leader as usize].current_term;

    events.push(ScheduledEvent {
        at_tick: 174,
        action: EventAction::CrashNode {
            node: NodeId(other),
        },
    });
    for (u, v) in [(leader, 2u8), (2u8, leader)] {
        events.push(link_ev_delay(174, u, v, true, 2));
    }

    let mut spec = ScenarioSpec::new(3, 19, 330, flags);
    spec.events = events;
    let res = run_simulation(&spec).expect("3-node CheckQuorum long snapshot transfer sim");
    assert!(res.safety.all_passed(), "safety failed: {:?}", res.safety);
    for td in res.tick_details.iter().skip(174) {
        let l = &td.nodes[leader as usize];
        assert!(
            l.role == Role::Leader && l.current_term == leader_term,
            "tick {}: leader {} lost leadership during long InstallSnapshot transfer (role={:?}, term={})",
            td.tick,
            leader,
            l.role,
            l.current_term
        );
    }
    assert!(res.metrics.snapshots_installed >= 1);
    let end = res.tick_details.last().expect("final tick");
    let node_c = &end.nodes[2];
    assert_eq!(node_c.kv_store.len(), 64);
    for i in 0..64u64 {
        assert_eq!(
            node_c.kv_store.get(&format!("k{i:02}")),
            Some(&((i as i64) + 100))
        );
    }
}

#[test]
fn install_snapshot_preserves_matching_suffix_and_rejects_stale_term_and_bad_digest() {
    let flags = RaftFlags::default();
    let mut rng = SplitMix64::new(11);
    let voters = vec![NodeId(0), NodeId(1), NodeId(2)];
    let mut follower = RaftNode::new(NodeId(1), 3, &voters, &flags, &mut rng);
    follower.current_term = 3;
    follower.log = vec![
        LogEntry {
            index: 1,
            term: 1,
            command: Command::NoOp,
        },
        LogEntry {
            index: 2,
            term: 2,
            command: Command::Put {
                key: "x".to_string(),
                value: 10,
                client_op_id: 1,
            },
        },
        LogEntry {
            index: 3,
            term: 3,
            command: Command::Put {
                key: "y".to_string(),
                value: 20,
                client_op_id: 2,
            },
        },
    ];
    let cfg = ClusterConfig::simple(voters, 3);
    let mut snap_kv = BTreeMap::new();
    snap_kv.insert("x".to_string(), 10);
    let valid_digest = canonical_snapshot_digest(2, 2, &snap_kv, &cfg);

    let mut outbox = Vec::new();
    let mut effects = Vec::new();

    // 1. Stale term (< 3) rejected cleanly.
    follower.handle_rpc(
        NodeId(0),
        RpcPayload::InstallSnapshotReq {
            term: 2,
            leader_id: NodeId(0),
            last_included_index: 2,
            last_included_term: 2,
            chunk_index: 0,
            total_chunks: 1,
            entries: vec![("x".to_string(), 10)],
            snapshot_config: cfg.clone(),
            snapshot_digest: valid_digest.clone(),
            done: true,
        },
        &flags,
        &mut rng,
        &mut outbox,
        &mut effects,
    );
    match &outbox[0].payload {
        RpcPayload::InstallSnapshotResp { accepted, term, .. } => {
            assert!(!*accepted);
            assert_eq!(*term, 3);
        }
        other => panic!("unexpected response: {other:?}"),
    }
    assert_eq!(follower.snapshot_last_index, 0);

    // 2. Digest mismatch rejected cleanly without corrupting log.
    outbox.clear();
    follower.handle_rpc(
        NodeId(0),
        RpcPayload::InstallSnapshotReq {
            term: 3,
            leader_id: NodeId(0),
            last_included_index: 2,
            last_included_term: 2,
            chunk_index: 0,
            total_chunks: 1,
            entries: vec![("x".to_string(), 10)],
            snapshot_config: cfg.clone(),
            snapshot_digest: "0000000000000000000000000000000000000000000000000000000000000000"
                .to_string(),
            done: true,
        },
        &flags,
        &mut rng,
        &mut outbox,
        &mut effects,
    );
    match &outbox[0].payload {
        RpcPayload::InstallSnapshotResp { accepted, .. } => assert!(!*accepted),
        other => panic!("unexpected response: {other:?}"),
    }
    assert_eq!(follower.log.len(), 3);

    // 3. Valid snapshot at index 2 with matching term 2 preserves suffix entry #3 (Ongaro Fig. 13 #6).
    outbox.clear();
    follower.handle_rpc(
        NodeId(0),
        RpcPayload::InstallSnapshotReq {
            term: 3,
            leader_id: NodeId(0),
            last_included_index: 2,
            last_included_term: 2,
            chunk_index: 0,
            total_chunks: 1,
            entries: vec![("x".to_string(), 10)],
            snapshot_config: cfg,
            snapshot_digest: valid_digest,
            done: true,
        },
        &flags,
        &mut rng,
        &mut outbox,
        &mut effects,
    );
    match &outbox[0].payload {
        RpcPayload::InstallSnapshotResp {
            accepted,
            snapshot_complete,
            ..
        } => {
            assert!(*accepted);
            assert!(*snapshot_complete);
        }
        other => panic!("unexpected response: {other:?}"),
    }
    assert_eq!(follower.snapshot_last_index, 2);
    assert_eq!(follower.log.len(), 1);
    assert_eq!(follower.log[0].index, 3);
    assert_eq!(follower.kv_store.get("x"), Some(&10));
}

#[test]
fn sixty_four_chunk_snapshot_transfer_completes_without_mask_overflow() {
    let flags = RaftFlags {
        pre_vote: true,
        check_quorum: true,
        read_mode: ReadMode::ReadIndex,
        snapshot_threshold: 0,
        snapshot_chunk_entries: 1,
        ..RaftFlags::default()
    };
    let mut events = vec![
        link_ev(24, 0, 2, false),
        link_ev(24, 2, 0, false),
        link_ev(24, 1, 2, false),
        link_ev(24, 2, 1, false),
    ];
    // Write 64 distinct keys so leader snapshot has 64 KV pairs -> total_chunks == 64 at chunk_entries == 1.
    for i in 0..64u64 {
        events.push(ScheduledEvent {
            at_tick: 28 + i * 2,
            action: EventAction::ClientPut {
                target: None,
                key: format!("k{i:02}"),
                value: (i as i64) + 100,
            },
        });
    }
    // Compact on whichever node leads among {A, B}.
    events.push(ScheduledEvent {
        at_tick: 170,
        action: EventAction::TriggerSnapshot { node: NodeId(0) },
    });
    events.push(ScheduledEvent {
        at_tick: 170,
        action: EventAction::TriggerSnapshot { node: NodeId(1) },
    });
    // Heal C(2) at tick 174 so leader transfers all 64 chunks (16 heartbeat batches).
    events.push(link_ev(174, 0, 2, true));
    events.push(link_ev(174, 2, 0, true));
    events.push(link_ev(174, 1, 2, true));
    events.push(link_ev(174, 2, 1, true));

    let mut spec = ScenarioSpec::new(3, 19, 320, flags);
    spec.events = events;
    let res = run_simulation(&spec).expect("64-chunk snapshot sim");
    assert!(res.safety.all_passed(), "safety failed: {:?}", res.safety);
    assert!(
        res.messages
            .iter()
            .any(|m| m.kind == "InstallSnapshot" && m.total_chunks == Some(64)),
        "expected InstallSnapshot with total_chunks == 64"
    );
    assert!(
        res.metrics.snapshots_installed >= 1,
        "expected 64-chunk snapshot installation to complete"
    );
    let end = res.tick_details.last().expect("final tick");
    let node_c = &end.nodes[2];
    assert!(node_c.snapshot_last_index >= 64);
    assert_eq!(node_c.kv_store.len(), 64);
    for i in 0..64u64 {
        assert_eq!(
            node_c.kv_store.get(&format!("k{i:02}")),
            Some(&((i as i64) + 100))
        );
    }
}

#[test]
fn compaction_chaos_fuzz_50_seeds_preserves_safety_and_linearizability() {
    for seed in 1..=50u64 {
        let mut rng = SplitMix64::new(seed ^ 0xC0DE_5AFE_9988_7766);
        let node_count = if seed % 3 == 0 { 3 } else { 5 };
        let threshold = match seed % 3 {
            0 => 1,
            1 => 2,
            _ => 4,
        };
        let chunk_entries = match seed % 3 {
            0 => 1,
            1 => 2,
            _ => 4,
        };
        let flags = RaftFlags {
            pre_vote: seed % 2 == 0,
            check_quorum: (seed / 2) % 2 == 0,
            read_mode: ReadMode::ReadIndex,
            snapshot_threshold: threshold,
            snapshot_chunk_entries: chunk_entries,
            ..RaftFlags::default()
        };
        let mut spec = ScenarioSpec::new(node_count, seed, 140, flags);
        let mut events = Vec::new();
        let num_events = rng.gen_range_inclusive(8, 14);
        for e in 0..num_events {
            let at_tick = rng.gen_range_inclusive(20, 128);
            let roll = rng.gen_range_inclusive(0, 99);
            let action = if roll < 22 {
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
                    delay_ticks: rng.gen_range_inclusive(1, 4),
                    jitter_ticks: rng.gen_range_inclusive(0, 1),
                    drop_rate_pct: if rng.gen_range_inclusive(0, 4) == 0 {
                        15
                    } else {
                        0
                    },
                }
            } else if roll < 34 {
                let node = NodeId(rng.gen_range_inclusive(0, u64::from(node_count - 1)) as u8);
                if e % 2 == 0 {
                    EventAction::CrashNode { node }
                } else {
                    EventAction::RestartNode { node }
                }
            } else if roll < 44 {
                let node = NodeId(rng.gen_range_inclusive(0, u64::from(node_count - 1)) as u8);
                EventAction::TriggerSnapshot { node }
            } else if roll < 54 {
                let from = NodeId(rng.gen_range_inclusive(0, u64::from(node_count - 1)) as u8);
                let mut to = NodeId(rng.gen_range_inclusive(0, u64::from(node_count - 1)) as u8);
                if to == from {
                    to = NodeId((from.0 + 1) % node_count);
                }
                EventAction::SetSnapshotChunkFault {
                    from,
                    to,
                    drop_chunk: Some(rng.gen_range_inclusive(0, 3) as u32),
                    reorder_delay_ticks: rng.gen_range_inclusive(0, 5),
                    duplicate_chunk: Some(0),
                }
            } else if roll < 80 {
                EventAction::ClientPut {
                    target: None,
                    key: format!("k{}", e % 4),
                    value: rng.gen_range_inclusive(1, 40) as i64,
                }
            } else {
                EventAction::ClientGet {
                    target: Some(NodeId(
                        rng.gen_range_inclusive(0, u64::from(node_count - 1)) as u8,
                    )),
                    key: format!("k{}", e % 4),
                }
            };
            events.push(ScheduledEvent { at_tick, action });
        }
        events.sort_by_key(|ev| ev.at_tick);
        spec.events = events;

        let res = run_simulation(&spec).expect("compaction fuzz run");
        assert!(
            res.safety.all_passed(),
            "seed {seed} violated Raft safety under compaction: {:?}",
            res.safety
        );
        let lin = check_linearizability(&res.client_ops);
        assert_eq!(
            lin.status,
            LinearizabilityStatus::Linearizable,
            "seed {seed} violated linearizability under compaction: {:?}",
            lin
        );
    }
}
