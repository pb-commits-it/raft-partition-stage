use raft_core::rng::SplitMix64;
use raft_core::{
    all_presets, check_linearizability, decode_url_state, encode_url_state, preset_spec,
    run_simulation, ClientOpKind, ClientOpRecord, ClientOpStatus, ClientOutput, EventAction,
    LinearizabilityStatus, NodeId, ReadMode, ScheduledEvent,
};

#[allow(clippy::too_many_arguments)]
fn make_op(
    op_id: u64,
    key: &str,
    kind: ClientOpKind,
    invoke_seq: u64,
    return_seq: Option<u64>,
    status: ClientOpStatus,
    output: Option<ClientOutput>,
    appended_to_log: bool,
) -> ClientOpRecord {
    ClientOpRecord {
        op_id,
        key: key.to_string(),
        kind,
        target_node: NodeId(0),
        invoke_tick: invoke_seq,
        invoke_seq,
        return_tick: return_seq,
        return_seq,
        status,
        output,
        appended_to_log,
        committed_index: None,
    }
}

/// Truly independent brute-force linearizability oracle for small single-key histories (`n <= 8`).
/// Generates all subsets of uncertain writes and all valid orderings directly from the Herlihy-Wing
/// real-time partial order (`a.return_seq < b.invoke_seq => pos[a] < pos[b]`), sharing zero pruning
/// logic with `linearizability.rs`.
fn brute_force_linearizable(ops: &[ClientOpRecord]) -> bool {
    let mut completed: Vec<&ClientOpRecord> = ops
        .iter()
        .filter(|op| op.status == ClientOpStatus::Completed)
        .collect();
    let uncertain: Vec<&ClientOpRecord> = ops
        .iter()
        .filter(|op| {
            op.appended_to_log
                && matches!(op.kind, ClientOpKind::Put { .. } | ClientOpKind::Cas { .. })
                && matches!(
                    op.status,
                    ClientOpStatus::Pending | ClientOpStatus::UncertainAborted
                )
        })
        .collect();
    completed.sort_by_key(|o| o.op_id);
    assert!(completed.len() + uncertain.len() <= 8);

    fn eval_step(op: &ClientOpRecord, state: Option<i64>) -> Option<Option<i64>> {
        if op.status == ClientOpStatus::Completed {
            match (&op.kind, &op.output) {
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
            match &op.kind {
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

    fn perm_search(
        chosen: &mut Vec<usize>,
        used_mask: u16,
        state: Option<i64>,
        pool: &[&ClientOpRecord],
    ) -> bool {
        if chosen.len() == pool.len() {
            // Independently verify real-time happens-before across all ordered pairs in the permutation.
            for p_a in 0..chosen.len() {
                let op_a = pool[chosen[p_a]];
                for &idx_b in &chosen[(p_a + 1)..] {
                    let op_b = pool[idx_b];
                    let b_ret = op_b.return_seq.unwrap_or(u64::MAX);
                    if b_ret < op_a.invoke_seq {
                        return false;
                    }
                }
            }
            return true;
        }
        for i in 0..pool.len() {
            if (used_mask & (1u16 << i)) != 0 {
                continue;
            }
            let cand = pool[i];
            // Early check against already placed ops violating happens-before
            let cand_ret = cand.return_seq.unwrap_or(u64::MAX);
            if chosen
                .iter()
                .any(|&prev_i| cand_ret < pool[prev_i].invoke_seq)
            {
                continue;
            }
            if let Some(next_state) = eval_step(cand, state) {
                chosen.push(i);
                if perm_search(chosen, used_mask | (1u16 << i), next_state, pool) {
                    return true;
                }
                chosen.pop();
            }
        }
        false
    }

    let u_subsets = 1usize << uncertain.len();
    for mask in 0..u_subsets {
        let mut pool: Vec<&ClientOpRecord> = completed.clone();
        for (idx, u) in uncertain.iter().enumerate() {
            if (mask & (1usize << idx)) != 0 {
                pool.push(*u);
            }
        }
        let mut chosen = Vec::with_capacity(pool.len());
        if perm_search(&mut chosen, 0, None, &pool) {
            return true;
        }
    }
    false
}

#[test]
fn porcupine_flags_stale_leader_and_clock_skew_but_passes_read_index() {
    // 1. stale-leader-read preset defaults to StaleLocal -> NonLinearizable
    let stale_spec = preset_spec("stale-leader-read").expect("stale-leader-read preset");
    let stale_res = run_simulation(&stale_spec).expect("run stale");
    let stale_lin = check_linearizability(&stale_res.client_ops);
    assert_eq!(
        stale_lin.status,
        LinearizabilityStatus::NonLinearizable,
        "StaleLocal must violate linearizability: {:?}",
        stale_lin
    );
    let witness = stale_lin.violation.expect("must return violation witness");
    assert_eq!(witness.key, "x");
    assert_eq!(witness.observed, Some(ClientOutput::Value(Some(1))));

    // Toggling ReadIndex fixes stale-leader-read cleanly.
    let mut ri_spec = stale_spec;
    ri_spec.flags.read_mode = ReadMode::ReadIndex;
    let ri_res = run_simulation(&ri_spec).expect("run read_index");
    let ri_lin = check_linearizability(&ri_res.client_ops);
    assert_eq!(
        ri_lin.status,
        LinearizabilityStatus::Linearizable,
        "ReadIndex must be linearizable: {:?}",
        ri_lin
    );

    // 2. lease-clock-skew preset defaults to LeaseRead + slow clock -> NonLinearizable
    let lease_spec = preset_spec("lease-clock-skew").expect("lease-clock-skew preset");
    let lease_res = run_simulation(&lease_spec).expect("run lease");
    let lease_lin = check_linearizability(&lease_res.client_ops);
    assert_eq!(
        lease_lin.status,
        LinearizabilityStatus::NonLinearizable,
        "clock-skewed LeaseRead must violate linearizability: {:?}",
        lease_lin
    );

    let mut lease_ri = lease_spec;
    lease_ri.flags.read_mode = ReadMode::ReadIndex;
    let lease_ri_res = run_simulation(&lease_ri).expect("run lease_ri");
    let lease_ri_lin = check_linearizability(&lease_ri_res.client_ops);
    assert_eq!(lease_ri_lin.status, LinearizabilityStatus::Linearizable);
}

#[test]
fn checker_handles_uncertain_writes_committed_and_uncommitted() {
    // Uncertain Put(x=7) appended to leader log before step-down, followed by Get(x)->Some(7) -> Linearizable!
    let ops_effect = vec![
        make_op(
            1,
            "x",
            ClientOpKind::Put { value: 7 },
            1,
            Some(4),
            ClientOpStatus::UncertainAborted,
            None,
            true,
        ),
        make_op(
            2,
            "x",
            ClientOpKind::Get,
            5,
            Some(6),
            ClientOpStatus::Completed,
            Some(ClientOutput::Value(Some(7))),
            false,
        ),
    ];
    let r1 = check_linearizability(&ops_effect);
    assert_eq!(r1.status, LinearizabilityStatus::Linearizable);

    // Same Uncertain Put(x=7) that did NOT commit, followed by Get(x)->None -> ALSO Linearizable!
    let ops_no_effect = vec![
        make_op(
            1,
            "x",
            ClientOpKind::Put { value: 7 },
            1,
            Some(4),
            ClientOpStatus::UncertainAborted,
            None,
            true,
        ),
        make_op(
            2,
            "x",
            ClientOpKind::Get,
            5,
            Some(6),
            ClientOpStatus::Completed,
            Some(ClientOutput::Value(None)),
            false,
        ),
    ];
    let r2 = check_linearizability(&ops_no_effect);
    assert_eq!(r2.status, LinearizabilityStatus::Linearizable);

    // RejectedNeverAppended Put(x=7) CANNOT justify Get(x)->Some(7) -> NonLinearizable!
    let ops_rejected = vec![
        make_op(
            1,
            "x",
            ClientOpKind::Put { value: 7 },
            1,
            Some(2),
            ClientOpStatus::RejectedNotLeader,
            None,
            false,
        ),
        make_op(
            2,
            "x",
            ClientOpKind::Get,
            3,
            Some(4),
            ClientOpStatus::Completed,
            Some(ClientOutput::Value(Some(7))),
            false,
        ),
    ];
    let r3 = check_linearizability(&ops_rejected);
    assert_eq!(r3.status, LinearizabilityStatus::NonLinearizable);
}

#[test]
fn checker_matches_brute_force_oracle_across_200_randomized_histories() {
    let mut rng = SplitMix64::new(0x5EED_CAFE);
    let mut valid_count = 0usize;
    let mut invalid_count = 0usize;

    for case in 0..200u64 {
        let n = usize::try_from(rng.gen_range_inclusive(4, 8)).unwrap();
        let mut ops = Vec::with_capacity(n);
        let mut state: Option<i64> = None;
        let mut seq = 1u64;

        // First synthesize a valid sequential linearization, then widen intervals into concurrency.
        for idx in 0..n {
            let op_id = (idx as u64) + 1;
            let lin_seq = seq + 2;
            let roll = rng.gen_range_inclusive(0, 99);
            let (kind, output) = if roll < 40 {
                let v = rng.gen_range_inclusive(1, 5) as i64;
                state = Some(v);
                (ClientOpKind::Put { value: v }, ClientOutput::Ack(v))
            } else if roll < 75 {
                (ClientOpKind::Get, ClientOutput::Value(state))
            } else {
                let exp = if rng.gen_range_inclusive(0, 1) == 0 {
                    state
                } else {
                    Some(rng.gen_range_inclusive(1, 5) as i64)
                };
                let new_v = rng.gen_range_inclusive(1, 5) as i64;
                let ok = state == exp;
                if ok {
                    state = Some(new_v);
                }
                (
                    ClientOpKind::Cas {
                        expected: exp,
                        new_value: new_v,
                    },
                    ClientOutput::CasOk(ok),
                )
            };
            let back = rng.gen_range_inclusive(0, 3);
            let fwd = rng.gen_range_inclusive(0, 3);
            let inv = lin_seq.saturating_sub(back).max(1);
            let ret = lin_seq + fwd;
            ops.push(make_op(
                op_id,
                "k",
                kind,
                inv,
                Some(ret),
                ClientOpStatus::Completed,
                Some(output),
                true,
            ));
            seq += 3;
        }

        // On odd cases, mutate one read/CAS output to test invalid-history detection too.
        if case % 2 == 1 {
            let target = usize::try_from(rng.gen_range_inclusive(0, (n - 1) as u64)).unwrap();
            match &mut ops[target].output {
                Some(ClientOutput::Value(v)) => {
                    *v = Some(v.unwrap_or(0) + 99);
                }
                Some(ClientOutput::CasOk(b)) => {
                    *b = !*b;
                }
                _ => {
                    ops[target].kind = ClientOpKind::Get;
                    ops[target].output = Some(ClientOutput::Value(Some(999)));
                }
            }
        }

        let oracle = brute_force_linearizable(&ops);
        let actual = check_linearizability(&ops);
        if oracle {
            valid_count += 1;
            assert_eq!(
                actual.status,
                LinearizabilityStatus::Linearizable,
                "case {case}: false negative! ops={ops:?}, actual={actual:?}"
            );
        } else {
            invalid_count += 1;
            assert_eq!(
                actual.status,
                LinearizabilityStatus::NonLinearizable,
                "case {case}: false positive! ops={ops:?}, actual={actual:?}"
            );
        }
    }
    assert!(valid_count >= 90 && invalid_count >= 40);
}

#[test]
fn checker_reports_search_budget_exceeded_and_aggregates_precedence() {
    // >64 concurrent ops on a single key triggers explicit SearchBudgetExceeded (never silent Linearizable).
    let mut big_ops = Vec::new();
    for i in 1..=66u64 {
        big_ops.push(make_op(
            i,
            "huge",
            ClientOpKind::Put { value: i as i64 },
            1,
            Some(200),
            ClientOpStatus::Completed,
            Some(ClientOutput::Ack(i as i64)),
            true,
        ));
    }
    let res = check_linearizability(&big_ops);
    assert_eq!(res.status, LinearizabilityStatus::SearchBudgetExceeded);

    // Adding a NonLinearizable key overrides SearchBudgetExceeded per precedence rule.
    big_ops.push(make_op(
        67,
        "broken",
        ClientOpKind::Get,
        1,
        Some(2),
        ClientOpStatus::Completed,
        Some(ClientOutput::Value(Some(42))),
        false,
    ));
    let res2 = check_linearizability(&big_ops);
    assert_eq!(res2.status, LinearizabilityStatus::NonLinearizable);
}

#[test]
fn url_codec_round_trips_all_presets_and_custom_events() {
    for meta in all_presets() {
        let spec = preset_spec(&meta.id).expect("preset must exist");
        let encoded = encode_url_state(&spec, 42).expect("encode preset");
        if spec.uses_v2_features() {
            assert!(
                encoded.starts_with("v=2&"),
                "v0.2 preset {} must encode with v=2&, got {}",
                meta.id,
                encoded
            );
        } else {
            assert!(
                encoded.starts_with("v=1&"),
                "v0.1 preset {} must encode with v=1&, got {}",
                meta.id,
                encoded
            );
        }
        assert!(encoded.len() <= 4096);
        let (decoded, tick) = decode_url_state(&encoded).expect("decode preset");
        assert_eq!(tick, 42);
        assert_eq!(
            decoded, spec,
            "URL round-trip mismatch on preset {}",
            meta.id
        );

        // Also accepts leading `#` and ignores display query flags if passed.
        let with_hash = format!("#{encoded}&theme=dark&still=1");
        let (decoded2, tick2) = decode_url_state(&with_hash).expect("decode with hash");
        assert_eq!(tick2, 42);
        assert_eq!(decoded2, spec);
    }

    // Custom events covering every action variant round-trip cleanly.
    let mut custom = preset_spec("asymmetric-prevote").unwrap();
    custom.events.push(ScheduledEvent {
        at_tick: 55,
        action: EventAction::ClientCas {
            target: Some(NodeId(0)),
            key: "ctr".to_string(),
            expected: Some(1),
            new_value: 2,
        },
    });
    custom.events.push(ScheduledEvent {
        at_tick: 60,
        action: EventAction::DropInFlightMsg { msg_id: 17 },
    });
    let enc = encode_url_state(&custom, 77).expect("encode custom");
    assert!(enc.starts_with("v=1&"));
    let (dec, t) = decode_url_state(&enc).expect("decode custom");
    assert_eq!(t, 77);
    assert_eq!(dec, custom);

    // Adding snapshot flags/events upgrades URL prefix to v=2& and round-trips cleanly.
    let mut v2_custom = custom;
    v2_custom.flags.snapshot_threshold = 4;
    v2_custom.flags.snapshot_chunk_entries = 3;
    v2_custom.events.push(ScheduledEvent {
        at_tick: 65,
        action: EventAction::TriggerSnapshot { node: NodeId(0) },
    });
    v2_custom.events.push(ScheduledEvent {
        at_tick: 70,
        action: EventAction::SetSnapshotChunkFault {
            from: NodeId(0),
            to: NodeId(4),
            drop_chunk: Some(1),
            reorder_delay_ticks: 6,
            duplicate_chunk: Some(0),
        },
    });
    let enc_v2 = encode_url_state(&v2_custom, 80).expect("encode v2 custom");
    assert!(enc_v2.starts_with("v=2&"));
    let (dec_v2, t_v2) = decode_url_state(&enc_v2).expect("decode v2 custom");
    assert_eq!(t_v2, 80);
    assert_eq!(dec_v2, v2_custom);

    // Reject malformed, oversized, >53-bit integer overflow, and excessive timer URLs cleanly.
    assert!(decode_url_state("v=99&p=bad").is_err());
    assert!(decode_url_state(&"a".repeat(5000)).is_err());
    assert!(decode_url_state("v=1&n=5&seed=18446744073709551615").is_err());
    assert!(decode_url_state("v=1&n=5&seed=9007199254740993").is_err());
    assert!(decode_url_state("v=1&n=5&seed=1&et=15_20000_5_12").is_err());
    assert!(decode_url_state("v=1&n=255&seed=1&iv=1").is_err());
}

#[test]
fn witness_extraction_and_within_key_ordering_handle_concurrent_writes() {
    // Concurrent-write prefix attribution: W(1)[1,10], R->1[2,3], R->2[4,5] must blame R->2 (Op #3), not R->1 (Op #2).
    let ops = vec![
        make_op(
            1,
            "x",
            ClientOpKind::Put { value: 1 },
            1,
            Some(10),
            ClientOpStatus::Completed,
            Some(ClientOutput::Ack(1)),
            true,
        ),
        make_op(
            2,
            "x",
            ClientOpKind::Get,
            2,
            Some(3),
            ClientOpStatus::Completed,
            Some(ClientOutput::Value(Some(1))),
            false,
        ),
        make_op(
            3,
            "x",
            ClientOpKind::Get,
            4,
            Some(5),
            ClientOpStatus::Completed,
            Some(ClientOutput::Value(Some(2))),
            false,
        ),
    ];
    let res = check_linearizability(&ops);
    assert_eq!(res.status, LinearizabilityStatus::NonLinearizable);
    let w = res.violation.expect("violation witness");
    assert_eq!(
        w.offending_op_id, 3,
        "witness must blame Op #3 (R->2), not harmless Op #2 (R->1)"
    );

    // Tie-break ordering: Op #1 [1,10] PUT(x=1) linearized after Op #2 [3,4] GET(x)->None must keep Op #2 before Op #1.
    let tie_ops = vec![
        make_op(
            1,
            "x",
            ClientOpKind::Put { value: 1 },
            1,
            Some(10),
            ClientOpStatus::Completed,
            Some(ClientOutput::Ack(1)),
            true,
        ),
        make_op(
            2,
            "x",
            ClientOpKind::Get,
            3,
            Some(4),
            ClientOpStatus::Completed,
            Some(ClientOutput::Value(None)),
            false,
        ),
    ];
    let tie_res = check_linearizability(&tie_ops);
    assert_eq!(tie_res.status, LinearizabilityStatus::Linearizable);
    assert_eq!(tie_res.witness.len(), 2);
    assert_eq!(tie_res.witness[0].op_id, 2);
    assert_eq!(tie_res.witness[0].state_after, None);
    assert_eq!(tie_res.witness[1].op_id, 1);
    assert_eq!(tie_res.witness[1].state_after, Some(1));
}
