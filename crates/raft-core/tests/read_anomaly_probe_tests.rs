use raft_core::{
    preset_spec, run_read_anomaly_probe, LinearizabilityStatus, NodeId, ReadProbeOutcome,
    ReadProbeRequest, DEFAULT_PROBE_RATES_MILLI,
};

#[test]
fn preset_read_drift_boundary_matches_calibrated_thresholds_across_drift_bounds() {
    let base = preset_spec("read-drift-boundary").expect("read-drift-boundary preset must exist");

    // 1.0x (1000), 1.5x (1500), and 2.0x (2000) relative drift bounds produce exact thresholds
    // 50, 25, and 10 milli-ticks per global tick over DEFAULT_PROBE_RATES_MILLI.
    for (bound, expected_break) in [
        (1_000u32, Some(50u32)),
        (1_500, Some(25)),
        (2_000, Some(10)),
    ] {
        let mut spec = base.clone();
        spec.flags.clock_drift_bound_milli = bound;
        let report = run_read_anomaly_probe(&ReadProbeRequest {
            spec,
            target_node: NodeId(0),
            fault_tick: 45,
            rate_milli_samples: Vec::new(),
        })
        .expect("probe must succeed");

        assert!(report.all_safety_passed, "bound={bound} safety failed");
        assert!(
            report.read_index_always_linearizable,
            "bound={bound} ReadIndex must stay linearizable at every rate"
        );
        assert_eq!(
            report.points.len(),
            DEFAULT_PROBE_RATES_MILLI.len(),
            "bound={bound} expected 12 calibrated probe points"
        );
        assert_eq!(
            report.critical_lease_break_rate_milli, expected_break,
            "bound={bound} critical break threshold mismatch"
        );
        assert_eq!(report.probe_sha256.len(), 64);

        // Verify explicit non-vacuous per-rate outcomes at 1.0x drift bound.
        if bound == 1_000 {
            for pt in &report.points {
                if pt.rate_milli >= 350 {
                    assert_eq!(
                        pt.lease_read_outcome,
                        ReadProbeOutcome::RejectedNotLeader,
                        "rate={} expected RejectedNotLeader (CheckQuorum deposed A)",
                        pt.rate_milli
                    );
                    assert_eq!(pt.stale_local_outcome, ReadProbeOutcome::RejectedNotLeader);
                    assert_eq!(pt.read_index_outcome, ReadProbeOutcome::RejectedNotLeader);
                } else if pt.rate_milli >= 100 {
                    assert_eq!(
                        pt.stale_local_outcome,
                        ReadProbeOutcome::ServedStale,
                        "rate={} StaleLocal must serve stale 1",
                        pt.rate_milli
                    );
                    assert_eq!(
                        pt.lease_read_outcome,
                        ReadProbeOutcome::AbortedLeaseExpired,
                        "rate={} LeaseRead must abort safely",
                        pt.rate_milli
                    );
                    assert_eq!(pt.lease_read_status, LinearizabilityStatus::Linearizable);
                } else {
                    assert_eq!(
                        pt.lease_read_outcome,
                        ReadProbeOutcome::ServedStale,
                        "rate={} LeaseRead must serve stale 1",
                        pt.rate_milli
                    );
                    assert_eq!(pt.lease_read_status, LinearizabilityStatus::NonLinearizable);
                    assert_eq!(pt.lease_read_stale_value, Some(1));
                }
            }
        }
    }
}

#[test]
fn read_index_remains_linearizable_across_extreme_fast_and_slow_clock_rates() {
    let spec = preset_spec("read-drift-boundary").expect("read-drift-boundary preset must exist");
    let report = run_read_anomaly_probe(&ReadProbeRequest {
        spec,
        target_node: NodeId(0),
        fault_tick: 45,
        rate_milli_samples: vec![4_000, 1_000, 250, 50, 25, 10, 5, 1],
    })
    .expect("extreme clock sweep must succeed");

    assert!(report.all_safety_passed);
    assert!(report.read_index_always_linearizable);
    for pt in &report.points {
        assert_eq!(pt.read_index_status, LinearizabilityStatus::Linearizable);
    }
}

#[test]
fn invalid_probe_requests_return_clean_errors_without_panicking() {
    let spec = preset_spec("read-drift-boundary").expect("preset");

    // Out-of-range target_node
    assert!(run_read_anomaly_probe(&ReadProbeRequest {
        spec: spec.clone(),
        target_node: NodeId(9),
        fault_tick: 45,
        rate_milli_samples: Vec::new(),
    })
    .is_err());

    // Out-of-range fault_tick
    assert!(run_read_anomaly_probe(&ReadProbeRequest {
        spec: spec.clone(),
        target_node: NodeId(0),
        fault_tick: 999,
        rate_milli_samples: Vec::new(),
    })
    .is_err());

    // Too many rate samples (> MAX_PROBE_SAMPLES = 16)
    assert!(run_read_anomaly_probe(&ReadProbeRequest {
        spec: spec.clone(),
        target_node: NodeId(0),
        fault_tick: 45,
        rate_milli_samples: (1..=17u32).collect(),
    })
    .is_err());

    // Zero or > 4000 rate sample
    assert!(run_read_anomaly_probe(&ReadProbeRequest {
        spec: spec.clone(),
        target_node: NodeId(0),
        fault_tick: 45,
        rate_milli_samples: vec![0],
    })
    .is_err());
    assert!(run_read_anomaly_probe(&ReadProbeRequest {
        spec: spec.clone(),
        target_node: NodeId(0),
        fault_tick: 45,
        rate_milli_samples: vec![4_001],
    })
    .is_err());

    // Out-of-range clock_drift_bound_milli (< 1000)
    let mut bad_bound = spec;
    bad_bound.flags.clock_drift_bound_milli = 500;
    assert!(run_read_anomaly_probe(&ReadProbeRequest {
        spec: bad_bound,
        target_node: NodeId(0),
        fault_tick: 45,
        rate_milli_samples: Vec::new(),
    })
    .is_err());
}
