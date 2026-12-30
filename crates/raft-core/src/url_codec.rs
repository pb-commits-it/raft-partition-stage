//! Compact, versioned, strictly validated hash-URL Seed codec (`#v=1&...` / `#v=2&...`).

use crate::model::{
    is_valid_key, EventAction, NodeId, RaftFlags, ReadMode, ScenarioSpec, ScheduledEvent,
    MAX_EVENTS, MAX_TICKS,
};

/// Maximum permitted encoded URL state length in bytes.
pub const MAX_URL_LEN: usize = 4_096;

/// Encodes a `ScenarioSpec` and active `scrub_tick` into a compact deterministic seed query string
/// suitable for URL hash fragments (`#v=1&...` for v0.1-compatible specs, `#v=2&...` when v0.2
/// flags or events are present).
pub fn encode_url_state(spec: &ScenarioSpec, scrub_tick: u64) -> Result<String, String> {
    spec.validate()?;
    let version = if spec.uses_v2_features() { 2 } else { 1 };
    let rm = match spec.flags.read_mode {
        ReadMode::StaleLocal => "s",
        ReadMode::LeaseRead => "l",
        ReadMode::ReadIndex => "r",
    };
    let mut iv_mask: u8 = 0;
    for v in &spec.initial_voters {
        iv_mask |= 1u8 << v.0;
    }

    let mut out = format!(
        "v={version}&p={}&n={}&seed={}&pv={}&cq={}&rm={}&noop={}&max={}&t={}&iv={}&et={}_{}_{}_{}",
        sanitize_slug(&spec.preset_id),
        spec.node_count,
        spec.seed,
        u8::from(spec.flags.pre_vote),
        u8::from(spec.flags.check_quorum),
        rm,
        u8::from(spec.flags.append_noop_on_election),
        spec.max_ticks,
        scrub_tick.min(spec.max_ticks),
        iv_mask,
        spec.flags.election_timeout_min,
        spec.flags.election_timeout_max,
        spec.flags.heartbeat_interval,
        spec.flags.lease_duration,
    );

    if spec.flags.snapshot_threshold != 0 {
        out.push_str(&format!("&st={}", spec.flags.snapshot_threshold));
    }
    if spec.flags.snapshot_chunk_entries != 2 {
        out.push_str(&format!("&sc={}", spec.flags.snapshot_chunk_entries));
    }
    if spec.flags.require_learner_catchup {
        out.push_str("&lc=1");
    }
    if spec.flags.transfer_leadership_on_stepdown {
        out.push_str("&tl=1");
    }
    if spec.flags.clock_drift_bound_milli != 1_000 {
        out.push_str(&format!("&db={}", spec.flags.clock_drift_bound_milli));
    }

    if !spec.events.is_empty() {
        out.push_str("&e=");
        for (idx, ev) in spec.events.iter().enumerate() {
            if idx > 0 {
                out.push(';');
            }
            out.push_str(&encode_event(ev));
        }
    }

    if out.len() > MAX_URL_LEN {
        return Err(format!(
            "encoded URL state length {} exceeds maximum {MAX_URL_LEN}",
            out.len()
        ));
    }
    Ok(out)
}

/// Decodes a hash/query string (`#v=1&...` or `v=1&...`) back into `(ScenarioSpec, scrub_tick)`.
/// Unknown display query flags (`theme`, `still`, `y`) are safely ignored.
pub fn decode_url_state(raw: &str) -> Result<(ScenarioSpec, u64), String> {
    if raw.len() > MAX_URL_LEN {
        return Err(format!(
            "URL state length {} exceeds maximum {MAX_URL_LEN}",
            raw.len()
        ));
    }
    let trimmed = raw.trim().trim_start_matches('#').trim_start_matches('?');
    if trimmed.is_empty() {
        return Err("empty URL state".to_string());
    }

    let mut version: Option<u32> = None;
    let mut preset_id = "custom".to_string();
    let mut node_count: u8 = 5;
    let mut seed: u64 = 19;
    let mut flags = RaftFlags::default();
    let mut max_ticks: u64 = 160;
    let mut scrub_tick: u64 = 0;
    let mut iv_mask: Option<u8> = None;
    let mut events_raw: Option<&str> = None;

    for pair in trimmed.split('&') {
        if pair.is_empty() {
            continue;
        }
        let (k, v) = pair
            .split_once('=')
            .ok_or_else(|| format!("malformed parameter: {pair}"))?;
        match k {
            "v" => version = Some(v.parse::<u32>().map_err(|_| "invalid version")?),
            "p" => {
                if !is_valid_key(v) {
                    return Err("invalid preset id".to_string());
                }
                preset_id = v.to_string();
            }
            "n" => node_count = v.parse::<u8>().map_err(|_| "invalid node_count")?,
            "seed" => seed = v.parse::<u64>().map_err(|_| "invalid seed")?,
            "pv" => flags.pre_vote = parse_bool01(v)?,
            "cq" => flags.check_quorum = parse_bool01(v)?,
            "noop" => flags.append_noop_on_election = parse_bool01(v)?,
            "rm" => {
                flags.read_mode = match v {
                    "s" => ReadMode::StaleLocal,
                    "l" => ReadMode::LeaseRead,
                    "r" => ReadMode::ReadIndex,
                    _ => return Err("invalid read_mode".to_string()),
                };
            }
            "max" => max_ticks = v.parse::<u64>().map_err(|_| "invalid max_ticks")?,
            "t" => scrub_tick = v.parse::<u64>().map_err(|_| "invalid scrub_tick")?,
            "iv" => iv_mask = Some(v.parse::<u8>().map_err(|_| "invalid iv mask")?),
            "et" => {
                let parts: Vec<&str> = v.split('_').collect();
                if parts.len() != 4 {
                    return Err("invalid et timers".to_string());
                }
                flags.election_timeout_min = parts[0].parse().map_err(|_| "invalid et_min")?;
                flags.election_timeout_max = parts[1].parse().map_err(|_| "invalid et_max")?;
                flags.heartbeat_interval = parts[2].parse().map_err(|_| "invalid hb")?;
                flags.lease_duration = parts[3].parse().map_err(|_| "invalid lease")?;
            }
            "st" => {
                flags.snapshot_threshold =
                    v.parse::<u64>().map_err(|_| "invalid snapshot_threshold")?;
            }
            "sc" => {
                flags.snapshot_chunk_entries = v
                    .parse::<u64>()
                    .map_err(|_| "invalid snapshot_chunk_entries")?;
            }
            "lc" => flags.require_learner_catchup = parse_bool01(v)?,
            "tl" => flags.transfer_leadership_on_stepdown = parse_bool01(v)?,
            "db" => {
                flags.clock_drift_bound_milli = v
                    .parse::<u32>()
                    .map_err(|_| "invalid clock_drift_bound_milli")?;
            }
            "e" => events_raw = Some(v),
            // Safely ignore display URL flags if present.
            "theme" | "still" | "y" => {}
            _ => return Err(format!("unknown URL parameter: {k}")),
        }
    }

    if !matches!(version, Some(1 | 2)) {
        return Err("unsupported URL state version (expected v=1 or v=2)".to_string());
    }
    if node_count != 3 && node_count != 5 {
        return Err(format!("node_count must be 3 or 5, got {node_count}"));
    }
    if max_ticks == 0 || max_ticks > MAX_TICKS {
        return Err("max_ticks out of bounds".to_string());
    }

    let initial_voters: Vec<NodeId> = match iv_mask {
        Some(mask) => (0..node_count)
            .filter(|i| (mask & (1u8 << i)) != 0)
            .map(NodeId)
            .collect(),
        None => (0..node_count).map(NodeId).collect(),
    };

    let mut events = Vec::new();
    if let Some(raw_e) = events_raw {
        if !raw_e.is_empty() {
            for token in raw_e.split(';') {
                if events.len() >= MAX_EVENTS {
                    return Err("too many events in URL".to_string());
                }
                events.push(decode_event(token, node_count)?);
            }
        }
    }

    let spec = ScenarioSpec {
        preset_id,
        node_count,
        seed,
        max_ticks,
        flags,
        initial_voters,
        events,
    };
    spec.validate()?;
    let clamped_tick = scrub_tick.min(spec.max_ticks);
    Ok((spec, clamped_tick))
}

fn sanitize_slug(s: &str) -> String {
    if is_valid_key(s) {
        s.to_string()
    } else {
        "custom".to_string()
    }
}

fn parse_bool01(s: &str) -> Result<bool, String> {
    match s {
        "0" => Ok(false),
        "1" => Ok(true),
        _ => Err(format!("expected 0 or 1, got {s}")),
    }
}

fn fmt_opt_node(n: Option<NodeId>) -> String {
    match n {
        Some(id) => id.0.to_string(),
        None => "-".to_string(),
    }
}

fn parse_opt_node(s: &str) -> Result<Option<NodeId>, String> {
    if s == "-" {
        Ok(None)
    } else {
        Ok(Some(NodeId(s.parse::<u8>().map_err(|_| "invalid node")?)))
    }
}

fn fmt_opt_u32(v: Option<u32>) -> String {
    match v {
        Some(n) => n.to_string(),
        None => "-".to_string(),
    }
}

fn parse_opt_u32(s: &str) -> Result<Option<u32>, String> {
    if s == "-" {
        Ok(None)
    } else {
        Ok(Some(s.parse::<u32>().map_err(|_| "invalid chunk index")?))
    }
}

fn encode_event(ev: &ScheduledEvent) -> String {
    let t = ev.at_tick;
    match &ev.action {
        EventAction::SetLink {
            from,
            to,
            up,
            drop_heartbeats_only,
            delay_ticks,
            jitter_ticks,
            drop_rate_pct,
        } => format!(
            "L:{t}:{}:{}:{}:{}:{delay_ticks}:{jitter_ticks}:{drop_rate_pct}",
            from.0,
            to.0,
            u8::from(*up),
            u8::from(*drop_heartbeats_only)
        ),
        EventAction::ClientPut { target, key, value } => {
            format!("P:{t}:{}:{key}:{value}", fmt_opt_node(*target))
        }
        EventAction::ClientGet { target, key } => {
            format!("G:{t}:{}:{key}", fmt_opt_node(*target))
        }
        EventAction::ClientCas {
            target,
            key,
            expected,
            new_value,
        } => {
            let exp = match expected {
                Some(v) => v.to_string(),
                None => "-".to_string(),
            };
            format!("C:{t}:{}:{key}:{exp}:{new_value}", fmt_opt_node(*target))
        }
        EventAction::SetClockRate { node, rate_milli } => {
            format!("K:{t}:{}:{rate_milli}", node.0)
        }
        EventAction::CrashNode { node } => format!("X:{t}:{}", node.0),
        EventAction::RestartNode { node } => format!("R:{t}:{}", node.0),
        EventAction::StartConfigChange { new_voters } => {
            let mut mask: u8 = 0;
            for v in new_voters {
                mask |= 1u8 << v.0;
            }
            format!("J:{t}:{mask}")
        }
        EventAction::DropInFlightMsg { msg_id } => format!("D:{t}:{msg_id}"),
        EventAction::TriggerSnapshot { node } => format!("S:{t}:{}", node.0),
        EventAction::SetSnapshotChunkFault {
            from,
            to,
            drop_chunk,
            reorder_delay_ticks,
            duplicate_chunk,
        } => format!(
            "F:{t}:{}:{}:{}:{reorder_delay_ticks}:{}",
            from.0,
            to.0,
            fmt_opt_u32(*drop_chunk),
            fmt_opt_u32(*duplicate_chunk)
        ),
        EventAction::TransferLeadership { target } => format!("T:{t}:{}", target.0),
    }
}

fn decode_event(token: &str, node_count: u8) -> Result<ScheduledEvent, String> {
    let parts: Vec<&str> = token.split(':').collect();
    if parts.len() < 3 {
        return Err(format!("malformed event token: {token}"));
    }
    let at_tick = parts[1].parse::<u64>().map_err(|_| "invalid event tick")?;
    let action = match parts[0] {
        "L" => {
            if parts.len() != 9 {
                return Err("malformed L event".to_string());
            }
            EventAction::SetLink {
                from: NodeId(parts[2].parse().map_err(|_| "invalid from")?),
                to: NodeId(parts[3].parse().map_err(|_| "invalid to")?),
                up: parse_bool01(parts[4])?,
                drop_heartbeats_only: parse_bool01(parts[5])?,
                delay_ticks: parts[6].parse().map_err(|_| "invalid delay")?,
                jitter_ticks: parts[7].parse().map_err(|_| "invalid jitter")?,
                drop_rate_pct: parts[8].parse().map_err(|_| "invalid drop_rate")?,
            }
        }
        "P" => {
            if parts.len() != 5 {
                return Err("malformed P event".to_string());
            }
            EventAction::ClientPut {
                target: parse_opt_node(parts[2])?,
                key: parts[3].to_string(),
                value: parts[4].parse().map_err(|_| "invalid value")?,
            }
        }
        "G" => {
            if parts.len() != 4 {
                return Err("malformed G event".to_string());
            }
            EventAction::ClientGet {
                target: parse_opt_node(parts[2])?,
                key: parts[3].to_string(),
            }
        }
        "C" => {
            if parts.len() != 6 {
                return Err("malformed C event".to_string());
            }
            let expected = if parts[4] == "-" {
                None
            } else {
                Some(
                    parts[4]
                        .parse::<i64>()
                        .map_err(|_| "invalid cas expected")?,
                )
            };
            EventAction::ClientCas {
                target: parse_opt_node(parts[2])?,
                key: parts[3].to_string(),
                expected,
                new_value: parts[5].parse().map_err(|_| "invalid cas new_value")?,
            }
        }
        "K" => {
            if parts.len() != 4 {
                return Err("malformed K event".to_string());
            }
            EventAction::SetClockRate {
                node: NodeId(parts[2].parse().map_err(|_| "invalid clock node")?),
                rate_milli: parts[3].parse().map_err(|_| "invalid rate_milli")?,
            }
        }
        "X" => {
            if parts.len() != 3 {
                return Err("malformed X event".to_string());
            }
            EventAction::CrashNode {
                node: NodeId(parts[2].parse().map_err(|_| "invalid crash node")?),
            }
        }
        "R" => {
            if parts.len() != 3 {
                return Err("malformed R event".to_string());
            }
            EventAction::RestartNode {
                node: NodeId(parts[2].parse().map_err(|_| "invalid restart node")?),
            }
        }
        "J" => {
            if parts.len() != 3 {
                return Err("malformed J event".to_string());
            }
            let mask: u8 = parts[2].parse().map_err(|_| "invalid voter mask")?;
            let new_voters: Vec<NodeId> = (0..node_count)
                .filter(|i| (mask & (1u8 << i)) != 0)
                .map(NodeId)
                .collect();
            EventAction::StartConfigChange { new_voters }
        }
        "D" => {
            if parts.len() != 3 {
                return Err("malformed D event".to_string());
            }
            EventAction::DropInFlightMsg {
                msg_id: parts[2].parse().map_err(|_| "invalid msg_id")?,
            }
        }
        "S" => {
            if parts.len() != 3 {
                return Err("malformed S event".to_string());
            }
            EventAction::TriggerSnapshot {
                node: NodeId(parts[2].parse().map_err(|_| "invalid snapshot node")?),
            }
        }
        "F" => {
            if parts.len() != 7 {
                return Err("malformed F event".to_string());
            }
            EventAction::SetSnapshotChunkFault {
                from: NodeId(parts[2].parse().map_err(|_| "invalid fault from")?),
                to: NodeId(parts[3].parse().map_err(|_| "invalid fault to")?),
                drop_chunk: parse_opt_u32(parts[4])?,
                reorder_delay_ticks: parts[5].parse().map_err(|_| "invalid reorder_delay")?,
                duplicate_chunk: parse_opt_u32(parts[6])?,
            }
        }
        "T" => {
            if parts.len() != 3 {
                return Err("malformed T event".to_string());
            }
            EventAction::TransferLeadership {
                target: NodeId(parts[2].parse().map_err(|_| "invalid transfer target")?),
            }
        }
        other => return Err(format!("unknown event code: {other}")),
    };
    Ok(ScheduledEvent { at_tick, action })
}
