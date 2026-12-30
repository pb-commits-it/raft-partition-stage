//! Directed `N x N` asymmetric virtual network matrix and deterministic RPC queue.

use crate::model::{LinkMatrixCell, LinkState, MessageTrace, MsgStatus, NodeId, RpcPayload};
use crate::rng::SplitMix64;
use std::collections::{BTreeMap, BTreeSet};

/// Scheduled in-flight RPC waiting for delivery at `deliver_tick`.
#[derive(Debug, Clone)]
pub struct InFlightMsg {
    pub msg_id: u64,
    pub from: NodeId,
    pub to: NodeId,
    pub send_tick: u64,
    pub deliver_tick: u64,
    pub payload: RpcPayload,
}

/// Deterministic virtual network supporting independent directed `(from -> to)` links.
#[derive(Debug, Clone)]
pub struct NetworkMatrix {
    node_count: u8,
    links: BTreeMap<(NodeId, NodeId), LinkState>,
    in_flight: BTreeMap<(u64, u64), InFlightMsg>,
    history: Vec<MessageTrace>,
    forced_drops: BTreeSet<u64>,
    next_msg_id: u64,
}

impl NetworkMatrix {
    /// Creates a fully connected symmetric `node_count x node_count` directed matrix.
    pub fn new(node_count: u8) -> Self {
        let mut links = BTreeMap::new();
        for i in 0..node_count {
            for j in 0..node_count {
                if i != j {
                    links.insert((NodeId(i), NodeId(j)), LinkState::default());
                }
            }
        }
        Self {
            node_count,
            links,
            in_flight: BTreeMap::new(),
            history: Vec::new(),
            forced_drops: BTreeSet::new(),
            next_msg_id: 1,
        }
    }

    /// Updates a directed link `(from -> to)`. Diagonal `(i, i)` is immutable and ignored.
    pub fn set_link(&mut self, from: NodeId, to: NodeId, state: LinkState) {
        if from == to || from.0 >= self.node_count || to.0 >= self.node_count {
            return;
        }
        self.links.insert((from, to), state);
    }

    /// Returns the current directed link state for `(from -> to)`.
    pub fn link(&self, from: NodeId, to: NodeId) -> LinkState {
        self.links.get(&(from, to)).copied().unwrap_or_default()
    }

    /// Marks an in-flight message ID to be dropped by user action before delivery.
    pub fn drop_message(&mut self, msg_id: u64) {
        self.forced_drops.insert(msg_id);
        let found_key = self
            .in_flight
            .iter()
            .find(|(_, m)| m.msg_id == msg_id)
            .map(|(k, _)| *k);
        if let Some(key) = found_key {
            self.in_flight.remove(&key);
            self.mark_trace_status(msg_id, MsgStatus::DroppedByUser);
        }
    }

    /// Enqueues an outbound RPC from `from` to `to` at `now_tick`, evaluating link cuts,
    /// heartbeat filters, probabilistic loss, and seeded propagation jitter.
    pub fn send(
        &mut self,
        from: NodeId,
        to: NodeId,
        now_tick: u64,
        payload: RpcPayload,
        rng: &mut SplitMix64,
    ) -> u64 {
        let msg_id = self.next_msg_id;
        self.next_msg_id += 1;

        let link = self.link(from, to);
        let jitter = if link.jitter_ticks > 0 {
            rng.gen_range_inclusive(0, link.jitter_ticks)
        } else {
            0
        };
        let deliver_tick = now_tick.saturating_add(link.delay_ticks.max(1) + jitter);

        let entry_count = match &payload {
            RpcPayload::AppendEntriesReq { entries, .. } => {
                u32::try_from(entries.len()).unwrap_or(u32::MAX)
            }
            _ => 0,
        };
        let vote_granted = match &payload {
            RpcPayload::PreVoteResp { vote_granted, .. }
            | RpcPayload::RequestVoteResp { vote_granted, .. } => Some(*vote_granted),
            _ => None,
        };
        let success = match &payload {
            RpcPayload::AppendEntriesResp { success, .. } => Some(*success),
            _ => None,
        };
        let read_ctx = match &payload {
            RpcPayload::AppendEntriesReq { read_ctx, .. }
            | RpcPayload::AppendEntriesResp { read_ctx, .. } => *read_ctx,
            _ => None,
        };

        let status = if !link.up {
            MsgStatus::DroppedByLink
        } else if link.drop_heartbeats_only && payload.is_heartbeat() {
            MsgStatus::DroppedByHeartbeatFilter
        } else if link.drop_rate_pct > 0
            && rng.gen_range_inclusive(0, 99) < u64::from(link.drop_rate_pct)
        {
            MsgStatus::DroppedByLossRate
        } else if self.forced_drops.contains(&msg_id) {
            MsgStatus::DroppedByUser
        } else {
            MsgStatus::InFlight
        };

        self.history.push(MessageTrace {
            msg_id,
            from,
            to,
            send_tick: now_tick,
            deliver_tick,
            kind: payload.kind_tag().to_string(),
            term: payload.term(),
            entry_count,
            vote_granted,
            success,
            read_ctx,
            status,
        });

        if status == MsgStatus::InFlight {
            self.in_flight.insert(
                (deliver_tick, msg_id),
                InFlightMsg {
                    msg_id,
                    from,
                    to,
                    send_tick: now_tick,
                    deliver_tick,
                    payload,
                },
            );
        }

        msg_id
    }

    /// Drains all in-flight RPCs scheduled for delivery at `now_tick` in deterministic `(tick, msg_id)` order.
    pub fn drain_deliveries(&mut self, now_tick: u64) -> Vec<InFlightMsg> {
        let keys: Vec<(u64, u64)> = self
            .in_flight
            .range(..=(now_tick, u64::MAX))
            .map(|(k, _)| *k)
            .collect();
        let mut out = Vec::with_capacity(keys.len());
        for k in keys {
            if let Some(msg) = self.in_flight.remove(&k) {
                if self.forced_drops.contains(&msg.msg_id) {
                    self.mark_trace_status(msg.msg_id, MsgStatus::DroppedByUser);
                } else {
                    out.push(msg);
                }
            }
        }
        out
    }

    /// Updates a previously recorded trace status (e.g. `Delivered` or `DroppedNodeCrashed`).
    pub fn mark_trace_status(&mut self, msg_id: u64, status: MsgStatus) {
        if let Ok(idx) = usize::try_from(msg_id.saturating_sub(1)) {
            if let Some(trace) = self.history.get_mut(idx) {
                if trace.msg_id == msg_id {
                    trace.status = status;
                }
            }
        }
    }

    /// Returns a flat snapshot of all off-diagonal directed links.
    pub fn snapshot_cells(&self) -> Vec<LinkMatrixCell> {
        self.links
            .iter()
            .map(|(&(from, to), st)| LinkMatrixCell {
                from,
                to,
                up: st.up,
                drop_heartbeats_only: st.drop_heartbeats_only,
                delay_ticks: st.delay_ticks,
                drop_rate_pct: st.drop_rate_pct,
            })
            .collect()
    }

    /// Returns IDs of messages currently in flight.
    pub fn in_flight_ids(&self) -> Vec<u64> {
        self.in_flight.values().map(|m| m.msg_id).collect()
    }

    /// Consumes the network matrix and returns the complete message trace log.
    pub fn into_history(self) -> Vec<MessageTrace> {
        self.history
    }
}
