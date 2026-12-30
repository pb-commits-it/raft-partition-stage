export type Role = "Follower" | "PreCandidate" | "Candidate" | "Leader";
export type ReadMode = "StaleLocal" | "LeaseRead" | "ReadIndex";
export type LinkMode = "open" | "cut" | "nohb";

export interface RaftFlags {
  pre_vote: boolean;
  check_quorum: boolean;
  read_mode: ReadMode;
  append_noop_on_election: boolean;
  election_timeout_min: number;
  election_timeout_max: number;
  heartbeat_interval: number;
  lease_duration: number;
  snapshot_threshold?: number;
  snapshot_chunk_entries?: number;
  require_learner_catchup?: boolean;
  transfer_leadership_on_stepdown?: boolean;
  clock_drift_bound_milli?: number;
}

export type EventAction =
  | {
      SetLink: {
        from: number;
        to: number;
        up: boolean;
        drop_heartbeats_only: boolean;
        delay_ticks: number;
        jitter_ticks: number;
        drop_rate_pct: number;
      };
    }
  | { ClientPut: { target: number | null; key: string; value: number } }
  | { ClientGet: { target: number | null; key: string } }
  | { ClientCas: { target: number | null; key: string; expected: number | null; new_value: number } }
  | { SetClockRate: { node: number; rate_milli: number } }
  | { CrashNode: { node: number } }
  | { RestartNode: { node: number } }
  | { StartConfigChange: { new_voters: number[] } }
  | { DropInFlightMsg: { msg_id: number } }
  | { TriggerSnapshot: { node: number } }
  | {
      SetSnapshotChunkFault: {
        from: number;
        to: number;
        drop_chunk: number | null;
        reorder_delay_ticks: number;
        duplicate_chunk: number | null;
      };
    }
  | { TransferLeadership: { target: number } };

export interface ScheduledEvent {
  at_tick: number;
  action: EventAction;
}

export interface ScenarioSpec {
  preset_id: string;
  node_count: number;
  seed: number;
  max_ticks: number;
  flags: RaftFlags;
  initial_voters: number[];
  events: ScheduledEvent[];
}

export interface PresetMetadata {
  id: string;
  label: string;
  short_label: string;
  category: string;
  summary: string;
  default_scrub_tick: number;
  default_spec: ScenarioSpec;
}

export interface NodeSummary {
  id: number;
  role: Role;
  current_term: number;
  commit_index: number;
  last_applied: number;
  log_len: number;
  leader_id: number | null;
  crashed: boolean;
  clock_rate_milli: number;
  is_joint: boolean;
  is_learner: boolean;
  election_progress_pct: number;
  snapshot_last_index: number;
  snapshot_last_term: number;
}

export interface TickSummary {
  tick: number;
  max_term: number;
  active_leaders: number[];
  nodes: NodeSummary[];
}

export interface LinkMatrixCell {
  from: number;
  to: number;
  up: boolean;
  drop_heartbeats_only: boolean;
  delay_ticks: number;
  drop_rate_pct: number;
}

export interface ClusterConfig {
  c_old: number[];
  c_new: number[] | null;
  learners: number[];
}

export type Command =
  | "NoOp"
  | { Put: { key: string; value: number; client_op_id: number } }
  | { Cas: { key: string; expected: number | null; new_value: number; client_op_id: number } }
  | { ConfigJoint: { c_old: number[]; c_new: number[] } }
  | { ConfigFinal: { voters: number[] } };

export interface LogEntry {
  index: number;
  term: number;
  command: Command;
}

export interface NodeDetail {
  id: number;
  role: Role;
  current_term: number;
  voted_for: number | null;
  leader_id: number | null;
  commit_index: number;
  last_applied: number;
  crashed: boolean;
  clock_rate_milli: number;
  local_clock_milli: number;
  lease_until_local: number;
  config: ClusterConfig;
  log: LogEntry[];
  kv_store: Record<string, number>;
  snapshot_last_index: number;
  snapshot_last_term: number;
  snapshot_kv_count: number;
}

export interface TickDetail {
  tick: number;
  nodes: NodeDetail[];
  links: LinkMatrixCell[];
  in_flight_msg_ids: number[];
}

export interface MessageTrace {
  msg_id: number;
  from: number;
  to: number;
  send_tick: number;
  deliver_tick: number;
  kind: string;
  term: number;
  entry_count: number;
  vote_granted: boolean | null;
  success: boolean | null;
  read_ctx: number | null;
  status: string;
  chunk_index: number | null;
  total_chunks: number | null;
  reordered: boolean;
  duplicated: boolean;
}

export type ClientOpKind =
  | { Put: { value: number } }
  | "Get"
  | { Cas: { expected: number | null; new_value: number } };

export type ClientOutput = { Ack: number } | { Value: number | null } | { CasOk: boolean };

export interface ClientOpRecord {
  op_id: number;
  key: string;
  kind: ClientOpKind;
  target_node: number;
  invoke_tick: number;
  invoke_seq: number;
  return_tick: number | null;
  return_seq: number | null;
  status: string;
  output: ClientOutput | null;
  appended_to_log: boolean;
  committed_index: number | null;
}

export interface LinearizationPoint {
  op_id: number;
  key: string;
  lin_seq: number;
  state_after: number | null;
}

export interface ViolationWitness {
  key: string;
  offending_op_id: number;
  conflicting_op_id: number | null;
  expected_values: (number | null)[];
  observed: ClientOutput | null;
  explanation: string;
}

export interface LinearizabilityResult {
  status: "Linearizable" | "NonLinearizable" | "SearchBudgetExceeded";
  checked_ops: number;
  keys_checked: number;
  states_explored: number;
  witness: LinearizationPoint[];
  violation: ViolationWitness | null;
}

export interface SafetyAudit {
  election_safety: boolean;
  leader_append_only: boolean;
  log_matching: boolean;
  leader_completeness: boolean;
  state_machine_safety: boolean;
  violations: string[];
}

export interface SimMetrics {
  max_term: number;
  leader_elections: number;
  leader_disruptions: number;
  spurious_term_bumps: number;
  committed_entries: number;
  total_messages: number;
  delivered_messages: number;
  dropped_by_link: number;
  dropped_by_heartbeat_filter: number;
  dropped_by_loss_rate: number;
  dropped_by_user: number;
  dropped_node_crashed: number;
  snapshots_taken: number;
  snapshots_installed: number;
  snapshot_chunks_sent: number;
  snapshot_chunks_dropped: number;
  snapshot_chunks_reordered: number;
  snapshot_chunks_duplicated: number;
  split_vote_rounds: number;
  timeout_now_transfers: number;
  joint_config_transitions: number;
  config_rollbacks: number;
}

export interface CounterfactualSummary {
  id: string;
  label: string;
  pre_vote: boolean;
  check_quorum: boolean;
  read_mode: ReadMode;
  max_term: number;
  leader_disruptions: number;
  spurious_term_bumps: number;
  committed_entries: number;
  safety_passed: boolean;
  linearizability_status: "Linearizable" | "NonLinearizable" | "SearchBudgetExceeded";
  headline: string;
}

export interface RunResponse {
  ok: true;
  spec: ScenarioSpec;
  trace_sha256: string;
  metrics: SimMetrics;
  safety: SafetyAudit;
  linearizability: LinearizabilityResult;
  counterfactuals: CounterfactualSummary[];
  tick_summaries: TickSummary[];
  messages: MessageTrace[];
  client_ops: ClientOpRecord[];
}

export interface WasmBundleMeta {
  wasmRawBytes: number;
  wasmGzipBytes: number;
  wasmBrotliBytes: number;
  embeddedJsBytes: number;
  embeddedJsGzipBytes: number;
  embeddedJsBrotliBytes: number;
  wasmOptApplied?: boolean;
}

export type ReadProbeOutcome =
  | "ServedLinearizable"
  | "ServedStale"
  | "ServedOtherViolation"
  | "RejectedNotLeader"
  | "AbortedLeaseExpired"
  | "AbortedNotLeader"
  | "PendingNeverServed"
  | "NoReadObserved";

export interface ReadProbeRequest {
  spec: ScenarioSpec;
  target_node: number;
  fault_tick: number;
  rate_milli_samples?: number[];
}

export interface ReadProbePoint {
  rate_milli: number;
  effective_lease_milli: number;
  stale_local_status: "Linearizable" | "NonLinearizable" | "SearchBudgetExceeded";
  stale_local_outcome: ReadProbeOutcome;
  lease_read_status: "Linearizable" | "NonLinearizable" | "SearchBudgetExceeded";
  lease_read_outcome: ReadProbeOutcome;
  read_index_status: "Linearizable" | "NonLinearizable" | "SearchBudgetExceeded";
  read_index_outcome: ReadProbeOutcome;
  lease_read_stale_value: number | null;
  read_index_latency_ticks: number | null;
  offending_op_id: number | null;
}

export interface ReadProbeReport {
  target_node: number;
  fault_tick: number;
  clock_drift_bound_milli: number;
  critical_lease_break_rate_milli: number | null;
  read_index_always_linearizable: boolean;
  all_safety_passed: boolean;
  points: ReadProbePoint[];
  probe_sha256: string;
}

export interface TraceBundle {
  schema_version: number;
  engine_version: string;
  scrub_tick: number;
  spec: ScenarioSpec;
  expected_trace_sha256: string;
  expected_metrics: SimMetrics;
  expected_safety: SafetyAudit;
  expected_linearizability: "Linearizable" | "NonLinearizable" | "SearchBudgetExceeded";
}

export interface ReplayVerification {
  verified: boolean;
  schema_version: number;
  expected_trace_sha256: string;
  actual_trace_sha256: string;
  safety_passed: boolean;
  linearizability_status: "Linearizable" | "NonLinearizable" | "SearchBudgetExceeded";
  mismatches: string[];
}

export const NODE_LABELS = ["A", "B", "C", "D", "E"] as const;

export function nodeLabel(id: number): string {
  return NODE_LABELS[id] ?? `?${id}`;
}

export function roleShort(role: Role): string {
  switch (role) {
    case "Leader":
      return "LDR";
    case "Candidate":
      return "CND";
    case "PreCandidate":
      return "PRE";
    case "Follower":
      return "FLW";
  }
}
