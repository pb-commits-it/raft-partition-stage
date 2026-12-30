import {
  nodeLabel,
  roleShort,
  type ClientOpRecord,
  type Command,
  type MessageTrace,
  type ReadProbeOutcome,
  type ReadProbeReport,
  type RunResponse,
  type ScenarioSpec,
  type TickDetail,
  type WasmBundleMeta,
} from "./types.js";

const SVG_NS = "http://www.w3.org/2000/svg";

function svgEl(tag: string, attrs: Record<string, string | number>): SVGElement {
  const el = document.createElementNS(SVG_NS, tag);
  for (const [k, v] of Object.entries(attrs)) {
    el.setAttribute(k, String(v));
  }
  return el;
}

function fmtKiB(bytes: number): string {
  return `${(bytes / 1024).toFixed(1)} KiB`;
}

function fmtOpLabel(op: ClientOpRecord): string {
  if (op.kind === "Get") {
    const val =
      op.output && "Value" in op.output
        ? op.output.Value === null
          ? "null"
          : String(op.output.Value)
        : op.status;
    return `#${op.op_id} GET(${op.key})→${val} @${nodeLabel(op.target_node)}`;
  }
  if ("Put" in op.kind) {
    return `#${op.op_id} PUT(${op.key}=${op.kind.Put.value}) @${nodeLabel(op.target_node)} [${op.status}]`;
  }
  const cas = op.kind.Cas;
  const res = op.output && "CasOk" in op.output ? String(op.output.CasOk) : op.status;
  return `#${op.op_id} CAS(${op.key}:${cas.expected ?? "null"}→${cas.new_value})→${res}`;
}

function fmtCommand(cmd: Command): string {
  if (cmd === "NoOp") return "NoOp";
  if ("Put" in cmd) return `PUT ${cmd.Put.key}=${cmd.Put.value}`;
  if ("Cas" in cmd) return `CAS ${cmd.Cas.key}→${cmd.Cas.new_value}`;
  if ("ConfigJoint" in cmd) {
    const oldS = cmd.ConfigJoint.c_old.map(nodeLabel).join("");
    const newS = cmd.ConfigJoint.c_new.map(nodeLabel).join("");
    return `C_{${oldS},${newS}}`;
  }
  return `C_{${cmd.ConfigFinal.voters.map(nodeLabel).join("")}}`;
}

function outcomeTone(outcome: ReadProbeOutcome): "ok" | "alert" | "muted" {
  switch (outcome) {
    case "ServedStale":
    case "ServedOtherViolation":
      return "alert";
    case "ServedLinearizable":
    case "AbortedLeaseExpired":
    case "AbortedNotLeader":
      return "ok";
    default:
      return "muted";
  }
}

function outcomeShort(outcome: ReadProbeOutcome): string {
  switch (outcome) {
    case "ServedLinearizable":
      return "LIN";
    case "ServedStale":
      return "STALE";
    case "ServedOtherViolation":
      return "VIOL";
    case "RejectedNotLeader":
      return "NO-LDR";
    case "AbortedLeaseExpired":
      return "EXP";
    case "AbortedNotLeader":
      return "ABT";
    case "PendingNeverServed":
      return "PEND";
    case "NoReadObserved":
      return "NONE";
  }
}

export interface DrawerActions {
  onInjectPut(target: number | null, key: string, value: number): void;
  onInjectGet(target: number | null, key: string): void;
  onInjectClockSlow(node: number, rateMilli: number): void;
  onToggleCrash(node: number, currentlyCrashed: boolean): void;
  onInjectSnapshot(node: number): void;
  onInjectTransfer(target: number): void;
  onProposeJoint(newVoters: number[]): void;
  onDropPacket(sendTick: number, msgId: number): void;
  onRunProbe(targetNode: number, driftBoundMilli: number): void;
  onApplySeedUrl(rawUrl: string): void;
  onCopyJson(): void;
  onExportBundle(): void;
  onDownloadBundle(): void;
  onImportBundle(rawJson: string): void;
  onBundleDraftChange(text: string): void;
}

export type RpcFilter = "all" | "inflight" | "dropped" | "votes" | "snapshots";

export interface MethodBundleState {
  exportedJson: string;
  draftText: string;
  verification: { verified: boolean; summary: string } | null;
}

export function renderLinearizabilityDrawer(
  panel: HTMLElement,
  sim: RunResponse,
  detail: TickDetail,
  scrubTick: number,
  actions: DrawerActions
): void {
  while (panel.firstChild) panel.removeChild(panel.firstChild);

  const hdr = document.createElement("div");
  hdr.className = "drawer-hdr";

  const titleWrap = document.createElement("div");
  const h = document.createElement("h2");
  h.textContent = "Porcupine Register Linearizability & Live Fault Injector";
  const sub = document.createElement("p");
  sub.className = "drawer-sub";
  sub.textContent =
    sim.linearizability.violation?.explanation ??
    `Exact per-key bitset-DFS verified ${sim.linearizability.checked_ops} client operation(s) across ${sim.linearizability.keys_checked} register key(s) in ${sim.linearizability.states_explored} DFS states. LeaseRead requires bounded drift & no leadership transfer in progress.`;
  titleWrap.appendChild(h);
  titleWrap.appendChild(sub);

  const badge = document.createElement("span");
  badge.id = "lin-verdict-badge";
  const isBad = sim.linearizability.status === "NonLinearizable";
  badge.className = isBad ? "status-pill alert" : "status-pill ok";
  badge.textContent = `${sim.linearizability.status} · ${sim.linearizability.checked_ops} ops`;
  hdr.appendChild(titleWrap);
  hdr.appendChild(badge);
  panel.appendChild(hdr);

  // Porcupine Interval Timeline SVG
  const svgWrap = document.createElement("div");
  svgWrap.className = "table-wrap";
  svgWrap.tabIndex = 0;
  svgWrap.setAttribute("role", "region");
  svgWrap.setAttribute("aria-label", "Porcupine register linearizability timeline");

  const ops = sim.client_ops;
  const rowH = 30;
  const padL = 220;
  const padR = 24;
  const padT = 22;
  const padB = 24;
  const rows = Math.max(1, ops.length);
  const svgH = padT + rows * rowH + padB;
  const svgW = 920;
  const plotW = svgW - padL - padR;
  const maxT = Math.max(1, sim.spec.max_ticks);

  const svg = svgEl("svg", {
    id: "porcupine-svg",
    class: "porcupine-svg",
    viewBox: `0 0 ${svgW} ${svgH}`,
    role: "img",
    "aria-label": "Porcupine client operation invocation-to-return linearizability timeline",
  });

  // Grid ticks
  for (let i = 0; i <= 4; i++) {
    const tk = Math.round((maxT * i) / 4);
    const x = padL + (tk / maxT) * plotW;
    svg.appendChild(svgEl("line", { x1: x.toFixed(1), y1: padT - 4, x2: x.toFixed(1), y2: svgH - padB, class: "sp-grid" }));
    const tl = svgEl("text", { x: x.toFixed(1), y: svgH - 6, "text-anchor": "middle", class: "sp-lbl" });
    tl.textContent = `t=${tk}`;
    svg.appendChild(tl);
  }

  // Active scrub tick vertical rule
  const sx = padL + (scrubTick / maxT) * plotW;
  svg.appendChild(svgEl("line", { x1: sx.toFixed(1), y1: padT - 6, x2: sx.toFixed(1), y2: svgH - padB, class: "sp-tick" }));

  const offendingId = sim.linearizability.violation?.offending_op_id ?? null;
  const conflictingId = sim.linearizability.violation?.conflicting_op_id ?? null;
  const witnessIds = new Set(sim.linearizability.witness.map((w) => w.op_id));

  if (ops.length === 0) {
    const empty = svgEl("text", { x: padL + 12, y: padT + 18, class: "lin-lbl" });
    empty.textContent = "No client operations scheduled yet — inject a PUT or GET below.";
    svg.appendChild(empty);
  } else {
    ops.forEach((op, idx) => {
      const y = padT + idx * rowH;
      const x1 = padL + (op.invoke_tick / maxT) * plotW;
      const endTick = op.return_tick ?? sim.spec.max_ticks;
      const x2 = Math.max(x1 + 10, padL + (endTick / maxT) * plotW);

      const lbl = svgEl("text", { x: padL - 8, y: y + 17, "text-anchor": "end", class: "lin-lbl" });
      lbl.textContent = fmtOpLabel(op);
      svg.appendChild(lbl);

      const isOffender = op.op_id === offendingId;
      const isConflict = op.op_id === conflictingId;
      const barCls = isOffender
        ? "lin-bar alert"
        : isConflict
          ? "lin-bar conflict"
          : op.status === "Completed"
            ? "lin-bar ok"
            : "lin-bar muted";
      svg.appendChild(
        svgEl("rect", {
          x: x1.toFixed(1),
          y: (y + 5).toFixed(1),
          width: (x2 - x1).toFixed(1),
          height: 18,
          rx: 2,
          class: barCls,
        })
      );

      if (witnessIds.has(op.op_id) && !isOffender) {
        const mx = (x1 + x2) / 2;
        const my = y + 14;
        svg.appendChild(
          svgEl("polygon", {
            points: `${mx.toFixed(1)},${my - 5} ${mx + 5},${my} ${mx.toFixed(1)},${my + 5} ${mx - 5},${my}`,
            class: "lin-diamond",
          })
        );
      }
    });
  }
  svgWrap.appendChild(svg);
  panel.appendChild(svgWrap);

  // Live Fault & Client Injector Controls
  const injBox = document.createElement("div");
  injBox.className = "card-box inj-box";
  const injTitle = document.createElement("h3");
  injTitle.textContent = `Inject Client Op or Node Fault @ Tick ${scrubTick}`;
  injBox.appendChild(injTitle);

  const row = document.createElement("div");
  row.className = "form-row";

  const lblNode = document.createElement("label");
  lblNode.htmlFor = "inj-node";
  lblNode.className = "mono small-lbl";
  lblNode.textContent = "Target";
  const selNode = document.createElement("select");
  selNode.id = "inj-node";
  selNode.className = "input-ctrl";
  const optAuto = document.createElement("option");
  optAuto.value = "auto";
  optAuto.textContent = "Auto Leader";
  selNode.appendChild(optAuto);
  for (let i = 0; i < sim.spec.node_count; i++) {
    const o = document.createElement("option");
    o.value = String(i);
    o.textContent = `Node ${nodeLabel(i)}`;
    selNode.appendChild(o);
  }

  const lblKey = document.createElement("label");
  lblKey.htmlFor = "inj-key";
  lblKey.className = "mono small-lbl";
  lblKey.textContent = "Key";
  const inKey = document.createElement("input");
  inKey.id = "inj-key";
  inKey.className = "input-ctrl key-input";
  inKey.type = "text";
  inKey.maxLength = 16;
  inKey.value = "x";

  const lblVal = document.createElement("label");
  lblVal.htmlFor = "inj-val";
  lblVal.className = "mono small-lbl";
  lblVal.textContent = "Value";
  const inVal = document.createElement("input");
  inVal.id = "inj-val";
  inVal.className = "input-ctrl val-input";
  inVal.type = "number";
  inVal.value = "3";

  const atEventCap = sim.spec.events.length >= 128;

  const btnPut = document.createElement("button");
  btnPut.id = "btn-inj-put";
  btnPut.type = "button";
  btnPut.className = "btn btn-sm";
  btnPut.textContent = "Inject PUT";
  btnPut.disabled = atEventCap;
  btnPut.addEventListener("click", () => {
    const target = selNode.value === "auto" ? null : Number(selNode.value);
    const key = inKey.value.trim();
    const value = Number(inVal.value);
    actions.onInjectPut(target, key, value);
  });

  const btnGet = document.createElement("button");
  btnGet.id = "btn-inj-get";
  btnGet.type = "button";
  btnGet.className = "btn btn-sm";
  btnGet.textContent = "Inject GET";
  btnGet.disabled = atEventCap;
  btnGet.addEventListener("click", () => {
    const target = selNode.value === "auto" ? null : Number(selNode.value);
    const key = inKey.value.trim();
    actions.onInjectGet(target, key);
  });

  const resolveAutoLeaderId = (): number => {
    const leaders = detail.nodes
      .filter((n) => !n.crashed && n.role === "Leader")
      .sort((a, b) => b.current_term - a.current_term || b.commit_index - a.commit_index);
    return leaders[0]?.id ?? 0;
  };

  const resolveAutoTransferTarget = (): number => {
    const leaderId = resolveAutoLeaderId();
    const leaderNode = detail.nodes[leaderId] ?? detail.nodes[0];
    const voters = Array.from(new Set([...leaderNode.config.c_old, ...(leaderNode.config.c_new ?? [])]));
    const candidate = voters.find((v) => v !== leaderId && !detail.nodes[v]?.crashed);
    return candidate ?? (leaderId + 1) % sim.spec.node_count;
  };

  const btnSlow = document.createElement("button");
  btnSlow.id = "btn-inj-clock";
  btnSlow.type = "button";
  btnSlow.className = "btn btn-sm";
  btnSlow.textContent = "Clock Pause (0.05×)";
  btnSlow.disabled = atEventCap;
  btnSlow.addEventListener("click", () => {
    const n = selNode.value === "auto" ? resolveAutoLeaderId() : Number(selNode.value);
    const curRate = detail.nodes[n]?.clock_rate_milli ?? 1000;
    actions.onInjectClockSlow(n, curRate === 1000 ? 50 : 1000);
  });

  const btnCrash = document.createElement("button");
  btnCrash.id = "btn-inj-crash";
  btnCrash.type = "button";
  btnCrash.className = "btn btn-sm";
  btnCrash.textContent = "Crash / Restart";
  btnCrash.disabled = atEventCap;
  btnCrash.addEventListener("click", () => {
    const n = selNode.value === "auto" ? resolveAutoLeaderId() : Number(selNode.value);
    const crashed = detail.nodes[n]?.crashed ?? false;
    actions.onToggleCrash(n, crashed);
  });

  const btnSnap = document.createElement("button");
  btnSnap.id = "btn-inj-snap";
  btnSnap.type = "button";
  btnSnap.className = "btn btn-sm";
  btnSnap.textContent = "Snapshot";
  btnSnap.disabled = atEventCap;
  btnSnap.addEventListener("click", () => {
    const n = selNode.value === "auto" ? resolveAutoLeaderId() : Number(selNode.value);
    actions.onInjectSnapshot(n);
  });

  const btnTransfer = document.createElement("button");
  btnTransfer.id = "btn-inj-transfer";
  btnTransfer.type = "button";
  btnTransfer.className = "btn btn-sm";
  btnTransfer.textContent = "Transfer Leader";
  btnTransfer.disabled = atEventCap;
  btnTransfer.addEventListener("click", () => {
    const target = selNode.value === "auto" ? resolveAutoTransferTarget() : Number(selNode.value);
    actions.onInjectTransfer(target);
  });

  row.append(
    lblNode,
    selNode,
    lblKey,
    inKey,
    lblVal,
    inVal,
    btnPut,
    btnGet,
    btnSlow,
    btnCrash,
    btnSnap,
    btnTransfer
  );
  injBox.appendChild(row);
  panel.appendChild(injBox);
}

export function renderLogsDrawer(
  panel: HTMLElement,
  spec: ScenarioSpec,
  detail: TickDetail,
  scrubTick: number,
  actions: DrawerActions
): void {
  while (panel.firstChild) panel.removeChild(panel.firstChild);

  const hdr = document.createElement("div");
  hdr.className = "drawer-hdr";
  const titleWrap = document.createElement("div");
  const h = document.createElement("h2");
  h.textContent = `Replicated Logs, Snapshots & Joint Consensus @ Tick ${scrubTick}`;
  const sub = document.createElement("p");
  sub.className = "drawer-sub";
  sub.textContent =
    "Snapshot tiles mark compacted persistent prefixes; solid tiles are committed (index ≤ commitIndex); dashed tiles are uncommitted (Ongaro §5.4.2 & §7).";
  titleWrap.append(h, sub);
  hdr.appendChild(titleWrap);
  panel.appendChild(hdr);

  // Joint Consensus Quorum Box
  const activeLeader = detail.nodes.find((n) => !n.crashed && n.role === "Leader") ?? detail.nodes[0];
  const cfg = activeLeader.config;
  const qBox = document.createElement("div");
  qBox.id = "joint-quorum-box";
  qBox.className = "card-box quorum-box";

  const qRow = document.createElement("div");
  qRow.className = "form-row";
  const qText = document.createElement("div");
  qText.className = "mono";
  const oldMaj = Math.floor(cfg.c_old.length / 2) + 1;
  const oldStr = `C_old = {${cfg.c_old.map(nodeLabel).join(", ")}} (quorum ${oldMaj}/${cfg.c_old.length})`;
  const newStr = cfg.c_new
    ? ` · C_new = {${cfg.c_new.map(nodeLabel).join(", ")}} (quorum ${Math.floor(cfg.c_new.length / 2) + 1}/${cfg.c_new.length}) [JOINT DUAL-QUORUM ACTIVE]`
    : " · C_new = none (simple configuration)";
  const lrnStr =
    cfg.learners.length > 0 ? ` · Learners = {${cfg.learners.map(nodeLabel).join(", ")}}` : "";
  qText.textContent = `${oldStr}${newStr}${lrnStr}`;
  qRow.appendChild(qText);

  if (spec.node_count === 5) {
    const btnJoint = document.createElement("button");
    btnJoint.id = "btn-propose-joint";
    btnJoint.type = "button";
    btnJoint.className = "btn btn-sm";
    btnJoint.textContent = "Propose Joint → {C,D,E}";
    btnJoint.disabled = spec.events.length >= 128;
    btnJoint.addEventListener("click", () => actions.onProposeJoint([2, 3, 4]));
    qRow.appendChild(btnJoint);
  }

  const transferVoters = Array.from(new Set([...cfg.c_old, ...(cfg.c_new ?? [])]));
  const transferTarget =
    transferVoters.find((v) => v !== activeLeader.id && !detail.nodes[v]?.crashed) ??
    (activeLeader.id + 1) % spec.node_count;
  const btnLogsTransfer = document.createElement("button");
  btnLogsTransfer.id = "btn-logs-transfer";
  btnLogsTransfer.type = "button";
  btnLogsTransfer.className = "btn btn-sm";
  btnLogsTransfer.textContent = `Transfer Leader → ${nodeLabel(transferTarget)}`;
  btnLogsTransfer.disabled = spec.events.length >= 128;
  btnLogsTransfer.addEventListener("click", () => actions.onInjectTransfer(transferTarget));
  qRow.appendChild(btnLogsTransfer);

  qBox.appendChild(qRow);
  panel.appendChild(qBox);

  // Per-node log rows
  const matrix = document.createElement("div");
  matrix.id = "logs-matrix";
  matrix.className = "logs-matrix";

  for (const n of detail.nodes) {
    const row = document.createElement("div");
    row.className = "log-node-row";

    const meta = document.createElement("div");
    meta.className = "log-node-meta mono";
    const kvPairs = Object.entries(n.kv_store)
      .map(([k, v]) => `${k}=${v}`)
      .join(" ");
    const snapMeta = n.snapshot_last_index > 0 ? ` · snap≤${n.snapshot_last_index}` : "";
    meta.textContent = `${nodeLabel(n.id)} · ${n.crashed ? "CRASHED" : roleShort(n.role)} T${n.current_term} · c=${n.commit_index} a=${n.last_applied}${snapMeta}${kvPairs ? ` · {${kvPairs}}` : ""}`;
    row.appendChild(meta);

    const strip = document.createElement("div");
    strip.className = "log-strip";
    if (n.snapshot_last_index > 0) {
      const snapTile = document.createElement("span");
      snapTile.className = "log-tile snapshot mono";
      snapTile.textContent = `[SNAP ≤ ${n.snapshot_last_index} · T${n.snapshot_last_term} · ${n.snapshot_kv_count} keys]`;
      strip.appendChild(snapTile);
    }
    if (n.log.length === 0 && n.snapshot_last_index === 0) {
      const empty = document.createElement("span");
      empty.className = "log-empty mono";
      empty.textContent = "(empty log)";
      strip.appendChild(empty);
    } else {
      for (const entry of n.log) {
        const committed = entry.index <= n.commit_index;
        const fig8Guard =
          !committed && n.role === "Leader" && entry.term < n.current_term;
        const tile = document.createElement("span");
        tile.className = fig8Guard
          ? "log-tile fig8 mono"
          : committed
            ? "log-tile committed mono"
            : "log-tile uncommitted mono";
        tile.textContent = `#${entry.index} T${entry.term} ${fmtCommand(entry.command)}${fig8Guard ? " [Fig8 hold]" : ""}`;
        strip.appendChild(tile);
      }
    }
    row.appendChild(strip);
    matrix.appendChild(row);
  }
  panel.appendChild(matrix);
}

export function renderRpcsDrawer(
  panel: HTMLElement,
  sim: RunResponse,
  scrubTick: number,
  filter: RpcFilter,
  onFilterChange: (next: RpcFilter) => void,
  actions: DrawerActions
): void {
  while (panel.firstChild) panel.removeChild(panel.firstChild);

  const hdr = document.createElement("div");
  hdr.className = "drawer-hdr";
  const titleWrap = document.createElement("div");
  const h = document.createElement("h2");
  h.textContent = `Deterministic RPC Packet Trace @ Tick ${scrubTick}`;
  const sub = document.createElement("p");
  sub.id = "rpc-summary-bar";
  sub.className = "drawer-sub mono";
  sub.textContent = `Total: ${sim.metrics.total_messages} · Delivered: ${sim.metrics.delivered_messages} · Cut: ${sim.metrics.dropped_by_link} · HB-filtered: ${sim.metrics.dropped_by_heartbeat_filter} · User dropped: ${sim.metrics.dropped_by_user} · Snap chunks: ${sim.metrics.snapshot_chunks_sent}`;
  titleWrap.append(h, sub);
  hdr.appendChild(titleWrap);

  const filterBar = document.createElement("div");
  filterBar.className = "form-row";
  const filters: Array<[RpcFilter, string, string]> = [
    ["all", "Window (±15t)", "btn-rpc-filter-all"],
    ["inflight", "In-Flight @ Tick", "btn-rpc-filter-inflight"],
    ["dropped", "Dropped", "btn-rpc-filter-dropped"],
    ["votes", "Votes / PreVotes", "btn-rpc-filter-votes"],
    ["snapshots", "Snapshots", "btn-rpc-filter-snapshots"],
  ];
  for (const [fk, flabel, fid] of filters) {
    const b = document.createElement("button");
    b.id = fid;
    b.type = "button";
    b.className = "btn btn-sm";
    b.setAttribute("aria-pressed", String(fk === filter));
    b.textContent = flabel;
    b.addEventListener("click", () => onFilterChange(fk));
    filterBar.appendChild(b);
  }
  hdr.appendChild(filterBar);
  panel.appendChild(hdr);

  let matching: MessageTrace[] = sim.messages;
  if (filter === "inflight") {
    matching = matching.filter(
      (m) =>
        m.send_tick <= scrubTick &&
        scrubTick <= m.deliver_tick &&
        (m.status === "InFlight" || m.status === "Delivered" || m.status === "DroppedNodeCrashed")
    );
  } else if (filter === "dropped") {
    matching = matching.filter((m) => m.status.startsWith("Dropped"));
  } else if (filter === "votes") {
    matching = matching.filter((m) => m.kind.includes("Vote"));
  } else if (filter === "snapshots") {
    matching = matching.filter(
      (m) =>
        m.kind === "InstallSnapshot" ||
        m.kind === "InstallSnapshotResp" ||
        m.kind === "TimeoutNow"
    );
  } else {
    matching = matching.filter((m) => Math.abs(m.send_tick - scrubTick) <= 15);
  }
  const totalMatching = matching.length;
  const rows = matching.slice(0, 48);
  if (totalMatching > rows.length) {
    const note = document.createElement("p");
    note.className = "drawer-sub mono";
    note.textContent = `Showing first ${rows.length} of ${totalMatching} matching RPC messages.`;
    panel.appendChild(note);
  }

  const wrap = document.createElement("div");
  wrap.className = "table-wrap";
  wrap.tabIndex = 0;
  wrap.setAttribute("role", "region");
  wrap.setAttribute("aria-label", "Deterministic RPC packet trace table");
  const table = document.createElement("table");
  table.id = "rpc-table";
  table.className = "data-table";

  const thead = document.createElement("thead");
  const trH = document.createElement("tr");
  for (const col of ["ID", "Ticks", "Path", "Kind", "Term", "Payload", "Status", "Fault"]) {
    const th = document.createElement("th");
    th.textContent = col;
    trH.appendChild(th);
  }
  thead.appendChild(trH);
  table.appendChild(thead);

  const tbody = document.createElement("tbody");
  if (rows.length === 0) {
    const tr = document.createElement("tr");
    const td = document.createElement("td");
    td.colSpan = 8;
    td.textContent = "No RPC packets match the active filter.";
    tr.appendChild(td);
    tbody.appendChild(tr);
  } else {
    for (const m of rows) {
      const tr = document.createElement("tr");
      const detailBits: string[] = [];
      if (m.chunk_index !== null && m.total_chunks !== null) {
        detailBits.push(`chunk=${m.chunk_index + 1}/${m.total_chunks}`);
      } else if (m.chunk_index !== null) {
        detailBits.push(`chunk=${m.chunk_index + 1}`);
      }
      if (m.entry_count > 0) detailBits.push(`entries=${m.entry_count}`);
      if (m.vote_granted !== null) detailBits.push(`granted=${m.vote_granted}`);
      if (m.success !== null) detailBits.push(`ok=${m.success}`);
      if (m.read_ctx !== null) detailBits.push(`read_ctx=${m.read_ctx}`);
      if (m.reordered) detailBits.push("[REORD]");
      if (m.duplicated) detailBits.push("[DUP]");
      if (m.status === "DroppedByChunkFault") detailBits.push("[CHUNK-DROP]");

      const cells = [
        `#${m.msg_id}`,
        `${m.send_tick}→${m.deliver_tick}`,
        `${nodeLabel(m.from)}→${nodeLabel(m.to)}`,
        m.kind,
        `T${m.term}`,
        detailBits.join(" ") || "—",
        m.status,
      ];
      for (const txt of cells) {
        const td = document.createElement("td");
        td.textContent = txt;
        tr.appendChild(td);
      }
      const tdAct = document.createElement("td");
      if (m.status === "Delivered" || m.status === "InFlight") {
        const btn = document.createElement("button");
        btn.type = "button";
        btn.className = "btn btn-sm btn-drop-rpc";
        btn.dataset.msgId = String(m.msg_id);
        btn.textContent = "Drop";
        btn.addEventListener("click", () => actions.onDropPacket(m.send_tick, m.msg_id));
        tdAct.appendChild(btn);
      } else {
        tdAct.textContent = "—";
      }
      tr.appendChild(tdAct);
      tbody.appendChild(tr);
    }
  }
  table.appendChild(tbody);
  wrap.appendChild(table);
  panel.appendChild(wrap);
}

export function renderReadProbeDrawer(
  panel: HTMLElement,
  spec: ScenarioSpec,
  selectedNode: number,
  selectedDriftBoundMilli: number,
  report: ReadProbeReport | null,
  onSelectChange: (targetNode: number, driftBoundMilli: number) => void,
  actions: DrawerActions
): void {
  while (panel.firstChild) panel.removeChild(panel.firstChild);

  const hdr = document.createElement("div");
  hdr.className = "drawer-hdr";

  const titleWrap = document.createElement("div");
  const h = document.createElement("h2");
  h.textContent = "ReadIndex vs LeaseRead Clock-Drift Anomaly Probe";
  const sub = document.createElement("p");
  sub.className = "drawer-sub";
  sub.textContent =
    "Sweeps relative clock drift between lease holder and voters (a voter running k× fast is equivalent to a leader running k× slow). LeaseRead requires bounded drift & no leadership transfer in progress.";
  titleWrap.append(h, sub);

  const badge = document.createElement("span");
  badge.id = "probe-threshold-badge";
  if (!report) {
    badge.className = "status-pill";
    badge.textContent = "Ready · Click Run Clock-Drift Probe";
  } else if (report.critical_lease_break_rate_milli !== null) {
    badge.className = "status-pill alert";
    badge.textContent = `LeaseRead breaks at ≤ ${report.critical_lease_break_rate_milli} (${(report.clock_drift_bound_milli / 1000).toFixed(1)}×) · ReadIndex: ${report.read_index_always_linearizable ? "100% LIN" : "CHECK"}`;
  } else {
    badge.className = "status-pill ok";
    badge.textContent = `No LeaseRead break (${(report.clock_drift_bound_milli / 1000).toFixed(1)}×) · ReadIndex: ${report.read_index_always_linearizable ? "100% LIN" : "CHECK"}`;
  }
  hdr.append(titleWrap, badge);
  panel.appendChild(hdr);

  // Controls Card
  const ctrlCard = document.createElement("div");
  ctrlCard.className = "card-box";
  const formRow = document.createElement("div");
  formRow.className = "form-row";

  const lblNode = document.createElement("label");
  lblNode.htmlFor = "probe-node";
  lblNode.className = "mono small-lbl";
  lblNode.textContent = "Target";
  const selNode = document.createElement("select");
  selNode.id = "probe-node";
  selNode.className = "input-ctrl";
  for (let i = 0; i < spec.node_count; i++) {
    const o = document.createElement("option");
    o.value = String(i);
    o.textContent = `Node ${nodeLabel(i)}`;
    selNode.appendChild(o);
  }
  selNode.value = String(Math.min(selectedNode, spec.node_count - 1));

  const lblBound = document.createElement("label");
  lblBound.htmlFor = "probe-drift-bound";
  lblBound.className = "mono small-lbl";
  lblBound.textContent = "Drift Bound";
  const selBound = document.createElement("select");
  selBound.id = "probe-drift-bound";
  selBound.className = "input-ctrl";
  for (const [val, lbl] of [
    [1000, "1.0× (1000)"],
    [1500, "1.5× (1500)"],
    [2000, "2.0× (2000)"],
  ] as const) {
    const o = document.createElement("option");
    o.value = String(val);
    o.textContent = lbl;
    selBound.appendChild(o);
  }
  selBound.value = String(selectedDriftBoundMilli);

  selNode.addEventListener("change", () => {
    onSelectChange(Number(selNode.value), Number(selBound.value));
  });
  selBound.addEventListener("change", () => {
    onSelectChange(Number(selNode.value), Number(selBound.value));
  });

  const btnRun = document.createElement("button");
  btnRun.id = "btn-run-probe";
  btnRun.type = "button";
  btnRun.className = "btn btn-sm";
  btnRun.textContent = "Run Clock-Drift Probe";
  btnRun.addEventListener("click", () => {
    actions.onRunProbe(Number(selNode.value), Number(selBound.value));
  });

  formRow.append(lblNode, selNode, lblBound, selBound, btnRun);
  ctrlCard.appendChild(formRow);
  panel.appendChild(ctrlCard);

  // Inline SVG phase-transition chart (never <img> or blob:)
  const svgWrap = document.createElement("div");
  svgWrap.className = "table-wrap";
  svgWrap.tabIndex = 0;
  svgWrap.setAttribute("role", "region");
  svgWrap.setAttribute("aria-label", "Clock-drift read anomaly phase transition chart");

  const svgW = 860;
  const svgH = 156;
  const svg = svgEl("svg", {
    id: "drift-probe-svg",
    class: "probe-svg",
    viewBox: `0 0 ${svgW} ${svgH}`,
    role: "img",
    "aria-label": "Clock-drift sweep comparing StaleLocal, LeaseRead, and ReadIndex across calibrated clock rates",
  });

  if (!report || report.points.length === 0) {
    const t = svgEl("text", { x: 24, y: 82, class: "probe-hdr-lbl" });
    t.textContent =
      "Press Run Clock-Drift Probe to execute the 12-rate StaleLocal / LeaseRead / ReadIndex sweep deterministically in WASM.";
    svg.appendChild(t);
  } else {
    const padL = 104;
    const padR = 16;
    const padT = 26;
    const rowH = 34;
    const plotW = svgW - padL - padR;
    const colW = plotW / report.points.length;

    const modeRows: Array<{ label: string; pick: (idx: number) => ReadProbeOutcome }> = [
      { label: "StaleLocal", pick: (i) => report.points[i].stale_local_outcome },
      { label: "LeaseRead", pick: (i) => report.points[i].lease_read_outcome },
      { label: "ReadIndex", pick: (i) => report.points[i].read_index_outcome },
    ];

    modeRows.forEach((mr, rIdx) => {
      const y = padT + rIdx * rowH;
      const lbl = svgEl("text", { x: padL - 8, y: y + 20, "text-anchor": "end", class: "probe-hdr-lbl" });
      lbl.textContent = mr.label;
      svg.appendChild(lbl);

      report.points.forEach((pt, cIdx) => {
        const x = padL + cIdx * colW;
        const outcome = mr.pick(cIdx);
        const tone = outcomeTone(outcome);
        const cls =
          tone === "alert" ? "probe-cell-alert" : tone === "ok" ? "probe-cell-ok" : "probe-cell-muted";
        svg.appendChild(
          svgEl("rect", {
            x: (x + 2).toFixed(1),
            y: (y + 3).toFixed(1),
            width: Math.max(8, colW - 4).toFixed(1),
            height: rowH - 8,
            rx: 2,
            class: cls,
          })
        );
        const cellTxt = svgEl("text", {
          x: (x + colW / 2).toFixed(1),
          y: (y + 20).toFixed(1),
          "text-anchor": "middle",
          class: "probe-lbl",
        });
        cellTxt.textContent = outcomeShort(outcome);
        svg.appendChild(cellTxt);

        if (rIdx === 0) {
          const rateTxt = svgEl("text", {
            x: (x + colW / 2).toFixed(1),
            y: padT - 7,
            "text-anchor": "middle",
            class: "probe-lbl",
          });
          rateTxt.textContent = String(pt.rate_milli);
          svg.appendChild(rateTxt);
        }
      });
    });

    if (report.critical_lease_break_rate_milli !== null) {
      const brkIdx = report.points.findIndex((p) => p.rate_milli === report.critical_lease_break_rate_milli);
      if (brkIdx >= 0) {
        const bx = padL + brkIdx * colW;
        svg.appendChild(
          svgEl("line", {
            x1: bx.toFixed(1),
            y1: padT - 18,
            x2: bx.toFixed(1),
            y2: padT + 3 * rowH + 6,
            class: "probe-break-line",
          })
        );
      }
    }

    const foot = svgEl("text", {
      x: padL,
      y: svgH - 8,
      class: "probe-lbl",
    });
    foot.textContent = `Probe SHA-256: ${report.probe_sha256.slice(0, 24)}… · Target: Node ${nodeLabel(report.target_node)} @ t=${report.fault_tick} · Safety: ${report.all_safety_passed ? "PASS" : "FAIL"}`;
    svg.appendChild(foot);
  }

  svgWrap.appendChild(svg);
  panel.appendChild(svgWrap);

  // Per-rate Outcome Table
  if (report && report.points.length > 0) {
    const tblWrap = document.createElement("div");
    tblWrap.className = "table-wrap";
    tblWrap.tabIndex = 0;
    tblWrap.setAttribute("role", "region");
    tblWrap.setAttribute("aria-label", "Clock-drift probe per-rate outcomes table");
    const tbl = document.createElement("table");
    tbl.id = "probe-table";
    tbl.className = "data-table";

    const thead = document.createElement("thead");
    const trH = document.createElement("tr");
    for (const c of [
      "Clock Rate",
      "Eff. Lease",
      "StaleLocal",
      "LeaseRead",
      "ReadIndex",
      "Evidence",
    ]) {
      const th = document.createElement("th");
      th.textContent = c;
      trH.appendChild(th);
    }
    thead.appendChild(trH);
    tbl.appendChild(thead);

    const tbody = document.createElement("tbody");
    for (const pt of report.points) {
      const tr = document.createElement("tr");

      const tdRate = document.createElement("td");
      tdRate.textContent = `${pt.rate_milli} (${(pt.rate_milli / 1000).toFixed(3)}×)`;
      const tdLease = document.createElement("td");
      tdLease.textContent = `${(pt.effective_lease_milli / 1000).toFixed(1)}t`;

      const makeOutcomeTd = (outcome: ReadProbeOutcome): HTMLTableCellElement => {
        const td = document.createElement("td");
        const tag = document.createElement("span");
        tag.className = `outcome-tag ${outcomeTone(outcome)}`;
        tag.textContent = outcome;
        td.appendChild(tag);
        return td;
      };

      const tdEv = document.createElement("td");
      const bits: string[] = [];
      if (pt.lease_read_stale_value !== null) bits.push(`stale=${pt.lease_read_stale_value}`);
      if (pt.offending_op_id !== null) bits.push(`op=#${pt.offending_op_id}`);
      if (pt.read_index_latency_ticks !== null) bits.push(`RI=${pt.read_index_latency_ticks}t`);
      tdEv.textContent = bits.join(" · ") || "—";

      tr.append(
        tdRate,
        tdLease,
        makeOutcomeTd(pt.stale_local_outcome),
        makeOutcomeTd(pt.lease_read_outcome),
        makeOutcomeTd(pt.read_index_outcome),
        tdEv
      );
      tbody.appendChild(tr);
    }
    tbl.appendChild(tbody);
    tblWrap.appendChild(tbl);
    panel.appendChild(tblWrap);
  }
}

export function patchMethodSeedUrl(panel: HTMLElement, seedUrl: string): void {
  const box = panel.querySelector("#seed-url-box");
  if (box) {
    box.textContent = seedUrl;
  }
}

export function renderMethodDrawer(
  panel: HTMLElement,
  sim: RunResponse,
  meta: WasmBundleMeta,
  seedUrl: string,
  bundleState: MethodBundleState,
  actions: DrawerActions
): void {
  while (panel.firstChild) panel.removeChild(panel.firstChild);

  const hdr = document.createElement("div");
  hdr.className = "drawer-hdr";
  const hTop = document.createElement("h2");
  hTop.textContent = "Safety Invariants, Trace Bundles, Seed URL & Offline Telemetry";
  hdr.appendChild(hTop);
  panel.appendChild(hdr);

  const grid = document.createElement("div");
  grid.className = "drawer-grid";

  // 1. 5-Invariant Safety Audit Table
  const invCard = document.createElement("div");
  invCard.className = "card-box";
  const h1 = document.createElement("h3");
  h1.textContent = "Continuous Ongaro Figure 3 Safety Audit";
  invCard.appendChild(h1);

  const invWrap = document.createElement("div");
  invWrap.className = "table-wrap";
  invWrap.tabIndex = 0;
  invWrap.setAttribute("role", "region");
  invWrap.setAttribute("aria-label", "Ongaro Figure 3 safety invariants table");
  const invTable = document.createElement("table");
  invTable.id = "invariants-table";
  invTable.className = "data-table";
  const thead = document.createElement("thead");
  const hr = document.createElement("tr");
  for (const c of ["Invariant", "Guarantee", "Status"]) {
    const th = document.createElement("th");
    th.textContent = c;
    hr.appendChild(th);
  }
  thead.appendChild(hr);
  invTable.appendChild(thead);

  const tbody = document.createElement("tbody");
  const invRows: Array<[string, string, boolean]> = [
    ["Election Safety", "At most 1 leader elected per term", sim.safety.election_safety],
    ["Leader Append-Only", "Leaders never overwrite or delete own entries", sim.safety.leader_append_only],
    ["Log Matching", "Matching (index, term) implies identical prefix", sim.safety.log_matching],
    ["Leader Completeness", "Committed entries exist in all future-term leaders", sim.safety.leader_completeness],
    ["State Machine Safety", "No two nodes apply different entries at index i", sim.safety.state_machine_safety],
  ];
  for (const [name, desc, ok] of invRows) {
    const tr = document.createElement("tr");
    const td1 = document.createElement("td");
    td1.textContent = name;
    const td2 = document.createElement("td");
    td2.textContent = desc;
    const td3 = document.createElement("td");
    td3.textContent = ok ? "PASS" : "FAIL";
    tr.append(td1, td2, td3);
    tbody.appendChild(tr);
  }
  invTable.appendChild(tbody);
  invWrap.appendChild(invTable);
  invCard.appendChild(invWrap);

  // 2. Seed URL, Determinism Digest & Measured Bundle Telemetry
  const metaCard = document.createElement("div");
  metaCard.className = "card-box";
  const h2 = document.createElement("h3");
  h2.textContent = "Deterministic Seed URL & Offline WASM Telemetry";
  metaCard.appendChild(h2);

  const shaRow = document.createElement("p");
  shaRow.className = "mono small-txt";
  const shaLbl = document.createElement("strong");
  shaLbl.textContent = "Canonical Trace SHA-256: ";
  const shaVal = document.createElement("span");
  shaVal.id = "trace-sha-val";
  shaVal.textContent = sim.trace_sha256;
  shaRow.append(shaLbl, shaVal);
  metaCard.appendChild(shaRow);

  const urlBox = document.createElement("div");
  urlBox.id = "seed-url-box";
  urlBox.className = "url-box";
  urlBox.textContent = seedUrl;
  metaCard.appendChild(urlBox);

  const loadRow = document.createElement("div");
  loadRow.className = "form-row top-gap";
  const urlInputLbl = document.createElement("label");
  urlInputLbl.htmlFor = "seed-url-input";
  urlInputLbl.className = "sr-only";
  urlInputLbl.textContent = "Paste deterministic seed URL hash";
  const urlInput = document.createElement("input");
  urlInput.id = "seed-url-input";
  urlInput.className = "input-ctrl url-input";
  urlInput.type = "text";
  urlInput.placeholder = "#v=1&p=asymmetric-prevote&...";
  const btnLoad = document.createElement("button");
  btnLoad.type = "button";
  btnLoad.className = "btn btn-sm";
  btnLoad.textContent = "Load URL";
  btnLoad.addEventListener("click", () => actions.onApplySeedUrl(urlInput.value));
  const btnJson = document.createElement("button");
  btnJson.type = "button";
  btnJson.className = "btn btn-sm";
  btnJson.textContent = "Copy JSON";
  btnJson.addEventListener("click", () => actions.onCopyJson());
  loadRow.append(urlInputLbl, urlInput, btnLoad, btnJson);
  metaCard.appendChild(loadRow);

  const telWrap = document.createElement("div");
  telWrap.className = "table-wrap top-gap";
  telWrap.tabIndex = 0;
  telWrap.setAttribute("role", "region");
  telWrap.setAttribute("aria-label", "Offline WebAssembly bundle telemetry table");
  const telTable = document.createElement("table");
  telTable.id = "telemetry-table";
  telTable.className = "data-table";
  const tBody = document.createElement("tbody");
  const optNote = meta.wasmOptApplied ? "wasm-opt -Oz" : "rustc -Oz/LTO";
  const telRows: Array<[string, string]> = [
    [
      "Standalone .wasm (raw)",
      `${meta.wasmRawBytes.toLocaleString()} B (${fmtKiB(meta.wasmRawBytes)}, ${optNote})`,
    ],
    ["Standalone .wasm (gzip / brotli)", `${fmtKiB(meta.wasmGzipBytes)} gzip · ${fmtKiB(meta.wasmBrotliBytes)} brotli`],
    ["Embedded raft-wasm.js (raw)", `${meta.embeddedJsBytes.toLocaleString()} B (${fmtKiB(meta.embeddedJsBytes)})`],
    ["Embedded raft-wasm.js (gzip / brotli)", `${fmtKiB(meta.embeddedJsGzipBytes)} gzip · ${fmtKiB(meta.embeddedJsBrotliBytes)} brotli`],
    ["WASM Host Imports / CSP", "0 host imports · connect-src 'none' (offline)"],
  ];
  for (const [k, v] of telRows) {
    const tr = document.createElement("tr");
    const td1 = document.createElement("td");
    td1.textContent = k;
    const td2 = document.createElement("td");
    td2.textContent = v;
    tr.append(td1, td2);
    tBody.appendChild(tr);
  }
  telTable.appendChild(tBody);
  telWrap.appendChild(telTable);
  metaCard.appendChild(telWrap);

  grid.append(invCard, metaCard);
  panel.appendChild(grid);

  // 3. Deterministic Trace Bundle v2 Export / Import & Verification Card
  const bundleCard = document.createElement("div");
  bundleCard.className = "card-box bundle-card";

  const bHdr = document.createElement("div");
  bHdr.className = "drawer-hdr";
  const h3 = document.createElement("h3");
  h3.textContent = "Deterministic Scenario Trace Bundle (v2 JSON · CLI Parity)";
  const verBadge = document.createElement("span");
  verBadge.id = "bundle-verify-badge";
  if (bundleState.verification) {
    verBadge.className = bundleState.verification.verified ? "status-pill ok" : "status-pill alert";
    verBadge.textContent = bundleState.verification.summary;
  } else {
    verBadge.className = "status-pill";
    verBadge.textContent = "READY · Schema v2";
  }
  bHdr.append(h3, verBadge);
  bundleCard.appendChild(bHdr);

  const bActions = document.createElement("div");
  bActions.className = "form-row";
  const btnExport = document.createElement("button");
  btnExport.id = "btn-export-bundle";
  btnExport.type = "button";
  btnExport.className = "btn btn-sm";
  btnExport.textContent = "Export Bundle v2";
  btnExport.addEventListener("click", () => actions.onExportBundle());

  const btnDownload = document.createElement("button");
  btnDownload.id = "btn-download-bundle";
  btnDownload.type = "button";
  btnDownload.className = "btn btn-sm";
  btnDownload.textContent = "Download JSON";
  btnDownload.addEventListener("click", () => actions.onDownloadBundle());

  bActions.append(btnExport, btnDownload);
  bundleCard.appendChild(bActions);

  const bundleBox = document.createElement("div");
  bundleBox.id = "trace-bundle-box";
  bundleBox.className = "bundle-box";
  bundleBox.textContent =
    bundleState.exportedJson || "Click Export Bundle v2 to generate a canonical verifiable trace bundle.";
  bundleCard.appendChild(bundleBox);

  const importLbl = document.createElement("label");
  importLbl.htmlFor = "trace-bundle-input";
  importLbl.className = "mono small-lbl";
  importLbl.textContent = "Paste Trace Bundle v2 JSON (≤ 128 KiB) to verify and replay";
  bundleCard.appendChild(importLbl);

  const ta = document.createElement("textarea");
  ta.id = "trace-bundle-input";
  ta.className = "bundle-textarea top-gap";
  ta.rows = 3;
  ta.placeholder = '{"schema_version":2,"spec":...}';
  ta.value = bundleState.draftText;
  ta.addEventListener("input", () => actions.onBundleDraftChange(ta.value));
  bundleCard.appendChild(ta);

  const importRow = document.createElement("div");
  importRow.className = "form-row top-gap";
  const btnImport = document.createElement("button");
  btnImport.id = "btn-import-bundle";
  btnImport.type = "button";
  btnImport.className = "btn btn-sm";
  btnImport.textContent = "Verify & Import Bundle";
  btnImport.addEventListener("click", () => actions.onImportBundle(ta.value));
  importRow.appendChild(btnImport);
  bundleCard.appendChild(importRow);

  panel.appendChild(bundleCard);
}
