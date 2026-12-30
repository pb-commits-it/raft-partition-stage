import {
  nodeLabel,
  roleShort,
  type LinkMatrixCell,
  type MessageTrace,
  type NodeSummary,
} from "./types.js";

const SVG_NS = "http://www.w3.org/2000/svg";

interface Point {
  x: number;
  y: number;
}

function nodePositions(count: number): Point[] {
  if (count === 3) {
    return [
      { x: 230, y: 46 },
      { x: 368, y: 196 },
      { x: 92, y: 196 },
    ];
  }
  return [
    { x: 230, y: 40 },
    { x: 382, y: 98 },
    { x: 336, y: 208 },
    { x: 124, y: 208 },
    { x: 78, y: 98 },
  ];
}

function svgEl(tag: string, attrs: Record<string, string | number>): SVGElement {
  const el = document.createElementNS(SVG_NS, tag);
  for (const [k, v] of Object.entries(attrs)) {
    el.setAttribute(k, String(v));
  }
  return el;
}

function curvePoint(a: Point, b: Point, offset: number, t: number): { cx: number; cy: number; x: number; y: number } {
  const mx = (a.x + b.x) / 2;
  const my = (a.y + b.y) / 2;
  const dx = b.x - a.x;
  const dy = b.y - a.y;
  const len = Math.hypot(dx, dy) || 1;
  const cx = mx - (dy / len) * offset;
  const cy = my + (dx / len) * offset;
  const u = 1 - t;
  return {
    cx,
    cy,
    x: u * u * a.x + 2 * u * t * cx + t * t * b.x,
    y: u * u * a.y + 2 * u * t * cy + t * t * b.y,
  };
}

function shortKind(m: MessageTrace): string {
  switch (m.kind) {
    case "RequestVoteReq":
      return `RV T${m.term}`;
    case "RequestVoteResp":
      return m.vote_granted ? `RV✓` : `RV✕`;
    case "PreVoteReq":
      return `PV T${m.term}`;
    case "PreVoteResp":
      return m.vote_granted ? `PV✓` : `PV✕`;
    case "AppendEntries":
      return `AE+${m.entry_count}`;
    case "Heartbeat":
      return `HB T${m.term}`;
    case "AppendResp":
      return m.success ? `OK` : `NO`;
    case "InstallSnapshot":
      return m.chunk_index !== null && m.total_chunks !== null
        ? `IS ${m.chunk_index + 1}/${m.total_chunks}`
        : `IS`;
    case "InstallSnapshotResp":
      return m.success ? `IS✓` : `IS✕`;
    case "TimeoutNow":
      return `TN`;
    default:
      return m.kind.slice(0, 4);
  }
}

export function renderTopologyAndStrip(
  svg: SVGSVGElement,
  stripEl: HTMLElement,
  nodes: NodeSummary[],
  links: LinkMatrixCell[],
  messages: MessageTrace[],
  activeTick: number,
  maxTermAtTick: number
): void {
  while (svg.firstChild) svg.removeChild(svg.firstChild);
  while (stripEl.firstChild) stripEl.removeChild(stripEl.firstChild);

  const count = nodes.length;
  const pos = nodePositions(count);

  const linkMap = new Map<string, LinkMatrixCell>();
  for (const l of links) {
    linkMap.set(`${l.from}-${l.to}`, l);
  }

  // 1. Paired curved directed arcs (from -> to != to -> from)
  for (let i = 0; i < count; i++) {
    for (let j = 0; j < count; j++) {
      if (i === j) continue;
      const cell = linkMap.get(`${i}-${j}`);
      const a = pos[i];
      const b = pos[j];
      const { cx, cy } = curvePoint(a, b, 13, 0.5);
      const cls =
        cell && !cell.up
          ? "edge-cut"
          : cell && cell.drop_heartbeats_only
            ? "edge-nohb"
            : "edge-open";
      svg.appendChild(
        svgEl("path", {
          d: `M ${a.x} ${a.y} Q ${cx.toFixed(1)} ${cy.toFixed(1)} ${b.x} ${b.y}`,
          class: cls,
        })
      );
    }
  }

  // 2. Active in-flight or just-emitted RPC beads at activeTick (up to 8 visible beads for clarity)
  const visibleMsgs = messages
    .filter((m) => m.send_tick <= activeTick && activeTick <= m.deliver_tick)
    .slice(-8);

  for (const m of visibleMsgs) {
    if (m.from >= count || m.to >= count) continue;
    const span = Math.max(1, m.deliver_tick - m.send_tick);
    const progress = Math.min(1, Math.max(0, (activeTick - m.send_tick) / span));
    const frac = 0.34 + progress * 0.22;
    const pt = curvePoint(pos[m.from], pos[m.to], 13, frac);
    const isAlert =
      m.status.startsWith("Dropped") ||
      (m.kind === "RequestVoteReq" && m.term >= maxTermAtTick && m.term > 1);
    svg.appendChild(
      svgEl("circle", {
        cx: pt.x.toFixed(1),
        cy: pt.y.toFixed(1),
        r: 5,
        class: isAlert ? "pkt-alert" : "pkt-ok",
      })
    );
    const lbl = svgEl("text", {
      x: (pt.x + 7).toFixed(1),
      y: (pt.y + 3).toFixed(1),
      class: "pkt-txt",
    });
    lbl.textContent = shortKind(m);
    svg.appendChild(lbl);
  }

  // 3. Opaque node circles + crisp labels
  for (let i = 0; i < count; i++) {
    const n = nodes[i];
    const p = pos[i];
    const circleCls = n.crashed
      ? "node-circle crashed"
      : n.role === "Leader"
        ? "node-circle leader"
        : n.role === "Candidate" || n.role === "PreCandidate"
          ? "node-circle candidate"
          : "node-circle";
    svg.appendChild(svgEl("circle", { cx: p.x, cy: p.y, r: 28, class: circleCls }));

    const tId = svgEl("text", {
      x: p.x,
      y: p.y - 3,
      "text-anchor": "middle",
      class: "node-lbl",
    });
    tId.textContent = nodeLabel(n.id);
    svg.appendChild(tId);

    const tRole = svgEl("text", {
      x: p.x,
      y: p.y + 13,
      "text-anchor": "middle",
      class: "node-role",
    });
    tRole.textContent = n.crashed ? "DOWN" : `${roleShort(n.role)} T${n.current_term}`;
    svg.appendChild(tRole);

    // 4. Compact >=12px CSS Node State Strip directly beneath SVG (mobile & desktop readability)
    const pill = document.createElement("span");
    pill.className = n.crashed
      ? "ns-pill crashed"
      : n.role === "Leader"
        ? "ns-pill leader"
        : n.role === "Candidate" || n.role === "PreCandidate"
          ? "ns-pill candidate"
          : "ns-pill";
    const snapSuffix = !n.crashed && n.snapshot_last_index > 0 ? ` · snap=${n.snapshot_last_index}` : "";
    const extra = n.crashed
      ? "CRASHED"
      : n.clock_rate_milli !== 1000
        ? `${roleShort(n.role)} T${n.current_term} · ${(n.clock_rate_milli / 1000).toFixed(2)}×clk${snapSuffix}`
        : n.is_learner
          ? `LRN T${n.current_term} · c=${n.commit_index}${snapSuffix}`
          : n.is_joint
            ? `${roleShort(n.role)} T${n.current_term} · JOINT${snapSuffix}`
            : `${roleShort(n.role)} T${n.current_term} · c=${n.commit_index}${snapSuffix}`;
    pill.textContent = `${nodeLabel(n.id)}: ${extra}`;
    stripEl.appendChild(pill);
  }
}
