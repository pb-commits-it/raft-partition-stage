import {
  nodeLabel,
  type LinkMatrixCell,
  type LinkMode,
  type TickSummary,
} from "./types.js";

const SVG_NS = "http://www.w3.org/2000/svg";

function svgEl(tag: string, attrs: Record<string, string | number>): SVGElement {
  const el = document.createElementNS(SVG_NS, tag);
  for (const [k, v] of Object.entries(attrs)) {
    el.setAttribute(k, String(v));
  }
  return el;
}

export function cellMode(cell: LinkMatrixCell | undefined): LinkMode {
  if (!cell || !cell.up) return "cut";
  if (cell.drop_heartbeats_only) return "nohb";
  return "open";
}

export function nextLinkMode(cur: LinkMode): LinkMode {
  if (cur === "open") return "cut";
  if (cur === "cut") return "nohb";
  return "open";
}

export function linkModeHuman(mode: LinkMode): string {
  switch (mode) {
    case "open":
      return "Open";
    case "cut":
      return "Cut (all RPCs dropped)";
    case "nohb":
      return "Drop Heartbeats only";
  }
}

export function renderLinkMatrix(
  gridEl: HTMLElement,
  nodeCount: number,
  links: LinkMatrixCell[],
  onCycleCell: (from: number, to: number, nextMode: LinkMode) => void
): { openCount: number; cutCount: number; nohbCount: number } {
  while (gridEl.firstChild) gridEl.removeChild(gridEl.firstChild);
  gridEl.className = nodeCount === 3 ? "matrix-grid n3" : "matrix-grid n5";

  const linkMap = new Map<string, LinkMatrixCell>();
  for (const l of links) {
    linkMap.set(`${l.from}-${l.to}`, l);
  }

  let openCount = 0;
  let cutCount = 0;
  let nohbCount = 0;

  const corner = document.createElement("span");
  corner.className = "m-hdr";
  corner.setAttribute("aria-hidden", "true");
  corner.textContent = "→";
  gridEl.appendChild(corner);

  for (let c = 0; c < nodeCount; c++) {
    const ch = document.createElement("span");
    ch.className = "m-hdr";
    ch.setAttribute("aria-hidden", "true");
    ch.textContent = nodeLabel(c);
    gridEl.appendChild(ch);
  }

  for (let r = 0; r < nodeCount; r++) {
    const rh = document.createElement("span");
    rh.className = "m-hdr";
    rh.setAttribute("aria-hidden", "true");
    rh.textContent = nodeLabel(r);
    gridEl.appendChild(rh);

    for (let c = 0; c < nodeCount; c++) {
      if (r === c) {
        const diag = document.createElement("span");
        diag.className = "m-diag";
        diag.setAttribute("aria-hidden", "true");
        diag.textContent = "—";
        gridEl.appendChild(diag);
        continue;
      }
      const mode = cellMode(linkMap.get(`${r}-${c}`));
      if (mode === "open") openCount++;
      else if (mode === "cut") cutCount++;
      else nohbCount++;

      const btn = document.createElement("button");
      btn.type = "button";
      btn.className = mode === "cut" ? "m-cell cut" : mode === "nohb" ? "m-cell nohb" : "m-cell";
      btn.dataset.from = String(r);
      btn.dataset.to = String(c);
      btn.dataset.state = mode;

      const glyph = mode === "cut" ? "✕" : mode === "nohb" ? "⊘" : "→";
      const sub = mode === "cut" ? "CUT" : mode === "nohb" ? "NOHB" : "OPEN";
      btn.setAttribute(
        "aria-label",
        `Link ${nodeLabel(r)} to ${nodeLabel(c)}: ${linkModeHuman(mode)}. Activate to change.`
      );

      const s1 = document.createElement("span");
      s1.textContent = glyph;
      const s2 = document.createElement("span");
      s2.className = "m-sub";
      s2.textContent = sub;
      btn.appendChild(s1);
      btn.appendChild(s2);

      btn.addEventListener("click", () => {
        onCycleCell(r, c, nextLinkMode(mode));
      });

      btn.addEventListener("keydown", (ev) => {
        let nr = r;
        let nc = c;
        if (ev.key === "ArrowRight") nc = (c + 1) % nodeCount;
        else if (ev.key === "ArrowLeft") nc = (c - 1 + nodeCount) % nodeCount;
        else if (ev.key === "ArrowDown") nr = (r + 1) % nodeCount;
        else if (ev.key === "ArrowUp") nr = (r - 1 + nodeCount) % nodeCount;
        else return;

        ev.preventDefault();
        if (nr === nc) {
          if (ev.key === "ArrowRight") nc = (nc + 1) % nodeCount;
          else if (ev.key === "ArrowLeft") nc = (nc - 1 + nodeCount) % nodeCount;
          else if (ev.key === "ArrowDown") nr = (nr + 1) % nodeCount;
          else if (ev.key === "ArrowUp") nr = (nr - 1 + nodeCount) % nodeCount;
        }
        const target = gridEl.querySelector<HTMLButtonElement>(
          `button[data-from='${nr}'][data-to='${nc}']`
        );
        target?.focus();
      });

      gridEl.appendChild(btn);
    }
  }

  return { openCount, cutCount, nohbCount };
}

export function renderTermSparkline(
  svg: SVGSVGElement,
  summaries: TickSummary[],
  scrubTick: number,
  maxTicks: number,
  isAlert: boolean
): void {
  while (svg.firstChild) svg.removeChild(svg.firstChild);
  const padL = 28;
  const padR = 10;
  const padT = 8;
  const padB = 16;
  const w = 460 - padL - padR;
  const h = 72 - padT - padB;
  const maxTerm = Math.max(2, ...summaries.map((s) => s.max_term));

  for (const gy of [0, Math.ceil(maxTerm / 2), maxTerm]) {
    const y = padT + h - (gy / maxTerm) * h;
    svg.appendChild(svgEl("line", { x1: padL, y1: y.toFixed(1), x2: padL + w, y2: y.toFixed(1), class: "sp-grid" }));
    const lbl = svgEl("text", { x: padL - 4, y: (y + 3).toFixed(1), "text-anchor": "end", class: "sp-lbl" });
    lbl.textContent = `T${gy}`;
    svg.appendChild(lbl);
  }

  let d = "";
  for (let i = 0; i < summaries.length; i++) {
    const s = summaries[i];
    const x = padL + (s.tick / Math.max(1, maxTicks)) * w;
    const y = padT + h - (s.max_term / maxTerm) * h;
    if (i === 0) {
      d += `M ${x.toFixed(1)} ${y.toFixed(1)}`;
    } else {
      const prevY = padT + h - (summaries[i - 1].max_term / maxTerm) * h;
      d += ` L ${x.toFixed(1)} ${prevY.toFixed(1)} L ${x.toFixed(1)} ${y.toFixed(1)}`;
    }
  }
  svg.appendChild(svgEl("path", { d, class: isAlert ? "sp-line-alert" : "sp-line-ok" }));

  const sx = padL + (scrubTick / Math.max(1, maxTicks)) * w;
  svg.appendChild(
    svgEl("line", {
      x1: sx.toFixed(1),
      y1: padT,
      x2: sx.toFixed(1),
      y2: padT + h,
      class: "sp-tick",
    })
  );

  for (const tx of [0, Math.floor(maxTicks / 2), maxTicks]) {
    const x = padL + (tx / Math.max(1, maxTicks)) * w;
    const lbl = svgEl("text", { x: x.toFixed(1), y: 69, "text-anchor": "middle", class: "sp-lbl" });
    lbl.textContent = `t=${tx}`;
    svg.appendChild(lbl);
  }
}
