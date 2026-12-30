import {
  patchMethodSeedUrl,
  renderLinearizabilityDrawer,
  renderLogsDrawer,
  renderMethodDrawer,
  renderReadProbeDrawer,
  renderRpcsDrawer,
  type DrawerActions,
  type RpcFilter,
} from "./drawers.js";
import {
  linkModeHuman,
  renderLinkMatrix,
  renderTermSparkline,
} from "./link_matrix.js";
import { renderTopologyAndStrip } from "./topology_svg.js";
import {
  nodeLabel,
  roleShort,
  type LinkMode,
  type PresetMetadata,
  type ReadMode,
  type ReadProbeReport,
  type RunResponse,
  type ScenarioSpec,
  type TickDetail,
} from "./types.js";
import { RaftEngine } from "./wasm_bridge.js";

const KEY_RE = /^[A-Za-z0-9_-]{1,32}$/;
const MAX_EVENTS = 128;

function mustEl<T extends HTMLElement>(id: string): T {
  const el = document.getElementById(id);
  if (!el) throw new Error(`Missing DOM element #${id}`);
  return el as T;
}

function mustSvg(id: string): SVGSVGElement {
  const el = document.getElementById(id);
  if (!el) throw new Error(`Missing SVG element #${id}`);
  return el as unknown as SVGSVGElement;
}

function fmtKiB(bytes: number): string {
  return `${(bytes / 1024).toFixed(1)} KiB`;
}

class StageApp {
  private readonly engine: RaftEngine;
  private readonly presets: PresetMetadata[];
  private spec: ScenarioSpec;
  private sim!: RunResponse;
  private detail!: TickDetail;
  private scrubTick = 63;
  private activeTab: "lin" | "logs" | "rpcs" | "probe" | "method" = "lin";
  private rpcFilter: RpcFilter = "all";
  private playTimer: number | null = null;
  private announceTimer: number | null = null;

  private bundleDraftText = "";
  private exportedBundleJson = "";
  private probeTargetNode = 0;
  private probeDriftBoundMilli = 1000;
  private cachedProbe: {
    traceSha256: string;
    targetNode: number;
    driftBoundMilli: number;
    report: ReadProbeReport;
  } | null = null;
  private cachedBundleVerify: {
    traceSha256: string;
    verified: boolean;
    summary: string;
  } | null = null;
  private lastRenderedProbeSha: string | null = null;
  private lastRenderedMethodSha: string | null = null;

  private readonly elSelect = mustEl<HTMLSelectElement>("preset-select");
  private readonly elTogglePv = mustEl<HTMLButtonElement>("toggle-prevote");
  private readonly elToggleCq = mustEl<HTMLButtonElement>("toggle-checkquorum");
  private readonly elCaption = mustEl<HTMLElement>("plate-caption");
  private readonly elStatus = mustEl<HTMLElement>("status-pill");
  private readonly elProofChip = mustEl<HTMLAnchorElement>("proof-chip");
  private readonly elTopoSvg = mustSvg("topo-svg");
  private readonly elNodeStrip = mustEl<HTMLElement>("node-strip");
  private readonly elTickLabel = mustEl<HTMLElement>("tick-label");
  private readonly elTickSlider = mustEl<HTMLInputElement>("tick-slider");
  private readonly elBtnPlay = mustEl<HTMLButtonElement>("btn-play");
  private readonly elMatrix = mustEl<HTMLElement>("matrix-grid");
  private readonly elLegOpen = mustEl<HTMLElement>("leg-open");
  private readonly elLegCut = mustEl<HTMLElement>("leg-cut");
  private readonly elLegNohb = mustEl<HTMLElement>("leg-nohb");
  private readonly elLegNote = mustEl<HTMLElement>("leg-note");
  private readonly elSparkSvg = mustSvg("spark-svg");
  private readonly elSparkStat = mustEl<HTMLElement>("spark-stat");
  private readonly elCfHdr = mustEl<HTMLElement>("cf-scenario-hdr");
  private readonly elVerdictStrip = mustEl<HTMLElement>("verdict-strip");
  private readonly elAnnouncer = mustEl<HTMLElement>("sr-announcer");
  private readonly elThemeToggle = mustEl<HTMLButtonElement>("theme-toggle");
  private readonly elCopyUrl = mustEl<HTMLButtonElement>("copy-url-btn");
  private readonly elFootTelemetry = mustEl<HTMLElement>("foot-telemetry");

  constructor(engine: RaftEngine, presets: PresetMetadata[]) {
    this.engine = engine;
    this.presets = presets;

    for (const p of presets) {
      const opt = document.createElement("option");
      opt.value = p.id;
      opt.textContent = p.label;
      this.elSelect.appendChild(opt);
    }

    const first = presets[0];
    this.spec = structuredClone(first.default_spec);
    this.scrubTick = first.default_scrub_tick;

    // Attempt deterministic #v=1 hash restoration; on invalid hash, fall back cleanly to default preset
    const restored = this.tryRestoreFromHash();
    if (restored) {
      try {
        this.sim = this.engine.runSimulation(restored.spec, true);
        this.spec = restored.spec;
        this.scrubTick = Math.max(0, Math.min(restored.spec.max_ticks, restored.tick));
      } catch {
        this.sim = this.engine.runSimulation(this.spec, true);
      }
    } else {
      this.sim = this.engine.runSimulation(this.spec, true);
    }

    this.bindEvents();
    this.renderTelemetryFooter();
    this.syncThemeButton();
    this.syncControls();
    this.renderCounterfactualCards();
    this.renderCurrentTick();
    this.applyScrollParam();
  }

  private tryRestoreFromHash(): { spec: ScenarioSpec; tick: number } | null {
    const raw = window.location.hash;
    if (!raw || raw.length < 4) return null;
    try {
      return this.engine.decodeUrl(raw);
    } catch {
      return null;
    }
  }

  private announce(msg: string): void {
    if (this.announceTimer !== null) {
      window.clearTimeout(this.announceTimer);
    }
    this.elAnnouncer.textContent = "";
    this.announceTimer = window.setTimeout(() => {
      this.elAnnouncer.textContent = msg;
      this.announceTimer = null;
    }, 10);
  }

  /**
   * Transactionally validates and executes a candidate scenario before mutating live state.
   * On any validation or engine error, rolls back cleanly and announces the error.
   */
  private applyCandidate(
    candidate: ScenarioSpec,
    nextTick: number,
    updateHash: boolean,
    successMsg?: string,
    verifiedImportSummary?: string
  ): boolean {
    try {
      const nextSim = this.engine.runSimulation(candidate, true);
      const clampedTick = Math.max(0, Math.min(candidate.max_ticks, nextTick));
      const nextDetail = this.engine.getTickDetail(clampedTick);
      this.spec = candidate;
      this.sim = nextSim;
      this.detail = nextDetail;
      this.scrubTick = clampedTick;
      this.cachedProbe = null;
      this.exportedBundleJson = "";
      this.probeTargetNode = Math.min(this.probeTargetNode, candidate.node_count - 1);
      this.probeDriftBoundMilli = candidate.flags.clock_drift_bound_milli ?? 1000;
      this.cachedBundleVerify = verifiedImportSummary
        ? {
            traceSha256: nextSim.trace_sha256,
            verified: true,
            summary: verifiedImportSummary,
          }
        : null;
      this.lastRenderedProbeSha = null;
      this.lastRenderedMethodSha = null;
      this.syncControls();
      this.renderCounterfactualCards();
      this.renderCurrentTick(true, true);
      if (updateHash) {
        this.syncUrlHash();
      }
      if (successMsg) {
        this.announce(successMsg);
      }
      return true;
    } catch (err: unknown) {
      const reason = err instanceof Error ? err.message : String(err);
      this.announce(`Action rejected: ${reason}`);
      return false;
    }
  }

  private bindEvents(): void {
    this.elSelect.addEventListener("change", () => {
      const p = this.presets.find((x) => x.id === this.elSelect.value);
      if (!p) return;
      this.stopPlayback();
      this.applyCandidate(
        structuredClone(p.default_spec),
        p.default_scrub_tick,
        true,
        `Loaded preset ${p.short_label} at tick ${p.default_scrub_tick}.`
      );
    });

    mustEl("btn-reset-preset").addEventListener("click", () => {
      const p = this.presets.find((x) => x.id === this.spec.preset_id) ?? this.presets[0];
      this.stopPlayback();
      this.applyCandidate(
        structuredClone(p.default_spec),
        p.default_scrub_tick,
        true,
        `Reset preset ${p.short_label} to default events.`
      );
    });

    this.elTogglePv.addEventListener("click", () => {
      const cand = structuredClone(this.spec);
      cand.flags.pre_vote = !cand.flags.pre_vote;
      this.applyCandidate(
        cand,
        this.scrubTick,
        true,
        `PreVote ${cand.flags.pre_vote ? "enabled" : "disabled"}.`
      );
    });

    this.elToggleCq.addEventListener("click", () => {
      const cand = structuredClone(this.spec);
      cand.flags.check_quorum = !cand.flags.check_quorum;
      this.applyCandidate(
        cand,
        this.scrubTick,
        true,
        `CheckQuorum ${cand.flags.check_quorum ? "enabled" : "disabled"}.`
      );
    });

    for (const btn of Array.from(document.querySelectorAll<HTMLButtonElement>(".rm-segmented .seg-btn"))) {
      btn.addEventListener("click", () => {
        const rm = btn.dataset.rm as ReadMode | undefined;
        if (!rm) return;
        const cand = structuredClone(this.spec);
        cand.flags.read_mode = rm;
        this.applyCandidate(cand, this.scrubTick, true, `Client read mode switched to ${rm}.`);
      });
    }

    this.elTickSlider.addEventListener("input", () => {
      this.stopPlayback();
      this.scrubTick = Math.max(0, Math.min(this.spec.max_ticks, Number(this.elTickSlider.value)));
      this.renderCurrentTick();
      this.syncUrlHash();
    });

    mustEl("btn-step-back").addEventListener("click", () => {
      this.stopPlayback();
      if (this.scrubTick > 0) {
        this.scrubTick -= 1;
        this.renderCurrentTick();
        this.syncUrlHash();
      }
    });

    mustEl("btn-step-fwd").addEventListener("click", () => {
      this.stopPlayback();
      if (this.scrubTick < this.spec.max_ticks) {
        this.scrubTick += 1;
        this.renderCurrentTick();
        this.syncUrlHash();
      }
    });

    this.elBtnPlay.addEventListener("click", () => {
      if (this.playTimer !== null) {
        this.stopPlayback();
      } else {
        this.startPlayback();
      }
    });

    mustEl("btn-heal-all").addEventListener("click", () => {
      const tick = this.scrubTick;
      const impaired = this.detail.links.filter((l) => !l.up || l.drop_heartbeats_only);
      if (impaired.length === 0) {
        this.announce("All directed links are already open.");
        return;
      }
      const cand = structuredClone(this.spec);
      cand.events = cand.events.filter((ev) => !(ev.at_tick === tick && "SetLink" in ev.action));
      for (const l of impaired) {
        if (cand.events.length >= MAX_EVENTS) {
          this.announce(`Event limit (${MAX_EVENTS}) reached; reset preset before adding more faults.`);
          return;
        }
        cand.events.push({
          at_tick: tick,
          action: {
            SetLink: {
              from: l.from,
              to: l.to,
              up: true,
              drop_heartbeats_only: false,
              delay_ticks: l.delay_ticks || 2,
              jitter_ticks: 0,
              drop_rate_pct: 0,
            },
          },
        });
      }
      this.applyCandidate(cand, tick, true, `Healed ${impaired.length} impaired links at tick ${tick}.`);
    });

    this.elThemeToggle.addEventListener("click", () => {
      const cur = document.documentElement.getAttribute("data-theme") === "dark" ? "dark" : "light";
      const next = cur === "dark" ? "light" : "dark";
      document.documentElement.setAttribute("data-theme", next);
      try {
        window.localStorage.setItem("raft-stage-theme", next);
      } catch {
        // Ignore storage restrictions
      }
      this.syncThemeButton();
      this.announce(`Dark theme ${next === "dark" ? "enabled" : "disabled"}.`);
    });

    this.elCopyUrl.addEventListener("click", () => {
      this.syncUrlHash();
      const fullUrl = window.location.href;
      if (navigator.clipboard && navigator.clipboard.writeText) {
        navigator.clipboard.writeText(fullUrl).catch(() => {});
      }
      const verTag = window.location.hash.startsWith("#v=2") ? "#v=2" : "#v=1";
      this.elCopyUrl.textContent = `Copied ${verTag}`;
      this.announce("Deterministic seed URL copied to clipboard.");
      window.setTimeout(() => {
        this.elCopyUrl.textContent = "Share URL";
      }, 1500);
    });

    // WAI-ARIA tablist with roving tabindex and ArrowLeft/ArrowRight/Home/End keyboard navigation
    const tabs: Array<["lin" | "logs" | "rpcs" | "probe" | "method", string, string]> = [
      ["lin", "tab-lin", "panel-lin"],
      ["logs", "tab-logs", "panel-logs"],
      ["rpcs", "tab-rpcs", "panel-rpcs"],
      ["probe", "tab-probe", "panel-probe"],
      ["method", "tab-method", "panel-method"],
    ];

    const activateTab = (idx: number, focusTab: boolean): void => {
      const [key, tabId] = tabs[idx];
      this.activeTab = key;
      for (const [k, tid, pid] of tabs) {
        const el = mustEl(tid);
        const selected = k === key;
        el.setAttribute("aria-selected", String(selected));
        el.tabIndex = selected ? 0 : -1;
        mustEl(pid).classList.toggle("is-hidden", !selected);
      }
      if (focusTab) {
        mustEl(tabId).focus();
      }
      this.renderActiveDrawer(false);
    };

    tabs.forEach(([, tabId], idx) => {
      const tabEl = mustEl(tabId);
      tabEl.addEventListener("click", () => activateTab(idx, false));
      tabEl.addEventListener("keydown", (ev) => {
        if (ev.key === "ArrowRight") {
          ev.preventDefault();
          activateTab((idx + 1) % tabs.length, true);
        } else if (ev.key === "ArrowLeft") {
          ev.preventDefault();
          activateTab((idx - 1 + tabs.length) % tabs.length, true);
        } else if (ev.key === "Home") {
          ev.preventDefault();
          activateTab(0, true);
        } else if (ev.key === "End") {
          ev.preventDefault();
          activateTab(tabs.length - 1, true);
        }
      });
    });

    this.elProofChip.addEventListener("click", () => {
      activateTab(4, false);
    });
  }

  private startPlayback(): void {
    const still = document.documentElement.getAttribute("data-still") === "1";
    const reduced = window.matchMedia && window.matchMedia("(prefers-reduced-motion: reduce)").matches;
    if (still || reduced) {
      this.announce("Playback paused under reduced motion or still mode; use Step buttons or slider.");
      return;
    }
    this.elBtnPlay.setAttribute("aria-pressed", "true");
    this.elBtnPlay.textContent = "Pause";
    this.playTimer = window.setInterval(() => {
      if (this.scrubTick >= this.spec.max_ticks) {
        this.scrubTick = 0;
      } else {
        this.scrubTick += 1;
      }
      this.renderCurrentTick();
    }, 110);
  }

  private stopPlayback(): void {
    if (this.playTimer !== null) {
      window.clearInterval(this.playTimer);
      this.playTimer = null;
    }
    this.elBtnPlay.setAttribute("aria-pressed", "false");
    this.elBtnPlay.textContent = "Play";
  }

  private syncThemeButton(): void {
    const isDark = document.documentElement.getAttribute("data-theme") === "dark";
    this.elThemeToggle.textContent = "Dark Theme";
    this.elThemeToggle.setAttribute("aria-pressed", String(isDark));
  }

  private applyScrollParam(): void {
    const yRaw = new URLSearchParams(window.location.search).get("y");
    if (yRaw) {
      const y = Number(yRaw);
      if (Number.isFinite(y) && y >= 0) {
        window.scrollTo(0, y);
      }
    }
  }

  private renderTelemetryFooter(): void {
    const m = this.engine.meta;
    this.elFootTelemetry.textContent =
      `WASM: ${fmtKiB(m.wasmRawBytes)} raw (${fmtKiB(m.wasmGzipBytes)} gz · ${fmtKiB(m.wasmBrotliBytes)} br) · Embedded JS: ${fmtKiB(m.embeddedJsBytes)} (${fmtKiB(m.embeddedJsGzipBytes)} gz · ${fmtKiB(m.embeddedJsBrotliBytes)} br) · 0 host imports`;
  }

  private syncUrlHash(): void {
    try {
      const encoded = this.engine.encodeUrl(this.spec, this.scrubTick);
      const nextHash = `#${encoded}`;
      if (window.location.hash !== nextHash) {
        window.history.replaceState(null, "", `${window.location.pathname}${window.location.search}${nextHash}`);
      }
    } catch {
      // Spec exceeds URL cap; leave hash untouched
    }
  }

  private cycleMatrixLink(from: number, to: number, nextMode: LinkMode): void {
    const tick = this.scrubTick;
    const cand = structuredClone(this.spec);
    cand.events = cand.events.filter(
      (ev) =>
        !(
          ev.at_tick === tick &&
          "SetLink" in ev.action &&
          ev.action.SetLink.from === from &&
          ev.action.SetLink.to === to
        )
    );
    if (cand.events.length >= MAX_EVENTS) {
      this.announce(`Event limit (${MAX_EVENTS}) reached; reset preset before adding more faults.`);
      return;
    }
    cand.events.push({
      at_tick: tick,
      action: {
        SetLink: {
          from,
          to,
          up: nextMode !== "cut",
          drop_heartbeats_only: nextMode === "nohb",
          delay_ticks: 2,
          jitter_ticks: 0,
          drop_rate_pct: 0,
        },
      },
    });
    this.applyCandidate(
      cand,
      tick,
      true,
      `Link ${nodeLabel(from)} to ${nodeLabel(to)} changed to ${linkModeHuman(nextMode)} at tick ${tick}.`
    );
  }

  private syncControls(): void {
    if (this.presets.some((p) => p.id === this.spec.preset_id)) {
      this.elSelect.value = this.spec.preset_id;
    }
    this.elTogglePv.setAttribute("aria-pressed", String(this.spec.flags.pre_vote));
    this.elTogglePv.textContent = this.spec.flags.pre_vote ? "PreVote: ON" : "PreVote: OFF";
    this.elToggleCq.setAttribute("aria-pressed", String(this.spec.flags.check_quorum));
    this.elToggleCq.textContent = this.spec.flags.check_quorum ? "CheckQuorum: ON" : "CheckQuorum: OFF";

    for (const btn of Array.from(document.querySelectorAll<HTMLButtonElement>(".rm-segmented .seg-btn"))) {
      btn.setAttribute("aria-pressed", String(btn.dataset.rm === this.spec.flags.read_mode));
    }

    this.elTickSlider.max = String(this.spec.max_ticks);
    this.elTickSlider.value = String(this.scrubTick);

    const safetyOk =
      this.sim.safety.election_safety &&
      this.sim.safety.leader_append_only &&
      this.sim.safety.log_matching &&
      this.sim.safety.leader_completeness &&
      this.sim.safety.state_machine_safety;
    const linLabel =
      this.sim.linearizability.status === "Linearizable"
        ? "Porcupine: LIN"
        : this.sim.linearizability.status === "NonLinearizable"
          ? "Porcupine: VIOLATION"
          : "Porcupine: CAP";
    this.elProofChip.textContent = `${safetyOk ? "5/5" : "FAIL"} Safety · ${linLabel}`;
  }

  private renderCounterfactualCards(): void {
    const presetMeta = this.presets.find((p) => p.id === this.spec.preset_id);
    const scenName = presetMeta ? presetMeta.short_label.toUpperCase() : "CUSTOM SCENARIO";
    this.elCfHdr.textContent = `COUNTERFACTUAL SWEEP · SCENARIO: ${scenName} · RUN TICKS 0–${this.spec.max_ticks} · SEED ${this.spec.seed}`;

    while (this.elVerdictStrip.firstChild) {
      this.elVerdictStrip.removeChild(this.elVerdictStrip.firstChild);
    }

    for (const cf of this.sim.counterfactuals) {
      const card = document.createElement("button");
      card.type = "button";
      const isActive =
        this.spec.flags.pre_vote === cf.pre_vote &&
        this.spec.flags.check_quorum === cf.check_quorum &&
        this.spec.flags.read_mode === cf.read_mode;
      card.className = isActive ? "verdict-card active" : "verdict-card";

      const top = document.createElement("span");
      top.className = "v-top";
      const name = document.createElement("span");
      name.className = "v-name";
      name.textContent = cf.label;

      const badge = document.createElement("span");
      const isAlert =
        cf.linearizability_status === "NonLinearizable" ||
        cf.leader_disruptions > 0 ||
        cf.spurious_term_bumps > 0;
      badge.className = isAlert ? "v-badge alert" : "v-badge ok";
      badge.textContent = cf.headline;

      top.appendChild(name);
      top.appendChild(badge);

      const sub = document.createElement("span");
      sub.className = "v-sub mono";
      sub.textContent = `Run max T${cf.max_term} by t=${this.spec.max_ticks} · ${cf.leader_disruptions} disrupts · ${cf.spurious_term_bumps} bumps · ${cf.committed_entries} commits`;

      card.appendChild(top);
      card.appendChild(sub);

      card.addEventListener("click", () => {
        const cand = structuredClone(this.spec);
        cand.flags.pre_vote = cf.pre_vote;
        cand.flags.check_quorum = cf.check_quorum;
        cand.flags.read_mode = cf.read_mode;
        this.applyCandidate(cand, this.scrubTick, true, `Applied protocol configuration ${cf.label}.`);
      });
      this.elVerdictStrip.appendChild(card);
    }
  }

  private renderCurrentTick(useCachedDetail = false, forceDrawerRebuild = false): void {
    if (!useCachedDetail) {
      this.detail = this.engine.getTickDetail(this.scrubTick);
    }
    const curSummary = this.sim.tick_summaries[this.scrubTick];
    this.elTickSlider.value = String(this.scrubTick);
    this.elTickLabel.textContent = `Tick ${this.scrubTick} / ${this.spec.max_ticks}`;

    const presetMeta = this.presets.find((p) => p.id === this.spec.preset_id);
    const scenShort = presetMeta ? presetMeta.short_label.toUpperCase() : "CUSTOM";
    this.elCaption.textContent = `${scenShort} · SEED ${this.spec.seed} · ${this.spec.node_count} NODES`;

    // Status pill strictly reflects the active scrubTick state.
    const leadersNow = curSummary.nodes.filter((n) => !n.crashed && n.role === "Leader");
    const candsNow = curSummary.nodes.filter(
      (n) => !n.crashed && (n.role === "Candidate" || n.role === "PreCandidate")
    );
    const violation = this.sim.linearizability.violation;
    const offendingOp = violation
      ? this.sim.client_ops.find((o) => o.op_id === violation.offending_op_id)
      : null;
    const violationTick = offendingOp ? (offendingOp.return_tick ?? offendingOp.invoke_tick) : null;

    if (violation && offendingOp && violationTick !== null && this.scrubTick >= violationTick) {
      const opTag = offendingOp.kind === "Get" ? "GET" : "Put" in offendingOp.kind ? "PUT" : "CAS";
      this.elStatus.className = "status-pill alert";
      this.elStatus.textContent = `TICK ${this.scrubTick} · NON-LINEARIZABLE · Op #${violation.offending_op_id} ${opTag}(${violation.key}) on ${nodeLabel(offendingOp.target_node)}`;
    } else if (curSummary.max_term > 1 && (this.sim.metrics.leader_disruptions > 0 || this.sim.metrics.spurious_term_bumps > 0)) {
      const leadStr = leadersNow.map((n) => `${nodeLabel(n.id)}:LDR T${n.current_term}`).join(" ");
      const candStr = candsNow.map((n) => `${nodeLabel(n.id)}:${roleShort(n.role)} T${n.current_term}`).join(" ");
      const detailStr = [leadStr, candStr].filter(Boolean).join(" · ") || `max T${curSummary.max_term}`;
      this.elStatus.className = "status-pill alert";
      this.elStatus.textContent = `TICK ${this.scrubTick} · TERM STORM · ${detailStr}`;
    } else if (violation && violationTick !== null && this.scrubTick < violationTick) {
      this.elStatus.className = "status-pill ok";
      this.elStatus.textContent = `TICK ${this.scrubTick} · T${curSummary.max_term} active · violation fires at t=${violationTick}`;
    } else {
      const leadStr = leadersNow.length > 0
        ? leadersNow.map((n) => `${nodeLabel(n.id)}:LDR T${n.current_term}`).join(" ")
        : `T${curSummary.max_term} election`;
      this.elStatus.className = "status-pill ok";
      this.elStatus.textContent = `TICK ${this.scrubTick} · STABLE · ${leadStr}`;
    }

    renderTopologyAndStrip(
      this.elTopoSvg,
      this.elNodeStrip,
      curSummary.nodes,
      this.detail.links,
      this.sim.messages,
      this.scrubTick,
      curSummary.max_term
    );

    const counts = renderLinkMatrix(
      this.elMatrix,
      this.spec.node_count,
      this.detail.links,
      (from, to, nextMode) => this.cycleMatrixLink(from, to, nextMode)
    );
    this.elLegOpen.textContent = `${counts.openCount} OPEN`;
    this.elLegCut.textContent = `${counts.cutCount} CUT`;
    this.elLegNohb.textContent = `${counts.nohbCount} NO-HB`;
    this.elLegNote.textContent =
      counts.cutCount > 0 || counts.nohbCount > 0
        ? `At tick ${this.scrubTick}: ${counts.cutCount} cut and ${counts.nohbCount} heartbeat-filtered directed paths.`
        : `At tick ${this.scrubTick}: full symmetric mesh. Click any cell to inject an asymmetric fault.`;

    // Sparkline header explicitly labels the full-run summary separately from active scrubTick.
    const runAlert =
      this.sim.linearizability.status === "NonLinearizable" ||
      this.sim.metrics.leader_disruptions > 0 ||
      this.sim.metrics.spurious_term_bumps > 0;
    this.elSparkStat.textContent =
      `Run max T${this.sim.metrics.max_term} by t=${this.spec.max_ticks} · ${this.sim.metrics.leader_disruptions} disrupts · ${this.sim.metrics.spurious_term_bumps} bumps`;
    renderTermSparkline(
      this.elSparkSvg,
      this.sim.tick_summaries,
      this.scrubTick,
      this.spec.max_ticks,
      runAlert
    );

    this.renderActiveDrawer(forceDrawerRebuild);
  }

  private drawerActions(): DrawerActions {
    return {
      onInjectPut: (target, key, value) => {
        if (!KEY_RE.test(key)) {
          this.announce("Invalid key: use 1–32 ASCII letters, digits, underscore, or hyphen.");
          return;
        }
        if (!Number.isSafeInteger(value)) {
          this.announce("Invalid value: must be a safe integer within ±9007199254740991.");
          return;
        }
        if (this.spec.events.length >= MAX_EVENTS) {
          this.announce(`Event limit (${MAX_EVENTS}) reached.`);
          return;
        }
        const cand = structuredClone(this.spec);
        cand.events.push({
          at_tick: this.scrubTick,
          action: { ClientPut: { target, key, value } },
        });
        this.applyCandidate(cand, this.scrubTick, true, `Injected PUT ${key}=${value} at tick ${this.scrubTick}.`);
      },
      onInjectGet: (target, key) => {
        if (!KEY_RE.test(key)) {
          this.announce("Invalid key: use 1–32 ASCII letters, digits, underscore, or hyphen.");
          return;
        }
        if (this.spec.events.length >= MAX_EVENTS) {
          this.announce(`Event limit (${MAX_EVENTS}) reached.`);
          return;
        }
        const cand = structuredClone(this.spec);
        cand.events.push({
          at_tick: this.scrubTick,
          action: { ClientGet: { target, key } },
        });
        this.applyCandidate(cand, this.scrubTick, true, `Injected GET ${key} at tick ${this.scrubTick}.`);
      },
      onInjectClockSlow: (node, rateMilli) => {
        if (this.spec.events.length >= MAX_EVENTS) {
          this.announce(`Event limit (${MAX_EVENTS}) reached.`);
          return;
        }
        const cand = structuredClone(this.spec);
        cand.events.push({
          at_tick: this.scrubTick,
          action: { SetClockRate: { node, rate_milli: rateMilli } },
        });
        this.applyCandidate(
          cand,
          this.scrubTick,
          true,
          `Set node ${nodeLabel(node)} clock rate to ${(rateMilli / 1000).toFixed(2)}x at tick ${this.scrubTick}.`
        );
      },
      onToggleCrash: (node, currentlyCrashed) => {
        if (this.spec.events.length >= MAX_EVENTS) {
          this.announce(`Event limit (${MAX_EVENTS}) reached.`);
          return;
        }
        const cand = structuredClone(this.spec);
        cand.events.push({
          at_tick: this.scrubTick,
          action: currentlyCrashed ? { RestartNode: { node } } : { CrashNode: { node } },
        });
        this.applyCandidate(
          cand,
          this.scrubTick,
          true,
          `${currentlyCrashed ? "Restarted" : "Crashed"} node ${nodeLabel(node)} at tick ${this.scrubTick}.`
        );
      },
      onInjectSnapshot: (node) => {
        if (this.spec.events.length >= MAX_EVENTS) {
          this.announce(`Event limit (${MAX_EVENTS}) reached.`);
          return;
        }
        const cand = structuredClone(this.spec);
        cand.events.push({
          at_tick: this.scrubTick,
          action: { TriggerSnapshot: { node } },
        });
        this.applyCandidate(
          cand,
          this.scrubTick,
          true,
          `Triggered log compaction snapshot on node ${nodeLabel(node)} at tick ${this.scrubTick}.`
        );
      },
      onInjectTransfer: (target) => {
        if (this.spec.events.length >= MAX_EVENTS) {
          this.announce(`Event limit (${MAX_EVENTS}) reached.`);
          return;
        }
        const cand = structuredClone(this.spec);
        cand.events.push({
          at_tick: this.scrubTick,
          action: { TransferLeadership: { target } },
        });
        this.applyCandidate(
          cand,
          this.scrubTick,
          true,
          `Initiated lease-safe TimeoutNow leadership transfer to node ${nodeLabel(target)} at tick ${this.scrubTick}.`
        );
      },
      onProposeJoint: (newVoters) => {
        if (this.spec.events.length >= MAX_EVENTS) {
          this.announce(`Event limit (${MAX_EVENTS}) reached.`);
          return;
        }
        const cand = structuredClone(this.spec);
        cand.events.push({
          at_tick: this.scrubTick,
          action: { StartConfigChange: { new_voters: newVoters } },
        });
        this.applyCandidate(
          cand,
          this.scrubTick,
          true,
          `Proposed joint consensus migration to {${newVoters.map(nodeLabel).join(",")}} at tick ${this.scrubTick}.`
        );
      },
      onDropPacket: (sendTick, msgId) => {
        if (this.spec.events.length >= MAX_EVENTS) {
          this.announce(`Event limit (${MAX_EVENTS}) reached.`);
          return;
        }
        const cand = structuredClone(this.spec);
        cand.events.push({
          at_tick: sendTick,
          action: { DropInFlightMsg: { msg_id: msgId } },
        });
        this.applyCandidate(cand, this.scrubTick, true, `Dropped RPC packet #${msgId} sent at tick ${sendTick}.`);
      },
      onRunProbe: (targetNode, driftBoundMilli) => {
        this.probeTargetNode = targetNode;
        this.probeDriftBoundMilli = driftBoundMilli;
        const probeSpec = structuredClone(this.spec);
        probeSpec.flags.clock_drift_bound_milli = driftBoundMilli;
        const existingClockFault = this.spec.events.find(
          (ev) => "SetClockRate" in ev.action && ev.action.SetClockRate.node === targetNode
        );
        const faultTick = existingClockFault
          ? existingClockFault.at_tick
          : Math.min(this.scrubTick, this.spec.max_ticks);
        try {
          const report = this.engine.runReadProbe({
            spec: probeSpec,
            target_node: targetNode,
            fault_tick: faultTick,
          });
          this.cachedProbe = {
            traceSha256: this.sim.trace_sha256,
            targetNode,
            driftBoundMilli,
            report,
          };
          this.renderActiveDrawer(true);
          const breakDesc =
            report.critical_lease_break_rate_milli !== null
              ? `LeaseRead breaks at <= ${report.critical_lease_break_rate_milli}`
              : "no LeaseRead break observed";
          this.announce(
            `Clock-drift probe complete (${(driftBoundMilli / 1000).toFixed(1)}x bound): ${breakDesc}; ReadIndex ${report.read_index_always_linearizable ? "100% linearizable" : "check required"}.`
          );
        } catch (err: unknown) {
          const reason = err instanceof Error ? err.message : String(err);
          this.announce(`Clock-drift probe rejected: ${reason}`);
        }
      },
      onApplySeedUrl: (rawUrl) => {
        const trimmed = rawUrl.trim();
        if (!trimmed) return;
        const hashIdx = trimmed.indexOf("#");
        const payload = hashIdx >= 0 ? trimmed.slice(hashIdx) : trimmed;
        try {
          const decoded = this.engine.decodeUrl(payload);
          this.stopPlayback();
          this.applyCandidate(
            decoded.spec,
            decoded.tick,
            true,
            `Loaded deterministic seed URL at tick ${decoded.tick}.`
          );
        } catch (e: unknown) {
          this.announce(`Invalid seed URL: ${String(e)}`);
        }
      },
      onCopyJson: () => {
        const txt = JSON.stringify(this.spec, null, 2);
        if (navigator.clipboard && navigator.clipboard.writeText) {
          navigator.clipboard.writeText(txt).catch(() => {});
        }
        this.announce("Scenario specification JSON copied.");
      },
      onExportBundle: () => {
        try {
          const { bundle_json } = this.engine.exportTraceBundle(this.spec, this.scrubTick);
          this.exportedBundleJson = bundle_json;
          if (navigator.clipboard && navigator.clipboard.writeText) {
            navigator.clipboard.writeText(bundle_json).catch(() => {});
          }
          this.renderActiveDrawer(true);
          this.announce(
            `Exported deterministic v2 trace bundle (${bundle_json.length} bytes, SHA ${this.sim.trace_sha256.slice(0, 12)}).`
          );
        } catch (err: unknown) {
          const reason = err instanceof Error ? err.message : String(err);
          this.announce(`Trace bundle export failed: ${reason}`);
        }
      },
      onDownloadBundle: () => {
        try {
          const json =
            this.exportedBundleJson ||
            this.engine.exportTraceBundle(this.spec, this.scrubTick).bundle_json;
          this.exportedBundleJson = json;
          const blob = new Blob([json], { type: "application/json" });
          const blobUrl = URL.createObjectURL(blob);
          const a = document.createElement("a");
          a.href = blobUrl;
          a.download = `raft-trace-${this.spec.preset_id || "custom"}-v2.json`;
          document.body.appendChild(a);
          a.click();
          document.body.removeChild(a);
          window.setTimeout(() => URL.revokeObjectURL(blobUrl), 1000);
          this.renderActiveDrawer(true);
          this.announce(`Downloaded deterministic v2 trace bundle (${json.length} bytes).`);
        } catch (err: unknown) {
          const reason = err instanceof Error ? err.message : String(err);
          this.announce(`Trace bundle download failed: ${reason}`);
        }
      },
      onImportBundle: (rawJson) => {
        const trimmed = rawJson.trim();
        if (!trimmed) {
          this.announce("Trace bundle input is empty.");
          return;
        }
        this.bundleDraftText = rawJson;
        try {
          const { verification, bundle } = this.engine.importTraceBundle(trimmed);
          if (!verification.verified) {
            this.cachedBundleVerify = {
              traceSha256: this.sim.trace_sha256,
              verified: false,
              summary: `MISMATCH · ${verification.mismatches[0] ?? "digest mismatch"}`,
            };
            this.renderActiveDrawer(true);
            this.announce(
              `Trace bundle verification MISMATCH: active scenario preserved (${verification.mismatches.join("; ")}).`
            );
            return;
          }
          this.stopPlayback();
          this.applyCandidate(
            bundle.spec,
            bundle.scrub_tick,
            true,
            `Verified and imported v2 trace bundle (${verification.actual_trace_sha256.slice(0, 12)}) at tick ${bundle.scrub_tick}.`,
            `VERIFIED · SHA ${verification.actual_trace_sha256.slice(0, 12)}`
          );
        } catch (err: unknown) {
          const reason = err instanceof Error ? err.message : String(err);
          this.cachedBundleVerify = {
            traceSha256: this.sim.trace_sha256,
            verified: false,
            summary: `REJECTED · ${reason}`,
          };
          this.renderActiveDrawer(true);
          this.announce(`Trace bundle rejected: ${reason}`);
        }
      },
      onBundleDraftChange: (text) => {
        this.bundleDraftText = text;
      },
    };
  }

  private renderActiveDrawer(forceRebuild = false): void {
    const actions = this.drawerActions();
    if (this.activeTab === "lin") {
      renderLinearizabilityDrawer(mustEl("panel-lin"), this.sim, this.detail, this.scrubTick, actions);
    } else if (this.activeTab === "logs") {
      renderLogsDrawer(mustEl("panel-logs"), this.spec, this.detail, this.scrubTick, actions);
    } else if (this.activeTab === "rpcs") {
      renderRpcsDrawer(
        mustEl("panel-rpcs"),
        this.sim,
        this.scrubTick,
        this.rpcFilter,
        (next) => {
          this.rpcFilter = next;
          this.renderActiveDrawer(true);
        },
        actions
      );
    } else if (this.activeTab === "probe") {
      if (!forceRebuild && this.lastRenderedProbeSha === this.sim.trace_sha256) {
        return;
      }
      const report =
        this.cachedProbe &&
        this.cachedProbe.traceSha256 === this.sim.trace_sha256 &&
        this.cachedProbe.targetNode === this.probeTargetNode &&
        this.cachedProbe.driftBoundMilli === this.probeDriftBoundMilli
          ? this.cachedProbe.report
          : null;
      renderReadProbeDrawer(
        mustEl("panel-probe"),
        this.spec,
        this.probeTargetNode,
        this.probeDriftBoundMilli,
        report,
        (node, bound) => {
          this.probeTargetNode = node;
          this.probeDriftBoundMilli = bound;
        },
        actions
      );
      this.lastRenderedProbeSha = this.sim.trace_sha256;
    } else {
      let hash = "";
      try {
        hash = `#${this.engine.encodeUrl(this.spec, this.scrubTick)}`;
      } catch {
        hash = "(exceeds 4096 B URL cap)";
      }
      const fullUrl = `${window.location.origin}${window.location.pathname}${hash}`;
      const panel = mustEl("panel-method");
      if (!forceRebuild && this.lastRenderedMethodSha === this.sim.trace_sha256) {
        patchMethodSeedUrl(panel, fullUrl);
        return;
      }
      const verification =
        this.cachedBundleVerify && this.cachedBundleVerify.traceSha256 === this.sim.trace_sha256
          ? {
              verified: this.cachedBundleVerify.verified,
              summary: this.cachedBundleVerify.summary,
            }
          : null;
      renderMethodDrawer(
        panel,
        this.sim,
        this.engine.meta,
        fullUrl,
        {
          exportedJson: this.exportedBundleJson,
          draftText: this.bundleDraftText,
          verification,
        },
        actions
      );
      this.lastRenderedMethodSha = this.sim.trace_sha256;
    }
  }
}

async function main(): Promise<void> {
  const engine = await RaftEngine.init();
  const presets = engine.getPresets();
  new StageApp(engine, presets);
  document.body.dataset.wasmReady = "1";
}

main().catch((err: unknown) => {
  const pill = document.getElementById("status-pill");
  if (pill) {
    pill.textContent = `Initialization error: ${String(err)}`;
    pill.className = "status-pill alert";
  }
});
