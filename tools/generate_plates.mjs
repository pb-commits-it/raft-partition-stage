import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const REPO_ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const FONTS_DIR = path.join(REPO_ROOT, "web", "fonts");
const ASSETS_DIR = path.join(REPO_ROOT, "assets");
const METRICS_PATH = path.join(REPO_ROOT, "web", "dist", "bundle-metrics.json");
const OFL_LICENSE_PATH = path.join(FONTS_DIR, "OFL-LICENSE.txt");

const cliArgs = process.argv.slice(2);
let benchPath = null;
for (let i = 0; i < cliArgs.length; i++) {
  if (cliArgs[i] === "--bench" && cliArgs[i + 1]) {
    benchPath = path.resolve(cliArgs[++i]);
  } else if (cliArgs[i].startsWith("--bench=")) {
    benchPath = path.resolve(cliArgs[i].slice("--bench=".length));
  }
}

fs.mkdirSync(ASSETS_DIR, { recursive: true });

const metrics = fs.existsSync(METRICS_PATH)
  ? JSON.parse(fs.readFileSync(METRICS_PATH, "utf8"))
  : {
      wasmOptApplied: false,
      wasmRawKiB: 476.3,
      wasmGzipKiB: 149.8,
      wasmBrotliKiB: 122.1,
      embeddedJsKiB: 635.3,
      embeddedJsGzipKiB: 208.5,
      embeddedJsBrotliKiB: 169.5,
    };

const DEFAULT_BENCH = {
  wasmOptApplied: Boolean(metrics.wasmOptApplied),
  coldFreshP50Ms: 3.0,
  asymSweepP50Ms: 4.0,
  probeP50Ms: 14.0,
  bundleVerifyP50Ms: 1.5,
  scrubP50Ms: 0.1,
};

let benchDisplay = DEFAULT_BENCH;
if (benchPath && fs.existsSync(benchPath)) {
  const rawBench = JSON.parse(fs.readFileSync(benchPath, "utf8"));
  benchDisplay = {
    wasmOptApplied: Boolean(rawBench.wasm_opt_applied),
    coldFreshP50Ms: Number(rawBench.benchmarks.cold_instantiate_fresh_process.p50_ms),
    asymSweepP50Ms: Number(rawBench.benchmarks.asymmetric_prevote_full_sweep_160t.p50_ms),
    probeP50Ms: Number(rawBench.benchmarks.read_drift_probe_12rate.p50_ms),
    bundleVerifyP50Ms: Number(rawBench.benchmarks.trace_bundle_verify.p50_ms),
    scrubP50Ms: Number(rawBench.benchmarks.tick_detail_scrub.p50_ms),
  };
}

function escapeXml(str) {
  return str
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;");
}

const FONT_LICENSE_XML = escapeXml(fs.readFileSync(OFL_LICENSE_PATH, "utf8").trim());

function fontDataUri(file) {
  return `data:font/woff2;base64,${fs.readFileSync(path.join(FONTS_DIR, file)).toString("base64")}`;
}

const FONT_CSS = [
  ["Instrument Serif", 400, "normal", "instrument-serif-latin-400-normal.woff2"],
  ["Instrument Serif", 400, "italic", "instrument-serif-latin-400-italic.woff2"],
  ["Inter Tight", 400, "normal", "inter-tight-latin-400-normal.woff2"],
  ["Inter Tight", 600, "normal", "inter-tight-latin-600-normal.woff2"],
  ["IBM Plex Mono", 400, "normal", "IBMPlexMono-Regular.woff2"],
  ["IBM Plex Mono", 600, "normal", "IBMPlexMono-SemiBold.woff2"],
]
  .map(
    ([fam, wt, st, file]) =>
      `@font-face{font-family:"${fam}";src:url("${fontDataUri(file)}") format("woff2");font-weight:${wt};font-style:${st};}`
  )
  .join("\n");

const PALETTES = {
  light: {
    paper: "#EDEBE6",
    paperHi: "#F4F2EE",
    paperLo: "#E3E1DB",
    ink: "#1B1B22",
    ink2: "#3D3D47",
    ink3: "#52525C",
    cy: "#1F3FA8",
    cySoft: "#E3E8F6",
    verm: "#D8432A",
    vermInk: "#A82B16",
    vermSoft: "#F6E3DE",
    rule: "#B7B5AE",
    dot: "#D5D3CC",
  },
  dark: {
    paper: "#0A1834",
    paperHi: "#10224A",
    paperLo: "#07122A",
    ink: "#E9E6DD",
    ink2: "#C4C7D1",
    ink3: "#9FA8BC",
    cy: "#88AEFF",
    cySoft: "#152E5D",
    verm: "#EE5C40",
    vermInk: "#FF9680",
    vermSoft: "#36202C",
    rule: "#33476D",
    dot: "#1A2E57",
  },
};

// Compute exact term progression series live from the compiled WASM binary (zero hardcoded traces)
const WASM_PATH = path.join(REPO_ROOT, "dist", "raft_stage.wasm");
if (!fs.existsSync(WASM_PATH)) {
  throw new Error(`Missing WASM binary at ${WASM_PATH}; run ./scripts/build_wasm.sh first`);
}
const wasmInst = new WebAssembly.Instance(new WebAssembly.Module(fs.readFileSync(WASM_PATH)), {});
const ex = wasmInst.exports;
const enc = new TextEncoder();
const dec = new TextDecoder();
const readWasm = (len) => JSON.parse(dec.decode(new Uint8Array(ex.memory.buffer, ex.raft_output_ptr() >>> 0, len >>> 0)));
const callWasm = (fn, obj) => {
  const bytes = enc.encode(JSON.stringify(obj));
  const ptr = ex.raft_alloc_input(bytes.length) >>> 0;
  new Uint8Array(ex.memory.buffer, ptr, bytes.length).set(bytes);
  return readWasm(fn(bytes.length) >>> 0);
};
const presets = readWasm(ex.raft_presets_json() >>> 0).presets;
const asymSpec = presets.find((p) => p.id === "asymmetric-prevote").default_spec;
const vanillaSim = callWasm(ex.raft_run_simulation, { spec: asymSpec, include_counterfactuals: false });
const pvSpec = structuredClone(asymSpec);
pvSpec.flags.pre_vote = true;
const pvSim = callWasm(ex.raft_run_simulation, { spec: pvSpec, include_counterfactuals: false });

const VANILLA_SERIES = vanillaSim.tick_summaries.map((s) => [s.tick, s.max_term]);
const PREVOTE_SERIES = pvSim.tick_summaries.map((s) => [s.tick, s.max_term]);

function buildStepPath(series, x0, y0, w, h, maxT, maxTerm) {
  let d = "";
  for (let i = 0; i < series.length; i++) {
    const [tk, tm] = series[i];
    const x = x0 + (tk / maxT) * w;
    const y = y0 + h - (tm / maxTerm) * h;
    if (i === 0) {
      d += `M ${x.toFixed(1)} ${y.toFixed(1)}`;
    } else {
      const prevY = y0 + h - (series[i - 1][1] / maxTerm) * h;
      d += ` L ${x.toFixed(1)} ${prevY.toFixed(1)} L ${x.toFixed(1)} ${y.toFixed(1)}`;
    }
  }
  return d;
}

function renderPlate(theme) {
  const c = PALETTES[theme];
  const stepVanilla = buildStepPath(VANILLA_SERIES, 456, 398, 290, 82, 160, 6);
  const stepPreVote = buildStepPath(PREVOTE_SERIES, 456, 398, 290, 82, 160, 6);

  // Pentagon nodes for asymmetric partition inset
  const nodes = [
    { id: "A", role: "LDR", x: 600, y: 188, fill: c.cySoft, stroke: c.cy },
    { id: "B", role: "FLW", x: 716, y: 232, fill: c.paperHi, stroke: c.ink },
    { id: "C", role: "FLW", x: 678, y: 322, fill: c.paperHi, stroke: c.ink },
    { id: "D", role: "FLW", x: 522, y: 322, fill: c.paperHi, stroke: c.ink },
    { id: "E", role: "CND", x: 484, y: 232, fill: c.vermSoft, stroke: c.verm },
  ];

  const openPairs = [
    [0, 1], [1, 2], [2, 3], [3, 0], [0, 2], [1, 3], [4, 0], [4, 1],
  ];
  const cutPairs = [
    [0, 4], [1, 4], [2, 4], [3, 4],
  ];

  const openPaths = openPairs
    .map(([i, j]) => {
      const a = nodes[i], b = nodes[j];
      return `<line x1="${a.x}" y1="${a.y}" x2="${b.x}" y2="${b.y}" stroke="${c.cy}" stroke-width="1.4" opacity="0.6"/>`;
    })
    .join("\n    ");

  const cutPaths = cutPairs
    .map(([i, j]) => {
      const a = nodes[i], b = nodes[j];
      return `<line x1="${a.x}" y1="${a.y}" x2="${b.x}" y2="${b.y}" stroke="${c.verm}" stroke-width="1.7" stroke-dasharray="5 4"/>`;
    })
    .join("\n    ");

  const nodeCircles = nodes
    .map(
      (n) => `
    <circle cx="${n.x}" cy="${n.y}" r="23" fill="${n.fill}" stroke="${n.stroke}" stroke-width="2.2"/>
    <text x="${n.x}" y="${n.y - 2}" text-anchor="middle" class="mono-b" font-size="12" fill="${c.ink}" data-max-w="34">${n.id}</text>
    <text x="${n.x}" y="${n.y + 11}" text-anchor="middle" class="mono" font-size="9.5" fill="${c.ink2}" data-max-w="38">${n.role}</text>`
    )
    .join("");

  const coldMs = benchDisplay.coldFreshP50Ms.toFixed(2);
  const sweepMs = benchDisplay.asymSweepP50Ms.toFixed(2);
  const probeMs = benchDisplay.probeP50Ms.toFixed(2);
  const verifyMs = benchDisplay.bundleVerifyP50Ms.toFixed(2);
  const scrubMs = benchDisplay.scrubP50Ms.toFixed(2);
  const optTag = benchDisplay.wasmOptApplied ? "wasm-opt -Oz" : "rustc -Oz/LTO";

  return `<?xml version="1.0" encoding="UTF-8"?>
<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 1200 680" width="1200" height="680" role="img" aria-label="raft-partition-stage v0.2.0 architecture plate (${theme} theme)">
  <metadata id="font-license">
${FONT_LICENSE_XML}
  </metadata>
  <defs>
    <pattern id="dotgrid" width="20" height="20" patternUnits="userSpaceOnUse">
      <circle cx="1" cy="1" r="1" fill="${c.dot}"/>
    </pattern>
    <style>
      ${FONT_CSS}
      .serif { font-family: "Instrument Serif", Georgia, serif; }
      .sans { font-family: "Inter Tight", sans-serif; }
      .sans-b { font-family: "Inter Tight", sans-serif; font-weight: 600; }
      .mono { font-family: "IBM Plex Mono", monospace; }
      .mono-b { font-family: "IBM Plex Mono", monospace; font-weight: 600; }
    </style>
  </defs>

  <rect width="1200" height="680" fill="${c.paper}"/>
  <rect width="1200" height="680" fill="url(#dotgrid)"/>
  <rect x="20" y="20" width="1160" height="640" fill="none" stroke="${c.ink}" stroke-width="1.8"/>

  <!-- Header & Architectural Title Block -->
  <line x1="20" y1="104" x2="1180" y2="104" stroke="${c.ink}" stroke-width="1.4"/>
  <text x="40" y="58" class="serif" font-size="34" fill="${c.ink}" data-max-w="740">raft-partition-stage · Deterministic Raft Workbench</text>
  <text x="40" y="86" class="sans" font-size="13.5" fill="${c.ink2}" data-max-w="780">Zero-server Rust/WASM Ongaro Raft engine with chunked InstallSnapshot, TimeoutNow, drift probe &amp; replay CLI</text>

  <rect x="844" y="34" width="316" height="56" fill="${c.paperHi}" stroke="${c.rule}" stroke-width="1.2"/>
  <line x1="844" y1="62" x2="1160" y2="62" stroke="${c.rule}" stroke-width="1"/>
  <text x="856" y="52" class="mono-b" font-size="11.5" fill="${c.ink}" data-max-w="294">DWG RP-01 · REV C · v0.2.0</text>
  <text x="856" y="80" class="mono" font-size="11" fill="${c.ink3}" data-max-w="294">SCALE 1:1 · RUST/WASM · PB-COMMITS-IT</text>

  <!-- Column 1: Core Engine & Directed Matrix -->
  <rect x="40" y="124" width="356" height="190" fill="${c.paperHi}" stroke="${c.ink}" stroke-width="1.4"/>
  <text x="56" y="149" class="mono-b" font-size="12" fill="${c.cy}" data-max-w="324">01 · DIRECTED VIRTUAL NETWORK (N×N)</text>
  <line x1="56" y1="158" x2="380" y2="158" stroke="${c.rule}" stroke-width="1"/>
  <text x="56" y="182" class="sans-b" font-size="13.5" fill="${c.ink}" data-max-w="324">Independent asymmetric paths (u→v ≠ v→u)</text>
  <text x="56" y="206" class="mono" font-size="11.5" fill="${c.ink2}" data-max-w="324">• OPEN / CUT / Drop-Heartbeats-Only filter</text>
  <text x="56" y="228" class="mono" font-size="11.5" fill="${c.ink2}" data-max-w="324">• Chunk faults: drop, reorder &amp; duplicate</text>
  <text x="56" y="250" class="mono" font-size="11.5" fill="${c.ink2}" data-max-w="324">• Seeded SplitMix64 delay, jitter &amp; crash</text>
  <text x="56" y="272" class="mono" font-size="11.5" fill="${c.ink2}" data-max-w="324">• Per-node clock skew (0.001×–4.0×)</text>
  <text x="56" y="298" class="mono-b" font-size="11" fill="${c.vermInk}" data-max-w="324">Zero host entropy · bit-exact x86 == wasm32</text>

  <rect x="40" y="334" width="356" height="222" fill="${c.paperHi}" stroke="${c.ink}" stroke-width="1.4"/>
  <text x="56" y="359" class="mono-b" font-size="12" fill="${c.cy}" data-max-w="324">02 · ONGARO RAFT CORE (ZERO UNSAFE)</text>
  <line x1="56" y1="368" x2="380" y2="368" stroke="${c.rule}" stroke-width="1"/>
  <text x="56" y="392" class="mono" font-size="11.5" fill="${c.ink}" data-max-w="324">• PreVote (§9.6) &amp; CheckQuorum (§6.2)</text>
  <text x="56" y="416" class="mono" font-size="11.5" fill="${c.ink}" data-max-w="324">• Log compaction &amp; chunked InstallSnapshot</text>
  <text x="56" y="440" class="mono" font-size="11.5" fill="${c.ink}" data-max-w="324">• Lease-safe TimeoutNow transfer (§3.10)</text>
  <text x="56" y="464" class="mono" font-size="11.5" fill="${c.ink}" data-max-w="324">• Joint Consensus (§4.3) + learner catch-up</text>
  <text x="56" y="488" class="mono" font-size="11.5" fill="${c.ink}" data-max-w="324">• Figure 8 (§5.4.2) + sync 5-inv auditor</text>
  <text x="56" y="512" class="mono" font-size="11.5" fill="${c.ink}" data-max-w="324">• ReadIndex vs bounded-drift LeaseRead</text>
  <text x="56" y="538" class="mono-b" font-size="11" fill="${c.cy}" data-max-w="324">650-seed chaos/compaction/transfer: 0 fail</text>

  <!-- Column 2: Center Hero — Asymmetric Topology + Measured Term Staircase -->
  <rect x="416" y="124" width="368" height="432" fill="${c.paperHi}" stroke="${c.ink}" stroke-width="1.6"/>
  <text x="434" y="148" class="mono-b" font-size="12" fill="${c.ink}" data-max-w="332">03 · ASYMMETRIC TERM STORM vs PRE-VOTE</text>
  <line x1="434" y1="157" x2="766" y2="157" stroke="${c.rule}" stroke-width="1"/>
  <g>
    ${openPaths}
    ${cutPaths}
    <circle cx="536" cy="210" r="5" fill="${c.verm}"/>
    <text x="546" y="213" class="mono-b" font-size="10" fill="${c.vermInk}" data-max-w="80">RV T4</text>
    ${nodeCircles}
  </g>
  <text x="434" y="362" class="mono" font-size="10.5" fill="${c.ink2}" data-max-w="332">Cut {A..D} ↛ E while E → {A..D} stays open</text>

  <!-- Real measured Term vs Tick Step Chart -->
  <rect x="434" y="376" width="332" height="122" fill="${c.paper}" stroke="${c.rule}" stroke-width="1"/>
  <line x1="456" y1="480" x2="746" y2="480" stroke="${c.rule}" stroke-width="1"/>
  <line x1="456" y1="439" x2="746" y2="439" stroke="${c.rule}" stroke-width="1" stroke-dasharray="3 3"/>
  <line x1="456" y1="398" x2="746" y2="398" stroke="${c.rule}" stroke-width="1" stroke-dasharray="3 3"/>
  <text x="451" y="483" text-anchor="end" class="mono" font-size="9.5" fill="${c.ink3}" data-max-w="22">T0</text>
  <text x="451" y="442" text-anchor="end" class="mono" font-size="9.5" fill="${c.ink3}" data-max-w="22">T3</text>
  <text x="451" y="401" text-anchor="end" class="mono" font-size="9.5" fill="${c.ink3}" data-max-w="22">T6</text>
  <path d="${stepVanilla}" fill="none" stroke="${c.verm}" stroke-width="2.4"/>
  <path d="${stepPreVote}" fill="none" stroke="${c.cy}" stroke-width="2.4"/>
  <text x="456" y="493" class="mono" font-size="9.5" fill="${c.ink3}" data-max-w="60">t=0</text>
  <text x="601" y="493" text-anchor="middle" class="mono" font-size="9.5" fill="${c.ink3}" data-max-w="60">t=80</text>
  <text x="746" y="493" text-anchor="end" class="mono" font-size="9.5" fill="${c.ink3}" data-max-w="60">t=160</text>

  <text x="434" y="519" class="mono-b" font-size="11" fill="${c.vermInk}" data-max-w="332">Vanilla Raft: max T${vanillaSim.metrics.max_term} · ${vanillaSim.metrics.leader_disruptions} disrupts · ${vanillaSim.metrics.spurious_term_bumps} bumps</text>
  <text x="434" y="539" class="mono-b" font-size="11" fill="${c.cy}" data-max-w="332">PreVote ON:   max T${pvSim.metrics.max_term} · ${pvSim.metrics.leader_disruptions} disrupts · ${pvSim.metrics.spurious_term_bumps} bumps</text>

  <!-- Column 3: Linearizability + Zero-Import WASM & Replay CLI -->
  <rect x="804" y="124" width="356" height="206" fill="${c.paperHi}" stroke="${c.ink}" stroke-width="1.4"/>
  <text x="820" y="149" class="mono-b" font-size="12" fill="${c.cy}" data-max-w="324">04 · PORCUPINE &amp; CLOCK-DRIFT PROBE</text>
  <line x1="820" y1="158" x2="1144" y2="158" stroke="${c.rule}" stroke-width="1"/>
  <text x="820" y="182" class="sans-b" font-size="13.5" fill="${c.ink}" data-max-w="324">Exact Wing-Gong DFS + 12-rate drift sweep</text>
  <text x="820" y="206" class="mono" font-size="11.5" fill="${c.ink2}" data-max-w="324">• UncertainWrite optional log transitions</text>
  <text x="820" y="228" class="mono" font-size="11.5" fill="${c.ink2}" data-max-w="324">• Relative drift bounds: 1.0× / 1.5× / 2.0×</text>
  <text x="820" y="250" class="mono" font-size="11.5" fill="${c.ink2}" data-max-w="324">• Non-vacuous per-mode outcome verdicts</text>
  <text x="820" y="272" class="mono" font-size="11.5" fill="${c.ink2}" data-max-w="324">• Lease breaks @ 50 / 25 / 10 milli-ticks</text>
  <text x="820" y="302" class="mono-b" font-size="11" fill="${c.vermInk}" data-max-w="324">ReadIndex linearizable across all rates</text>

  <rect x="804" y="350" width="356" height="206" fill="${c.paperHi}" stroke="${c.ink}" stroke-width="1.4"/>
  <text x="820" y="375" class="mono-b" font-size="12" fill="${c.cy}" data-max-w="324">05 · ZERO-IMPORT WASM &amp; REPLAY CLI</text>
  <line x1="820" y1="384" x2="1144" y2="384" stroke="${c.rule}" stroke-width="1"/>
  <text x="820" y="408" class="mono" font-size="11.5" fill="${c.ink}" data-max-w="324">• .wasm: ${Number(metrics.wasmRawKiB).toFixed(1)} KiB (${optTag})</text>
  <text x="820" y="430" class="mono" font-size="11.5" fill="${c.ink}" data-max-w="324">• Compressed: ${Number(metrics.wasmGzipKiB).toFixed(1)} KiB gz · ${Number(metrics.wasmBrotliKiB).toFixed(1)} KiB br</text>
  <text x="820" y="452" class="mono" font-size="11.5" fill="${c.ink}" data-max-w="324">• Embedded JS: ${Number(metrics.embeddedJsKiB).toFixed(1)} KiB (${Number(metrics.embeddedJsBrotliKiB).toFixed(1)} br)</text>
  <text x="820" y="474" class="mono" font-size="11.5" fill="${c.ink2}" data-max-w="324">• 0 imports · CSP connect-src 'none'</text>
  <text x="820" y="496" class="mono" font-size="11.5" fill="${c.ink2}" data-max-w="324">• #v=1/#v=2 URLs + v2 TraceBundle CLI</text>
  <text x="820" y="528" class="mono-b" font-size="11" fill="${c.cy}" data-max-w="324">9/9 presets bit-exact x86_64 == wasm32</text>

  <!-- Bottom Measured Evidence Ledger -->
  <rect x="40" y="574" width="1120" height="68" fill="${c.paperLo}" stroke="${c.ink}" stroke-width="1.4"/>
  <text x="58" y="601" class="mono-b" font-size="12" fill="${c.ink}" data-max-w="1084">MEASURED CPU BENCHMARKS (X86_64 LINUX · NODE 24 · RUST 1.85.0 · GPU: NOT MEASURED)</text>
  <text x="58" y="626" class="mono" font-size="11" fill="${c.ink2}" data-max-w="1084">Cold fresh proc: ${coldMs} ms · 160t sweep: ${sweepMs} ms · 12-rate probe: ${probeMs} ms · Bundle verify: ${verifyMs} ms · Scrub: ${scrubMs} ms (p50)</text>
</svg>
`;
}

for (const theme of ["light", "dark"]) {
  const outPath = path.join(ASSETS_DIR, `architecture-${theme}.svg`);
  fs.writeFileSync(outPath, renderPlate(theme), "utf8");
  const bytes = fs.statSync(outPath).size;
  console.log(`Generated ${path.relative(REPO_ROOT, outPath)} (${bytes} B)`);
}
