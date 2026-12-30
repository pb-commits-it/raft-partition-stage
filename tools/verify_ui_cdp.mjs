import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { launchHeadlessChrome, startStaticServer } from "./cdp_helper.mjs";

const args = process.argv.slice(2);
let DIST_DIR = path.resolve("web/dist");
let SHOTS_DIR = null;
for (let i = 0; i < args.length; i++) {
  if (args[i] === "--shots-dir" && args[i + 1]) SHOTS_DIR = path.resolve(args[++i]);
  else if (!args[i].startsWith("--")) DIST_DIR = path.resolve(args[i]);
}

const REPO_ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const AXE_PATH = path.join(REPO_ROOT, "web", "node_modules", "axe-core", "axe.min.js");
const PLATE_LIGHT = path.join(REPO_ROOT, "assets", "architecture-light.svg");
const PLATE_DARK = path.join(REPO_ROOT, "assets", "architecture-dark.svg");
const NOTICES_PATH = path.join(REPO_ROOT, "THIRD_PARTY_NOTICES.md");

assert.ok(fs.existsSync(path.join(DIST_DIR, "index.html")), `Missing web/dist at ${DIST_DIR}`);
assert.ok(fs.existsSync(AXE_PATH), `Missing local axe-core at ${AXE_PATH}`);
assert.ok(fs.existsSync(PLATE_LIGHT), `Missing light architecture SVG plate at ${PLATE_LIGHT}`);
assert.ok(fs.existsSync(PLATE_DARK), `Missing dark architecture SVG plate at ${PLATE_DARK}`);
assert.ok(fs.existsSync(NOTICES_PATH), `Missing third-party notices at ${NOTICES_PATH}`);

for (const plate of [PLATE_LIGHT, PLATE_DARK]) {
  const txt = fs.readFileSync(plate, "utf8");
  assert.ok(txt.includes("data:font/woff2;base64,"), `SVG plate must embed bundled WOFF2 fonts: ${plate}`);
  assert.ok(
    txt.includes('<metadata id="font-license">') && txt.includes("SIL OPEN FONT LICENSE"),
    `SVG plate must embed XML-safe SIL OFL 1.1 <metadata id="font-license">: ${plate}`
  );
}

const axeSrc = fs.readFileSync(AXE_PATH, "utf8");
if (SHOTS_DIR) fs.mkdirSync(SHOTS_DIR, { recursive: true });

const { server, baseUrl } = await startStaticServer(DIST_DIR, {
  "/plate-light.svg": PLATE_LIGHT,
  "/plate-dark.svg": PLATE_DARK,
});
const { page, evalJson, close } = await launchHeadlessChrome();

await page.send("Page.enable");
await page.send("Runtime.enable");
await page.send("Network.enable");

let consoleErrors = [];
let extReqs = [];
let fetchReqs = [];
page.on("Runtime.consoleAPICalled", (p) => {
  if (p.type === "error") consoleErrors.push(p);
});
page.on("Runtime.exceptionThrown", (p) => consoleErrors.push(p));
page.on("Network.requestWillBeSent", (p) => {
  const u = p.request.url;
  if (!u.startsWith(baseUrl) && !u.startsWith("data:") && !u.startsWith("blob:") && u !== "about:blank") {
    extReqs.push(u);
  }
  if (p.type === "Fetch" || p.type === "XHR") fetchReqs.push(u);
});

const VIEWPORTS = [
  [1024, 768],
  [1170, 800],
  [1280, 720],
  [1440, 900],
  [1920, 1080],
  [390, 844],
];
const THEMES = ["light", "dark"];
const TABS = ["tab-lin", "tab-logs", "tab-rpcs", "tab-probe", "tab-method"];

try {
  const uiStates = [];
  for (const [w, h] of VIEWPORTS) {
    for (const theme of THEMES) {
      consoleErrors = [];
      extReqs = [];
      fetchReqs = [];
      await page.send("Emulation.setDeviceMetricsOverride", {
        width: w,
        height: h,
        deviceScaleFactor: 2,
        mobile: w <= 480,
      });
      await page.send("Page.navigate", { url: `${baseUrl}/?theme=${theme}&still=1` });
      await evalJson(`new Promise((resolve, reject) => {
        const end = Date.now() + 10000;
        const poll = () => {
          if (document.body?.dataset?.wasmReady === "1") return resolve(true);
          if (Date.now() > end) return reject(new Error("WASM ready timeout"));
          setTimeout(poll, 25);
        };
        poll();
      })`);
      await evalJson("document.fonts.ready");
      await new Promise((r) => setTimeout(r, 80));

      await evalJson(`(() => { ${axeSrc}; return true; })()`);

      let baseMetrics = null;
      const tabSummaries = [];

      for (const tabId of TABS) {
        await evalJson(`document.getElementById(${JSON.stringify(tabId)}).click(); true`);
        const metrics = await evalJson(`(() => {
          const controls = Array.from(document.querySelectorAll("button, a[href], select, input, textarea, [role='tab']"))
            .filter((el) => {
              if (el.classList.contains("skip")) return false;
              const r = el.getBoundingClientRect();
              const cs = getComputedStyle(el);
              return r.width > 0 && r.height > 0 && cs.visibility !== "hidden" && cs.display !== "none";
            });
          const undersized = controls
            .map((el) => {
              const r = el.getBoundingClientRect();
              return { tag: el.tagName, id: el.id || el.className, w: Math.round(r.width), h: Math.round(r.height) };
            })
            .filter((c) => c.h < 44 || c.w < 44);
          const clipped = controls
            .map((el) => {
              const scrollWrap = el.closest(".table-wrap");
              const r = scrollWrap ? scrollWrap.getBoundingClientRect() : el.getBoundingClientRect();
              return { tag: el.tagName, id: el.id || el.className, right: Math.round(r.right), vw: window.innerWidth };
            })
            .filter((c) => c.right > c.vw + 1);
          const loadedFamilies = Array.from(new Set(
            Array.from(document.fonts)
              .filter((f) => f.status === "loaded")
              .map((f) => f.family.replace(/^["']|["']$/g, ""))
          )).sort();
          const heroRect = document.getElementById("hero-plate").getBoundingClientRect();
          const topoRect = document.getElementById("topo-svg").getBoundingClientRect();
          const stripPill = document.querySelector("#node-strip .ns-pill");
          const nodeStripFontPx = stripPill ? parseFloat(getComputedStyle(stripPill).fontSize) : 0;
          const brandRect = document.querySelector(".topbar .brand").getBoundingClientRect();
          const navRect = document.querySelector(".topbar .nav").getBoundingClientRect();
          return {
            overflowPx: Math.max(0, document.documentElement.scrollWidth - window.innerWidth),
            topbarGapPx: Math.round(navRect.left - brandRect.right),
            heroTop: Math.round(heroRect.top),
            heroBottom: Math.round(heroRect.bottom),
            topoBottom: Math.round(topoRect.bottom),
            nodeStripFontPx,
            fontsLoaded: Array.from(document.fonts).filter((f) => f.status === "loaded").length,
            loadedFamilies,
            undersized,
            clipped,
          };
        })()`);

        const axe = await evalJson(`axe.run(document).then((r) => ({
          violations: r.violations.map((v) => ({ id: v.id, impact: v.impact, nodes: v.nodes.length, help: v.help }))
        }))`);

        assert.equal(metrics.overflowPx, 0, `${w}x${h} ${theme} ${tabId}: overflowPx=${metrics.overflowPx}`);
        assert.ok(metrics.topbarGapPx >= 4, `${w}x${h} ${theme} ${tabId}: topbar gap=${metrics.topbarGapPx}px`);
        assert.equal(consoleErrors.length, 0, `${w}x${h} ${theme} ${tabId}: consoleErrors=${JSON.stringify(consoleErrors)}`);
        assert.equal(extReqs.length, 0, `${w}x${h} ${theme} ${tabId}: extReqs=${JSON.stringify(extReqs)}`);
        assert.equal(fetchReqs.length, 0, `${w}x${h} ${theme} ${tabId}: fetchReqs=${JSON.stringify(fetchReqs)}`);
        assert.equal(axe.violations.length, 0, `${w}x${h} ${theme} ${tabId}: axe=${JSON.stringify(axe.violations)}`);
        assert.equal(metrics.undersized.length, 0, `${w}x${h} ${theme} ${tabId}: <44px=${JSON.stringify(metrics.undersized)}`);
        assert.equal(metrics.clipped.length, 0, `${w}x${h} ${theme} ${tabId}: clipped=${JSON.stringify(metrics.clipped)}`);
        assert.ok(metrics.nodeStripFontPx >= 12, `${w}x${h} ${theme} ${tabId}: nodeStripFontPx=${metrics.nodeStripFontPx} < 12`);
        for (const fam of ["IBM Plex Mono", "Instrument Serif", "Inter Tight"]) {
          assert.ok(
            metrics.loadedFamilies.includes(fam),
            `${w}x${h} ${theme} ${tabId}: missing font ${fam}`
          );
        }

        if (tabId === "tab-lin") {
          baseMetrics = metrics;
          if (w === 1440 && h === 900) {
            assert.ok(metrics.heroBottom <= 900, `1440x900 ${theme}: heroBottom=${metrics.heroBottom} > 900`);
          }
          if (w === 390 && h === 844) {
            assert.ok(metrics.topoBottom <= 920, `390x844 ${theme}: topoBottom=${metrics.topoBottom}`);
          }
          if (SHOTS_DIR) {
            const shot = await page.send("Page.captureScreenshot", { format: "png" });
            fs.writeFileSync(path.join(SHOTS_DIR, `app-${theme}-${w}x${h}.png`), Buffer.from(shot.data, "base64"));
          }
        }
        tabSummaries.push({ tabId, overflowPx: metrics.overflowPx, axe: axe.violations.length });
      }

      uiStates.push({ width: w, height: h, theme, ...baseMetrics, tabsAudited: tabSummaries.length, tabSummaries });
    }
  }

  // Verify both embedded-WOFF2 SVG plates for >= 8% text headroom via getComputedTextLength()
  const plateChecks = [];
  for (const [name, route] of [["light", "/plate-light.svg"], ["dark", "/plate-dark.svg"]]) {
    await page.send("Emulation.setDeviceMetricsOverride", {
      width: 1200,
      height: 680,
      deviceScaleFactor: 2,
      mobile: false,
    });
    await page.send("Page.navigate", { url: `${baseUrl}${route}` });
    await evalJson("document.fonts.ready");
    await new Promise((r) => setTimeout(r, 120));

    const svgStats = await evalJson(`(() => {
      const parserErrors = document.querySelectorAll("parsererror").length;
      const metaEl = document.querySelector("metadata#font-license");
      const metaText = metaEl ? (metaEl.textContent || "") : "";
      const texts = Array.from(document.querySelectorAll("text[data-max-w]"));
      const tight = [];
      let minHeadroom = 1.0;
      for (const t of texts) {
        const maxW = Number(t.getAttribute("data-max-w"));
        const len = t.getComputedTextLength();
        const hr = (maxW - len) / maxW;
        if (hr < minHeadroom) minHeadroom = hr;
        if (hr < 0.08) {
          tight.push({ text: t.textContent, len: Number(len.toFixed(1)), maxW, hr: Number(hr.toFixed(3)) });
        }
      }
      return {
        parserErrors,
        hasFontLicenseMeta: metaText.includes("SIL OPEN FONT LICENSE"),
        totalBounded: texts.length,
        minHeadroom: Number(minHeadroom.toFixed(3)),
        tight,
      };
    })()`);

    assert.equal(svgStats.parserErrors, 0, `${name} plate: XML parse errors detected`);
    assert.equal(svgStats.hasFontLicenseMeta, true, `${name} plate: missing SIL OFL 1.1 <metadata id="font-license"> in DOM`);
    assert.ok(svgStats.totalBounded >= 20, `${name} plate: expected >= 20 bounded texts, got ${svgStats.totalBounded}`);
    assert.equal(
      svgStats.tight.length,
      0,
      `${name} plate has text with < 8% headroom: ${JSON.stringify(svgStats.tight)}`
    );

    if (SHOTS_DIR) {
      const shot = await page.send("Page.captureScreenshot", { format: "png" });
      fs.writeFileSync(path.join(SHOTS_DIR, `plate-${name}.png`), Buffer.from(shot.data, "base64"));
    }
    plateChecks.push({ plate: name, ...svgStats });
  }

  console.log(
    JSON.stringify(
      {
        status: "PASS",
        uiStatesCount: uiStates.length,
        totalTabViewsAudited: uiStates.reduce((acc, s) => acc + s.tabsAudited, 0),
        plateChecks,
        uiStates,
      },
      null,
      2
    )
  );
} finally {
  await close();
  server.close();
}
