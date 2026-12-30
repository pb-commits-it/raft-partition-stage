import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { launchHeadlessChrome, startStaticServer } from "./cdp_helper.mjs";

const REPO_ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const DIST_DIR = path.resolve(process.argv[2] || path.join(REPO_ROOT, "web", "dist"));
const AXE_PATH = path.join(REPO_ROOT, "web", "node_modules", "axe-core", "axe.min.js");

assert.ok(fs.existsSync(path.join(DIST_DIR, "index.html")), `Missing web/dist at ${DIST_DIR}`);
assert.ok(fs.existsSync(path.join(DIST_DIR, "bundle-metrics.json")), "Missing bundle-metrics.json");
assert.ok(fs.existsSync(AXE_PATH), `Missing local axe-core at ${AXE_PATH}`);

const axeSrc = fs.readFileSync(AXE_PATH, "utf8");
const { server, baseUrl } = await startStaticServer(DIST_DIR);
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

async function waitReady() {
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
}

try {
  // 1. Verify baseline desktop (1440x900) and mobile (390x844) in both themes: CSP, fonts, axe=0, >=44px, 0px overflow
  for (const [w, h] of [[1440, 900], [390, 844]]) {
    for (const theme of ["light", "dark"]) {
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
      await waitReady();
      await new Promise((r) => setTimeout(r, 80));

      const m = await evalJson(`(() => {
        const controls = Array.from(document.querySelectorAll("button, a[href], select, input, [role='tab']"))
          .filter((el) => {
            if (el.classList.contains("skip")) return false;
            const r = el.getBoundingClientRect();
            const cs = getComputedStyle(el);
            return r.width > 0 && r.height > 0 && cs.display !== "none" && cs.visibility !== "hidden";
          });
        const undersized = controls.map((el) => {
          const r = el.getBoundingClientRect();
          return { id: el.id || el.className, w: Math.round(r.width), h: Math.round(r.height) };
        }).filter((c) => c.w < 44 || c.h < 44);
        const clipped = controls.map((el) => {
          const r = el.getBoundingClientRect();
          return { id: el.id || el.className, right: Math.round(r.right), vw: window.innerWidth };
        }).filter((c) => c.right > c.vw + 1);
        const loadedFamilies = Array.from(new Set(
          Array.from(document.fonts).filter((f) => f.status === "loaded").map((f) => f.family.replace(/^["']|["']$/g, ""))
        )).sort();
        const heroBottom = Math.round(document.getElementById("hero-plate").getBoundingClientRect().bottom);
        const nodeStripCount = document.querySelectorAll("#node-strip .ns-pill").length;
        const nodeStripFontPx = parseFloat(getComputedStyle(document.querySelector("#node-strip .ns-pill")).fontSize);
        const cardNames = Array.from(document.querySelectorAll(".verdict-card .v-name")).map((n) => n.textContent.trim());
        const statusText = document.getElementById("status-pill").textContent.trim();
        const runText = document.getElementById("spark-stat").textContent.trim();
        return {
          overflowPx: Math.max(0, document.documentElement.scrollWidth - window.innerWidth),
          heroBottom,
          loadedFamilies,
          undersized,
          clipped,
          nodeStripCount,
          nodeStripFontPx,
          cardNames,
          statusText,
          runText,
        };
      })()`);

      await evalJson(`(() => { ${axeSrc}; return true; })()`);
      const axe = await evalJson(`axe.run(document).then((r) => ({
        violations: r.violations.map((v) => ({ id: v.id, impact: v.impact, nodes: v.nodes.length, help: v.help }))
      }))`);

      assert.equal(m.overflowPx, 0, `${w}x${h} ${theme}: overflow=${m.overflowPx}`);
      assert.equal(consoleErrors.length, 0, `${w}x${h} ${theme}: consoleErrors=${JSON.stringify(consoleErrors)}`);
      assert.equal(extReqs.length, 0, `${w}x${h} ${theme}: extReqs=${JSON.stringify(extReqs)}`);
      assert.equal(fetchReqs.length, 0, `${w}x${h} ${theme}: fetchReqs=${JSON.stringify(fetchReqs)}`);
      assert.equal(axe.violations.length, 0, `${w}x${h} ${theme}: axe=${JSON.stringify(axe.violations)}`);
      assert.equal(m.undersized.length, 0, `${w}x${h} ${theme}: <44px=${JSON.stringify(m.undersized)}`);
      assert.equal(m.clipped.length, 0, `${w}x${h} ${theme}: clipped=${JSON.stringify(m.clipped)}`);
      for (const fam of ["IBM Plex Mono", "Instrument Serif", "Inter Tight"]) {
        assert.ok(m.loadedFamilies.includes(fam), `missing font ${fam}`);
      }
      if (w === 1440 && h === 900) {
        assert.ok(m.heroBottom <= 900, `1440x900 ${theme}: heroBottom=${m.heroBottom} > 900`);
      }
      assert.equal(m.nodeStripCount, 5, "Expected 5-node compact strip under SVG");
      assert.ok(m.nodeStripFontPx >= 12, `Node strip font ${m.nodeStripFontPx}px < 12px`);
      assert.deepEqual(m.cardNames, [
        "Vanilla Raft",
        "PreVote + CheckQuorum Lease",
        "PreVote + ReadIndex",
      ]);
      // Tick consistency: status pill cites Tick 63; sparkline stat cites Run max T6 by t=160
      assert.ok(m.statusText.includes("TICK 63"), `status pill must name active tick: ${m.statusText}`);
      assert.ok(m.runText.includes("Run max T6"), `run summary must label run max explicitly: ${m.runText}`);
    }
  }

  // 2. Interactive DOM verification at 1440x900 light: toggle PreVote, click matrix cell + verify aria-live announcement + URL hash
  await page.send("Emulation.setDeviceMetricsOverride", { width: 1440, height: 900, deviceScaleFactor: 2, mobile: false });
  await page.send("Page.navigate", { url: `${baseUrl}/?theme=light&still=1` });
  await waitReady();

  // Toggle PreVote ON
  const afterPv = await evalJson(`(() => {
    document.getElementById("toggle-prevote").click();
    return {
      pressed: document.getElementById("toggle-prevote").getAttribute("aria-pressed"),
      status: document.getElementById("status-pill").textContent.trim(),
      run: document.getElementById("spark-stat").textContent.trim(),
      hash: window.location.hash,
    };
  })()`);
  assert.equal(afterPv.pressed, "true");
  assert.ok(afterPv.run.includes("Run max T1"), `PreVote ON should flatten run max to T1, got: ${afterPv.run}`);
  assert.ok(afterPv.hash.startsWith("#v=1&"), `Expected #v=1 hash update, got: ${afterPv.hash}`);

  // Click matrix cell A->E (currently CUT) -> cycles to NO-HB and announces to screen readers
  const afterCell = await evalJson(`(async () => {
    const cell = document.querySelector("#matrix-grid button[data-from='0'][data-to='4']");
    const before = cell.dataset.state;
    cell.click();
    await new Promise((r) => setTimeout(r, 40));
    const after = document.querySelector("#matrix-grid button[data-from='0'][data-to='4']").dataset.state;
    const live = document.getElementById("sr-announcer").textContent.trim();
    return { before, after, live };
  })()`);
  assert.equal(afterCell.before, "cut");
  assert.equal(afterCell.after, "nohb");
  assert.ok(afterCell.live.includes("A") && afterCell.live.includes("E"), `Expected aria-live announcement, got: ${afterCell.live}`);

  // Keyboard arrow navigation inside matrix
  const afterKey = await evalJson(`(() => {
    const c = document.querySelector("#matrix-grid button[data-from='0'][data-to='1']");
    c.focus();
    c.dispatchEvent(new KeyboardEvent("keydown", { key: "ArrowRight", bubbles: true }));
    const active = document.activeElement;
    return { from: active?.dataset?.from, to: active?.dataset?.to };
  })()`);
  assert.equal(afterKey.from, "0");
  assert.equal(afterKey.to, "2");

  console.log("test_wasm_dom.mjs: PASS (4/4 viewports axe=0, 0px overflow, >=44px, PreVote, matrix cycle + aria-live + keyboard nav, #v=1 hash)");
} finally {
  await close();
  server.close();
}
