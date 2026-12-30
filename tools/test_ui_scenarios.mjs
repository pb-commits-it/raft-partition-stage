import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { launchHeadlessChrome, startStaticServer } from "./cdp_helper.mjs";

const REPO_ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const DIST_DIR = path.resolve(process.argv[2] || path.join(REPO_ROOT, "web", "dist"));
const AXE_PATH = path.join(REPO_ROOT, "web", "node_modules", "axe-core", "axe.min.js");

const axeSrc = fs.readFileSync(AXE_PATH, "utf8");
const { server, baseUrl } = await startStaticServer(DIST_DIR);
const { page, evalJson, close } = await launchHeadlessChrome();

await page.send("Page.enable");
await page.send("Runtime.enable");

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
  await page.send("Emulation.setDeviceMetricsOverride", {
    width: 1440,
    height: 900,
    deviceScaleFactor: 2,
    mobile: false,
  });
  await page.send("Page.navigate", { url: `${baseUrl}/?theme=light&still=1` });
  await waitReady();

  // 1. Cycle through all 6 presets and verify live WASM updates & Porcupine timeline SVG
  const presetChecks = [
    ["asymmetric-prevote", "Linearizable"],
    ["asymmetric-triangle-liveness", "Linearizable"],
    ["stale-leader-read", "NonLinearizable"],
    ["lease-clock-skew", "NonLinearizable"],
    ["joint-consensus", "Linearizable"],
    ["figure8-commit", "Linearizable"],
  ];

  for (const [presetId, expectedLin] of presetChecks) {
    const res = await evalJson(`(() => {
      const sel = document.getElementById("preset-select");
      sel.value = ${JSON.stringify(presetId)};
      sel.dispatchEvent(new Event("change"));
      const svg = document.getElementById("porcupine-svg");
      const badge = document.getElementById("lin-verdict-badge");
      return {
        hasPorcupineSvg: Boolean(svg && svg.querySelectorAll("rect, line, text").length > 0),
        linText: badge ? badge.textContent.trim() : "",
        nodeCount: document.querySelectorAll("#node-strip .ns-pill").length,
      };
    })()`);
    assert.equal(res.hasPorcupineSvg, true, `${presetId}: missing #porcupine-svg content`);
    assert.ok(
      res.linText.includes(expectedLin),
      `${presetId}: expected ${expectedLin}, got "${res.linText}"`
    );
  }

  // 2. On stale-leader-read, toggle ReadIndex -> fixes Porcupine violation live
  const afterFix = await evalJson(`(() => {
    const sel = document.getElementById("preset-select");
    sel.value = "stale-leader-read";
    sel.dispatchEvent(new Event("change"));
    const before = document.getElementById("lin-verdict-badge").textContent.trim();
    document.querySelector(".rm-segmented .seg-btn[data-rm='ReadIndex']").click();
    const after = document.getElementById("lin-verdict-badge").textContent.trim();
    return { before, after };
  })()`);
  assert.ok(afterFix.before.includes("NonLinearizable"));
  assert.ok(afterFix.after.includes("Linearizable") && !afterFix.after.includes("NonLinearizable"));

  // 3. Tab 1 live injector: inject PUT x=77 at current tick and verify client op count increases
  const afterInject = await evalJson(`(() => {
    const beforeCount = document.querySelectorAll("#porcupine-svg rect.lin-bar").length;
    document.getElementById("inj-val").value = "77";
    document.getElementById("btn-inj-put").click();
    const afterCount = document.querySelectorAll("#porcupine-svg rect.lin-bar").length;
    return { beforeCount, afterCount };
  })()`);
  assert.ok(afterInject.afterCount > afterInject.beforeCount, "PUT injector must add bar to Porcupine SVG");

  // 3b. Transactional rollback: invalid key "x y" must roll back cleanly without poisoning subsequent UI actions
  const afterBadKey = await evalJson(`(async () => {
    const beforeBars = document.querySelectorAll("#porcupine-svg rect.lin-bar").length;
    document.getElementById("inj-key").value = "x y";
    document.getElementById("inj-val").value = "99";
    document.getElementById("btn-inj-put").click();
    await new Promise((r) => setTimeout(r, 30));
    const errAnnounce = document.getElementById("sr-announcer").textContent.trim();
    const afterBadBars = document.querySelectorAll("#porcupine-svg rect.lin-bar").length;
    document.getElementById("inj-key").value = "z";
    document.getElementById("btn-inj-put").click();
    const afterGoodBars = document.querySelectorAll("#porcupine-svg rect.lin-bar").length;
    return { beforeBars, afterBadBars, afterGoodBars, errAnnounce };
  })()`);
  assert.equal(afterBadKey.afterBadBars, afterBadKey.beforeBars, "invalid key must not append op");
  assert.ok(afterBadKey.errAnnounce.includes("Invalid key"), `expected aria-live validation error: ${afterBadKey.errAnnounce}`);
  assert.ok(afterBadKey.afterGoodBars > afterBadKey.beforeBars, "valid op after rejected op must succeed");

  // 3c. WAI-ARIA tablist keyboard ArrowRight / End / Home navigation
  const tabKeyNav = await evalJson(`(() => {
    const t1 = document.getElementById("tab-lin");
    t1.focus();
    t1.dispatchEvent(new KeyboardEvent("keydown", { key: "ArrowRight", bubbles: true }));
    const afterRight = document.activeElement?.id;
    document.activeElement.dispatchEvent(new KeyboardEvent("keydown", { key: "End", bubbles: true }));
    const afterEnd = document.activeElement?.id;
    document.activeElement.dispatchEvent(new KeyboardEvent("keydown", { key: "Home", bubbles: true }));
    const afterHome = document.activeElement?.id;
    return { afterRight, afterEnd, afterHome };
  })()`);
  assert.equal(tabKeyNav.afterRight, "tab-logs");
  assert.equal(tabKeyNav.afterEnd, "tab-method");
  assert.equal(tabKeyNav.afterHome, "tab-lin");

  // 4. Tab 2: Logs & Joint Quorum drawer on joint-consensus preset
  const tab2 = await evalJson(`(() => {
    const sel = document.getElementById("preset-select");
    sel.value = "joint-consensus";
    sel.dispatchEvent(new Event("change"));
    document.getElementById("tab-logs").click();
    return {
      logRows: document.querySelectorAll("#logs-matrix .log-node-row").length,
      quorumText: document.getElementById("joint-quorum-box")?.textContent?.trim() || "",
    };
  })()`);
  assert.equal(tab2.logRows, 5, "Expected 5 node log strips in Tab 2");
  assert.ok(tab2.quorumText.includes("C_old") && tab2.quorumText.includes("C_new"), `Expected joint quorum display: ${tab2.quorumText}`);

  // 5. Tab 3: RPC Packet Trace & 1-click Drop Packet button
  const tab3 = await evalJson(`(() => {
    document.getElementById("tab-rpcs").click();
    const dropBtn = document.querySelector("#rpc-table button.btn-drop-rpc");
    if (!dropBtn) return { hasBtn: false };
    const id = dropBtn.dataset.msgId;
    dropBtn.click();
    const droppedText = document.getElementById("rpc-summary-bar")?.textContent || "";
    return { hasBtn: true, id, droppedText };
  })()`);
  assert.equal(tab3.hasBtn, true, "Expected at least one droppable RPC button in Tab 3");
  assert.ok(tab3.droppedText.includes("User dropped: 1"), `Expected user-dropped count >= 1, got: ${tab3.droppedText}`);

  // 6. Tab 4: 5-Invariant Audit Ledger, Seed URL reload round-trip, & bundle telemetry
  const tab4 = await evalJson(`(() => {
    document.getElementById("tab-method").click();
    return {
      invRows: document.querySelectorAll("#invariants-table tbody tr").length,
      seedUrl: document.getElementById("seed-url-box")?.textContent?.trim() || "",
      telText: document.getElementById("telemetry-table")?.textContent || "",
      sha: document.getElementById("trace-sha-val")?.textContent?.trim() || "",
    };
  })()`);
  assert.equal(tab4.invRows, 5, "Expected 5 Ongaro safety invariants in Tab 4");
  assert.ok(tab4.seedUrl.includes("#v=1&"), `Expected #v=1 seed URL, got: ${tab4.seedUrl}`);
  assert.ok(tab4.telText.includes("gzip") && tab4.telText.includes("brotli"), "Expected raw/embedded/gzip/brotli telemetry");
  assert.equal(tab4.sha.length, 64, "Expected 64-hex SHA-256 trace digest");

  // Reload the exact #v=1 URL hash in a fresh navigation and verify bit-identical SHA-256!
  const hashPart = tab4.seedUrl.slice(tab4.seedUrl.indexOf("#"));
  await page.send("Page.navigate", { url: `${baseUrl}/?theme=dark&still=1${hashPart}` });
  await waitReady();
  const reloaded = await evalJson(`(() => {
    document.getElementById("tab-method").click();
    return {
      sha: document.getElementById("trace-sha-val")?.textContent?.trim() || "",
      overflowPx: Math.max(0, document.documentElement.scrollWidth - window.innerWidth),
    };
  })()`);
  assert.equal(reloaded.sha, tab4.sha, "Seed URL reload must reproduce bit-identical SHA-256 trace digest");
  assert.equal(reloaded.overflowPx, 0);

  // Run axe-core across every tab on dark theme to ensure zero regressions
  await evalJson(`(() => { ${axeSrc}; return true; })()`);
  for (const tabId of ["tab-lin", "tab-logs", "tab-rpcs", "tab-method"]) {
    await evalJson(`document.getElementById(${JSON.stringify(tabId)}).click(); true`);
    const axe = await evalJson(`axe.run(document).then((r) => r.violations.map((v) => ({ id: v.id, impact: v.impact, nodes: v.nodes.length })))`);
    assert.equal(axe.length, 0, `${tabId} dark theme axe violations: ${JSON.stringify(axe)}`);
  }

  console.log("test_ui_scenarios.mjs: PASS (6/6 presets, ReadIndex fix, PUT inject, Joint Logs, Drop RPC, #v=1 reload SHA parity, 4/4 tabs axe=0)");
} finally {
  await close();
  server.close();
}
