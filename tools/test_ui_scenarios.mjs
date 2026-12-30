import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { launchHeadlessChrome, startStaticServer } from "./cdp_helper.mjs";

const REPO_ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const DIST_DIR = path.resolve(process.argv[2] || path.join(REPO_ROOT, "web", "dist"));
const AXE_PATH = path.join(REPO_ROOT, "web", "node_modules", "axe-core", "axe.min.js");

const axeSrc = fs.readFileSync(AXE_PATH, "utf8");
const downloadDir = fs.mkdtempSync(path.join(os.tmpdir(), "rps-dl-"));
const { server, baseUrl } = await startStaticServer(DIST_DIR);
const { page, evalJson, close } = await launchHeadlessChrome();

await page.send("Page.enable");
await page.send("Runtime.enable");
await page.send("Network.enable");
await page.send("Browser.setDownloadBehavior", {
  behavior: "allow",
  downloadPath: downloadDir,
});

const consoleErrors = [];
const extReqs = [];
const fetchReqs = [];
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

async function pressEnterOn(elementId) {
  await evalJson(`(() => {
    const el = document.getElementById(${JSON.stringify(elementId)});
    if (!el) throw new Error("Missing element #" + ${JSON.stringify(elementId)});
    el.focus();
    return document.activeElement?.id === ${JSON.stringify(elementId)};
  })()`);
  await page.send("Input.dispatchKeyEvent", {
    type: "keyDown",
    key: "Enter",
    code: "Enter",
    text: "\r",
    unmodifiedText: "\r",
    windowsVirtualKeyCode: 13,
    nativeVirtualKeyCode: 13,
  });
  await page.send("Input.dispatchKeyEvent", {
    type: "keyUp",
    key: "Enter",
    code: "Enter",
    windowsVirtualKeyCode: 13,
    nativeVirtualKeyCode: 13,
  });
  await new Promise((r) => setTimeout(r, 80));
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

  // 1. Cycle through all 9 presets and verify live WASM updates & Porcupine timeline SVG
  const presetChecks = [
    ["asymmetric-prevote", "Linearizable"],
    ["asymmetric-triangle-liveness", "Linearizable"],
    ["stale-leader-read", "NonLinearizable"],
    ["lease-clock-skew", "NonLinearizable"],
    ["joint-consensus", "Linearizable"],
    ["figure8-commit", "Linearizable"],
    ["snapshot-chunk-chaos", "Linearizable"],
    ["joint-split-vote-transfer", "Linearizable"],
    ["read-drift-boundary", "NonLinearizable"],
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

  // 3. Tab 1 live injector: PUT, Snapshot, Transfer buttons present + transactional rollback on bad key
  const afterInject = await evalJson(`(() => {
    const beforeCount = document.querySelectorAll("#porcupine-svg rect.lin-bar").length;
    document.getElementById("inj-val").value = "77";
    document.getElementById("btn-inj-put").click();
    const afterCount = document.querySelectorAll("#porcupine-svg rect.lin-bar").length;
    return {
      beforeCount,
      afterCount,
      hasSnapBtn: Boolean(document.getElementById("btn-inj-snap")),
      hasTransferBtn: Boolean(document.getElementById("btn-inj-transfer")),
    };
  })()`);
  assert.ok(afterInject.afterCount > afterInject.beforeCount, "PUT injector must add bar to Porcupine SVG");
  assert.equal(afterInject.hasSnapBtn, true);
  assert.equal(afterInject.hasTransferBtn, true);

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

  // 3c. WAI-ARIA 5-tab keyboard ArrowRight / End / ArrowLeft / Home navigation
  const tabKeyNav = await evalJson(`(() => {
    const t1 = document.getElementById("tab-lin");
    t1.focus();
    t1.dispatchEvent(new KeyboardEvent("keydown", { key: "ArrowRight", bubbles: true }));
    const afterRight = document.activeElement?.id;
    document.activeElement.dispatchEvent(new KeyboardEvent("keydown", { key: "End", bubbles: true }));
    const afterEnd = document.activeElement?.id;
    document.activeElement.dispatchEvent(new KeyboardEvent("keydown", { key: "ArrowLeft", bubbles: true }));
    const afterLeft = document.activeElement?.id;
    document.activeElement.dispatchEvent(new KeyboardEvent("keydown", { key: "Home", bubbles: true }));
    const afterHome = document.activeElement?.id;
    return { afterRight, afterEnd, afterLeft, afterHome };
  })()`);
  assert.equal(tabKeyNav.afterRight, "tab-logs");
  assert.equal(tabKeyNav.afterEnd, "tab-method");
  assert.equal(tabKeyNav.afterLeft, "tab-probe");
  assert.equal(tabKeyNav.afterHome, "tab-lin");

  // 4. Tab 2: Logs & Joint Quorum drawer + Snapshot tile on snapshot-chunk-chaos
  const tab2 = await evalJson(`(() => {
    const sel = document.getElementById("preset-select");
    sel.value = "joint-consensus";
    sel.dispatchEvent(new Event("change"));
    document.getElementById("tab-logs").click();
    const jointRows = document.querySelectorAll("#logs-matrix .log-node-row").length;
    const quorumText = document.getElementById("joint-quorum-box")?.textContent?.trim() || "";

    sel.value = "snapshot-chunk-chaos";
    sel.dispatchEvent(new Event("change"));
    const slider = document.getElementById("tick-slider");
    slider.value = "150";
    slider.dispatchEvent(new Event("input"));
    const snapTiles = Array.from(document.querySelectorAll("#logs-matrix .log-tile.snapshot")).map(
      (el) => el.textContent.trim()
    );
    const stripSnap = Array.from(document.querySelectorAll("#node-strip .ns-pill"))
      .map((el) => el.textContent)
      .some((t) => t.includes("snap="));
    return { jointRows, quorumText, snapTiles, stripSnap };
  })()`);
  assert.equal(tab2.jointRows, 5, "Expected 5 node log strips in Tab 2");
  assert.ok(tab2.quorumText.includes("C_old") && tab2.quorumText.includes("C_new"));
  assert.ok(tab2.snapTiles.length >= 1, "Expected .log-tile.snapshot on snapshot-chunk-chaos");
  assert.ok(tab2.snapTiles[0].includes("SNAP ≤"), `Unexpected snapshot tile text: ${tab2.snapTiles[0]}`);
  assert.equal(tab2.stripSnap, true, "Expected compact snap=N badge in #node-strip");

  // 5. Tab 3: RPC Packet Trace, Snapshots filter with chunk fault badges, & 1-click Drop Packet
  const tab3 = await evalJson(`(() => {
    document.getElementById("tab-rpcs").click();
    document.getElementById("btn-rpc-filter-snapshots").click();
    const snapTableText = document.getElementById("rpc-table")?.textContent || "";
    const hasInstallSnap = snapTableText.includes("InstallSnapshot");
    const hasReord = snapTableText.includes("[REORD]");
    const hasDup = snapTableText.includes("[DUP]");
    const hasChunkDrop = snapTableText.includes("[CHUNK-DROP]");

    const sel = document.getElementById("preset-select");
    sel.value = "joint-consensus";
    sel.dispatchEvent(new Event("change"));
    document.getElementById("btn-rpc-filter-all").click();
    const dropBtn = document.querySelector("#rpc-table button.btn-drop-rpc");
    if (!dropBtn) return { hasInstallSnap, hasReord, hasDup, hasChunkDrop, hasBtn: false };
    dropBtn.click();
    const droppedText = document.getElementById("rpc-summary-bar")?.textContent || "";
    return { hasInstallSnap, hasReord, hasDup, hasChunkDrop, hasBtn: true, droppedText };
  })()`);
  assert.equal(tab3.hasInstallSnap, true, "Expected InstallSnapshot rows under Snapshots filter");
  assert.equal(tab3.hasReord, true, "Expected [REORD] badge in Snapshots filter");
  assert.equal(tab3.hasDup, true, "Expected [DUP] badge in Snapshots filter");
  assert.equal(tab3.hasChunkDrop, true, "Expected [CHUNK-DROP] badge in Snapshots filter");
  assert.equal(tab3.hasBtn, true, "Expected droppable RPC button in Tab 3");
  assert.ok(tab3.droppedText.includes("User dropped: 1"));

  // 6. Tab 4: Clock-Drift Probe on Preset 09 at 1.0x (50), 1.5x (25), and 2.0x (10) via keyboard activation
  await evalJson(`(() => {
    const sel = document.getElementById("preset-select");
    sel.value = "read-drift-boundary";
    sel.dispatchEvent(new Event("change"));
    document.getElementById("tab-probe").click();
    return true;
  })()`);

  for (const [bound, expectedThreshold] of [
    ["1000", "50"],
    ["1500", "25"],
    ["2000", "10"],
  ]) {
    await evalJson(`(() => {
      const bSel = document.getElementById("probe-drift-bound");
      bSel.value = ${JSON.stringify(bound)};
      bSel.dispatchEvent(new Event("change"));
      return true;
    })()`);
    await pressEnterOn("btn-run-probe");
    const probeState = await evalJson(`(() => {
      const svg = document.getElementById("drift-probe-svg");
      const badge = document.getElementById("probe-threshold-badge")?.textContent?.trim() || "";
      const live = document.getElementById("sr-announcer")?.textContent?.trim() || "";
      const imgs = document.querySelectorAll("#panel-probe img").length;
      const tbl = document.getElementById("probe-table")?.textContent || "";
      return {
        hasSvg: Boolean(svg && svg.querySelectorAll("rect").length >= 36 && svg.querySelector("line.probe-break-line")),
        badge,
        live,
        imgs,
        hasNotLeader: tbl.includes("RejectedNotLeader"),
        hasLeaseAbort: tbl.includes("AbortedLeaseExpired"),
        hasStale: tbl.includes("ServedStale"),
      };
    })()`);
    assert.equal(probeState.hasSvg, true, `bound=${bound}: missing inline #drift-probe-svg content`);
    assert.equal(probeState.imgs, 0, "Tab 4 must render inline <svg>, never <img>");
    assert.ok(
      probeState.badge.includes(`≤ ${expectedThreshold}`),
      `bound=${bound}: expected threshold ${expectedThreshold}, got "${probeState.badge}"`
    );
    assert.ok(
      probeState.live.includes(`<= ${expectedThreshold}`),
      `bound=${bound}: expected aria-live announcement with threshold ${expectedThreshold}, got "${probeState.live}"`
    );
    assert.equal(probeState.hasNotLeader, true);
    assert.equal(probeState.hasLeaseAbort, true);
    assert.equal(probeState.hasStale, true);
  }

  // 7. Tab 5: 5-Invariant Audit, Trace Bundle v2 Export (keyboard), Download, Tamper-Reject, & Valid Import (keyboard)
  await evalJson(`(() => {
    const sel = document.getElementById("preset-select");
    sel.value = "snapshot-chunk-chaos";
    sel.dispatchEvent(new Event("change"));
    document.getElementById("tab-method").click();
    return true;
  })()`);
  await pressEnterOn("btn-export-bundle");

  const exportedState = await evalJson(`(() => ({
    invRows: document.querySelectorAll("#invariants-table tbody tr").length,
    seedUrl: document.getElementById("seed-url-box")?.textContent?.trim() || "",
    telText: document.getElementById("telemetry-table")?.textContent || "",
    sha: document.getElementById("trace-sha-val")?.textContent?.trim() || "",
    bundleJson: document.getElementById("trace-bundle-box")?.textContent?.trim() || "",
    live: document.getElementById("sr-announcer")?.textContent?.trim() || "",
  }))()`);
  assert.equal(exportedState.invRows, 5);
  assert.ok(exportedState.seedUrl.includes("#v=2&"), `Expected #v=2 seed URL for v0.2 preset, got: ${exportedState.seedUrl}`);
  assert.ok(exportedState.telText.includes("gzip") && exportedState.telText.includes("brotli"));
  assert.equal(exportedState.sha.length, 64);
  assert.ok(exportedState.live.includes("Exported deterministic v2 trace bundle"));
  const exportedObj = JSON.parse(exportedState.bundleJson);
  assert.equal(exportedObj.schema_version, 2);
  assert.equal(exportedObj.expected_trace_sha256, exportedState.sha);

  // Trigger download into scoped downloadDir and verify file lands cleanly
  await evalJson(`document.getElementById("btn-download-bundle").click(); true`);
  let downloadedFiles = [];
  for (let i = 0; i < 30; i++) {
    downloadedFiles = fs.readdirSync(downloadDir).filter((f) => f.endsWith(".json"));
    if (downloadedFiles.length > 0) break;
    await new Promise((r) => setTimeout(r, 50));
  }
  assert.ok(downloadedFiles.length >= 1, `Expected downloaded JSON bundle in ${downloadDir}`);
  const downloadedBundle = JSON.parse(fs.readFileSync(path.join(downloadDir, downloadedFiles[0]), "utf8"));
  assert.equal(downloadedBundle.expected_trace_sha256, exportedState.sha);

  // Switch to asymmetric-prevote, attempt tampered bundle import -> must reject without changing active run
  const tamperedBundle = structuredClone(exportedObj);
  tamperedBundle.expected_trace_sha256 = "0".repeat(64);
  await evalJson(`(() => {
    const sel = document.getElementById("preset-select");
    sel.value = "asymmetric-prevote";
    sel.dispatchEvent(new Event("change"));
    const ta = document.getElementById("trace-bundle-input");
    ta.value = ${JSON.stringify(JSON.stringify(tamperedBundle))};
    ta.dispatchEvent(new Event("input"));
    return true;
  })()`);
  const shaBeforeTamper = await evalJson(`document.getElementById("trace-sha-val").textContent.trim()`);
  await pressEnterOn("btn-import-bundle");
  const afterTamper = await evalJson(`(() => ({
    sha: document.getElementById("trace-sha-val").textContent.trim(),
    badge: document.getElementById("bundle-verify-badge").textContent.trim(),
    live: document.getElementById("sr-announcer").textContent.trim(),
  }))()`);
  assert.equal(afterTamper.sha, shaBeforeTamper, "Tampered bundle must not overwrite active run");
  assert.ok(afterTamper.badge.includes("MISMATCH"), `Expected MISMATCH badge, got "${afterTamper.badge}"`);
  assert.ok(afterTamper.live.includes("MISMATCH"), `Expected MISMATCH aria-live, got "${afterTamper.live}"`);

  // Import valid exported snapshot-chunk-chaos bundle via keyboard -> must verify, switch run, and match exact SHA
  await evalJson(`(() => {
    const ta = document.getElementById("trace-bundle-input");
    ta.value = ${JSON.stringify(exportedState.bundleJson)};
    ta.dispatchEvent(new Event("input"));
    return true;
  })()`);
  await pressEnterOn("btn-import-bundle");
  const afterValidImport = await evalJson(`(() => ({
    sha: document.getElementById("trace-sha-val").textContent.trim(),
    badge: document.getElementById("bundle-verify-badge").textContent.trim(),
    live: document.getElementById("sr-announcer").textContent.trim(),
  }))()`);
  assert.equal(afterValidImport.sha, exportedState.sha, "Valid bundle import must reproduce exact SHA-256");
  assert.ok(afterValidImport.badge.includes("VERIFIED"), `Expected VERIFIED badge, got "${afterValidImport.badge}"`);
  assert.ok(afterValidImport.live.includes("Verified and imported"), `Expected verified aria-live, got "${afterValidImport.live}"`);

  // 8. Playback focus/value preservation + probe stability + run-change rebuild & cache invalidation
  await page.send("Page.navigate", { url: `${baseUrl}/?theme=light` });
  await waitReady();

  // 8a. Tab 4 probe DOM identity survives live playback without re-running or tearing down
  const probePlayback = await evalJson(`(async () => {
    const sel = document.getElementById("preset-select");
    sel.value = "read-drift-boundary";
    sel.dispatchEvent(new Event("change"));
    document.getElementById("tab-probe").click();
    document.getElementById("btn-run-probe").click();
    const svgRef = document.getElementById("drift-probe-svg");
    const tickBefore = Number(document.getElementById("tick-slider").value);
    document.getElementById("btn-play").click();
    await new Promise((r) => setTimeout(r, 360));
    document.getElementById("btn-play").click();
    const tickAfter = Number(document.getElementById("tick-slider").value);
    const sameSvg = document.getElementById("drift-probe-svg") === svgRef;
    return { tickBefore, tickAfter, sameSvg };
  })()`);
  assert.notEqual(probePlayback.tickAfter, probePlayback.tickBefore, "Playback must advance tick");
  assert.equal(probePlayback.sameSvg, true, "Tab 4 #drift-probe-svg must not tear down or recompute during playback");

  // 8b. Tab 5 textarea value AND focus survive live playback, then preset switch rebuilds Tab 5 & clears caches
  const methodPlayback = await evalJson(`(async () => {
    document.getElementById("tab-method").click();
    const ta = document.getElementById("trace-bundle-input");
    const draft = ${JSON.stringify(exportedState.bundleJson)};
    ta.value = draft;
    ta.dispatchEvent(new Event("input"));
    ta.focus();
    const tickBefore = Number(document.getElementById("tick-slider").value);
    document.getElementById("btn-play").click();
    await new Promise((r) => setTimeout(r, 360));
    const activeIdDuringPlay = document.activeElement?.id || "";
    const valDuringPlay = document.getElementById("trace-bundle-input")?.value || "";
    document.getElementById("btn-play").click();
    const tickAfter = Number(document.getElementById("tick-slider").value);

    // Import valid bundle to set VERIFIED badge, then switch preset WHILE Tab 5 stays open
    document.getElementById("btn-import-bundle").click();
    const badgeAfterImport = document.getElementById("bundle-verify-badge").textContent.trim();
    const shaBeforeSwitch = document.getElementById("trace-sha-val").textContent.trim();

    const sel = document.getElementById("preset-select");
    sel.value = "asymmetric-prevote";
    sel.dispatchEvent(new Event("change"));
    const shaAfterSwitch = document.getElementById("trace-sha-val").textContent.trim();
    const badgeAfterSwitch = document.getElementById("bundle-verify-badge").textContent.trim();

    // Also confirm Tab 4 cached probe cleared on preset switch
    document.getElementById("tab-probe").click();
    const probeBadgeAfterSwitch = document.getElementById("probe-threshold-badge").textContent.trim();
    return {
      tickBefore,
      tickAfter,
      activeIdDuringPlay,
      valMatch: valDuringPlay === draft,
      badgeAfterImport,
      shaBeforeSwitch,
      shaAfterSwitch,
      badgeAfterSwitch,
      probeBadgeAfterSwitch,
    };
  })()`);
  assert.notEqual(methodPlayback.tickAfter, methodPlayback.tickBefore, "Playback must advance tick on Tab 5");
  assert.equal(methodPlayback.activeIdDuringPlay, "trace-bundle-input", "Textarea focus must survive playback");
  assert.equal(methodPlayback.valMatch, true, "Textarea value must survive playback");
  assert.ok(methodPlayback.badgeAfterImport.includes("VERIFIED"));
  assert.notEqual(methodPlayback.shaAfterSwitch, methodPlayback.shaBeforeSwitch, "Tab 5 must rebuild SHA on preset switch");
  assert.equal(
    methodPlayback.shaAfterSwitch,
    "17bd46f2496d6277bdbae52a550e7753081d28b90f9c6858df59f065ad915997",
    "Tab 5 must show asymmetric-prevote canonical SHA immediately after preset switch"
  );
  assert.ok(methodPlayback.badgeAfterSwitch.includes("READY"), "Bundle verify badge must clear on preset switch");
  assert.ok(methodPlayback.probeBadgeAfterSwitch.includes("Ready"), "Probe cache must clear on preset switch");

  // 9. Reload exact #v=2 URL hash in fresh navigation and verify bit-identical SHA-256 + 5/5 tabs axe=0
  const hashPart = exportedState.seedUrl.slice(exportedState.seedUrl.indexOf("#"));
  await page.send("Page.navigate", { url: `${baseUrl}/?theme=dark&still=1${hashPart}` });
  await waitReady();
  const reloaded = await evalJson(`(() => {
    document.getElementById("tab-method").click();
    return {
      sha: document.getElementById("trace-sha-val")?.textContent?.trim() || "",
      overflowPx: Math.max(0, document.documentElement.scrollWidth - window.innerWidth),
    };
  })()`);
  assert.equal(reloaded.sha, exportedState.sha, "#v=2 Seed URL reload must reproduce bit-identical SHA-256");
  assert.equal(reloaded.overflowPx, 0);

  await evalJson(`(() => { ${axeSrc}; return true; })()`);
  for (const tabId of ["tab-lin", "tab-logs", "tab-rpcs", "tab-probe", "tab-method"]) {
    await evalJson(`document.getElementById(${JSON.stringify(tabId)}).click(); true`);
    const axe = await evalJson(`axe.run(document).then((r) => r.violations.map((v) => ({ id: v.id, impact: v.impact, nodes: v.nodes.length })))`);
    assert.equal(axe.length, 0, `${tabId} dark theme axe violations: ${JSON.stringify(axe)}`);
  }

  assert.equal(consoleErrors.length, 0, `consoleErrors=${JSON.stringify(consoleErrors)}`);
  assert.equal(extReqs.length, 0, `extReqs=${JSON.stringify(extReqs)}`);
  assert.equal(fetchReqs.length, 0, `fetchReqs=${JSON.stringify(fetchReqs)}`);

  console.log(
    "test_ui_scenarios.mjs: PASS (9/9 presets, snapshot tiles, Snapshots filter, 1.0x/1.5x/2.0x probe thresholds, playback focus/cache preservation, v2 bundle export/download/tamper/import, #v=2 reload parity, 5/5 tabs axe=0, 0 extReqs)"
  );
} finally {
  await close();
  server.close();
  fs.rmSync(downloadDir, { recursive: true, force: true });
}
