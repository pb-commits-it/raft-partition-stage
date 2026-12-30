import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import zlib from "node:zlib";
import { fileURLToPath } from "node:url";

const REPO_ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const FONTS_DIR = path.join(REPO_ROOT, "web", "fonts");
const WASM_PATH = path.resolve(process.argv[2] || path.join(REPO_ROOT, "dist", "raft_stage.wasm"));

const KNOWN_WOFF2_TAGS = [
  "cmap", "head", "hhea", "hmtx", "maxp", "name", "OS/2", "post", "cvt ", "fpgm", "glyf", "loca", "prep", "CFF ",
  "VORG", "EBDT", "EBLC", "gasp", "hdmx", "kern", "LTSH", "PCLT", "VDMX", "vhea", "vmtx", "BASE", "GDEF", "GPOS",
  "GSUB", "EBSC", "JSTF", "MATH", "CBDT", "CBLC", "COLR", "CPAL", "SVG ", "sbix", "acnt", "avar", "bdat", "bloc",
  "bsln", "cvar", "fdsc", "feat", "fmtx", "fvar", "gvar", "hsty", "just", "lcar", "mort", "morx", "opbd", "prop",
  "trak", "Zapf", "Silf", "Glat", "Gloc", "Feat", "Sill",
];

function readUIntBase128(buf, pos) {
  let accum = 0;
  for (let i = 0; i < 5; i++) {
    const b = buf[pos++];
    accum = (accum << 7) | (b & 0x7f);
    if ((b & 0x80) === 0) return [accum >>> 0, pos];
  }
  throw new Error("Invalid UIntBase128 in WOFF2 table directory");
}

function inspectWoff2(filePath) {
  const buf = fs.readFileSync(filePath);
  assert.equal(buf.subarray(0, 4).toString("ascii"), "wOF2", `${filePath} must be valid WOFF2`);
  const numTables = buf.readUInt16BE(12);
  const totalCompressedSize = buf.readUInt32BE(20);
  let pos = 48;
  const tables = [];
  for (let i = 0; i < numTables; i++) {
    const flags = buf[pos++];
    const tagIdx = flags & 0x3f;
    const txVer = (flags >> 6) & 0x03;
    let tag;
    if (tagIdx === 63) {
      tag = buf.subarray(pos, pos + 4).toString("ascii");
      pos += 4;
    } else {
      tag = KNOWN_WOFF2_TAGS[tagIdx];
    }
    let origLen;
    let txLen;
    [origLen, pos] = readUIntBase128(buf, pos);
    const hasTx = tag === "glyf" || tag === "loca" ? txVer !== 3 : txVer !== 0;
    if (hasTx) [txLen, pos] = readUIntBase128(buf, pos);
    else txLen = origLen;
    tables.push({ tag, origLen, txLen });
  }
  const raw = zlib.brotliDecompressSync(buf.subarray(pos, pos + totalCompressedSize));
  let off = 0;
  const sliceMap = {};
  for (const t of tables) {
    sliceMap[t.tag] = raw.subarray(off, off + t.txLen);
    off += t.txLen;
  }
  const maxp = sliceMap["maxp"];
  assert.ok(maxp && maxp.length >= 6, `${filePath} missing maxp table`);
  const numGlyphs = maxp.readUInt16BE(4);

  const nameTbl = sliceMap["name"];
  assert.ok(nameTbl && nameTbl.length >= 6, `${filePath} missing name table`);
  const count = nameTbl.readUInt16BE(2);
  const strOff = nameTbl.readUInt16BE(4);
  const names = {};
  for (let i = 0; i < count; i++) {
    const recOff = 6 + i * 12;
    const plat = nameTbl.readUInt16BE(recOff);
    const nameId = nameTbl.readUInt16BE(recOff + 6);
    const len = nameTbl.readUInt16BE(recOff + 8);
    const off2 = nameTbl.readUInt16BE(recOff + 10);
    if (![1, 4, 6, 13].includes(nameId)) continue;
    const sBuf = nameTbl.subarray(strOff + off2, strOff + off2 + len);
    let str;
    if (plat === 3 || plat === 0) {
      const swapped = Buffer.alloc(sBuf.length);
      for (let j = 0; j + 1 < sBuf.length; j += 2) {
        swapped[j] = sBuf[j + 1];
        swapped[j + 1] = sBuf[j];
      }
      str = swapped.toString("utf16le");
    } else {
      str = sBuf.toString("latin1");
    }
    if (!names[nameId] || plat === 3) names[nameId] = str;
  }
  return {
    numGlyphs,
    name1: names[1] || "",
    name4: names[4] || "",
    name6: names[6] || "",
    hasName13: Boolean(names[13]),
  };
}

// 1. Original Version IBM Plex Mono WOFF2 + SIL OFL 1.1 notice & SVG metadata checks
const expectedPlex = [
  ["IBMPlexMono-Regular.woff2", "IBM Plex Mono", "IBMPlexMono"],
  ["IBMPlexMono-Medium.woff2", "IBM Plex Mono", "IBMPlexMono-Medm"],
  ["IBMPlexMono-SemiBold.woff2", "IBM Plex Mono", "IBMPlexMono-SmBld"],
];
for (const [file, famPrefix, psName] of expectedPlex) {
  const full = path.join(FONTS_DIR, file);
  assert.ok(fs.existsSync(full), `Missing official Original Version WOFF2: ${file}`);
  const info = inspectWoff2(full);
  assert.ok(
    info.numGlyphs > 800,
    `${file} must be unmodified Original Version (numGlyphs > 800), got ${info.numGlyphs}`
  );
  assert.ok(
    info.name1.startsWith(famPrefix) && info.name4.startsWith(famPrefix),
    `${file} nameID 1/4 must identify ${famPrefix}, got ${JSON.stringify(info)}`
  );
  assert.equal(info.name6, psName, `${file} PostScript name mismatch`);
  assert.equal(info.hasName13, true, `${file} Original Version must carry OpenType nameID 13 license table`);
}

for (const stale of [
  "ibm-plex-mono-latin-400-normal.woff2",
  "ibm-plex-mono-latin-500-normal.woff2",
  "ibm-plex-mono-latin-600-normal.woff2",
]) {
  assert.ok(
    !fs.existsSync(path.join(FONTS_DIR, stale)),
    `Stale Latin-subsetted WOFF2 must be removed: ${stale}`
  );
}

const cssTxt = fs.readFileSync(path.join(REPO_ROOT, "web", "styles.css"), "utf8");
const htmlTxt = fs.readFileSync(path.join(REPO_ROOT, "web", "index.html"), "utf8");
const genTxt = fs.readFileSync(path.join(REPO_ROOT, "tools", "generate_plates.mjs"), "utf8");
for (const file of ["IBMPlexMono-Regular.woff2", "IBMPlexMono-Medium.woff2", "IBMPlexMono-SemiBold.woff2"]) {
  assert.ok(cssTxt.includes(`./fonts/${file}`), `web/styles.css must reference ./fonts/${file}`);
}
assert.ok(
  htmlTxt.includes("./fonts/IBMPlexMono-Regular.woff2"),
  "web/index.html must preload ./fonts/IBMPlexMono-Regular.woff2"
);
assert.ok(
  genTxt.includes("IBMPlexMono-Regular.woff2") && genTxt.includes("IBMPlexMono-SemiBold.woff2"),
  "tools/generate_plates.mjs must embed Original Version IBM Plex Mono WOFF2 files"
);

assert.ok(
  fs.existsSync(path.join(REPO_ROOT, "THIRD_PARTY_NOTICES.md")),
  "THIRD_PARTY_NOTICES.md must exist at repository root"
);

for (const theme of ["light", "dark"]) {
  const svgPath = path.join(REPO_ROOT, "assets", `architecture-${theme}.svg`);
  const svgTxt = fs.readFileSync(svgPath, "utf8");
  assert.ok(
    svgTxt.includes('<metadata id="font-license">') && svgTxt.includes("SIL OPEN FONT LICENSE"),
    `${svgPath} must embed SIL OFL 1.1 in <metadata id="font-license">`
  );
  const comments = svgTxt.match(/<!--[\s\S]*?-->/g) || [];
  for (const comment of comments) {
    assert.ok(
      !comment.includes("SIL OPEN FONT LICENSE"),
      `${svgPath} must not place SIL OFL 1.1 text inside XML comments`
    );
  }
}

// 2. Benchmark contract: fresh-process cold instantiate + warm in-process repeat + --out
const benchSrc = fs.readFileSync(path.join(REPO_ROOT, "tools", "bench_wasm.mjs"), "utf8");
assert.ok(
  benchSrc.includes("execFileSync") &&
    benchSrc.includes("cold_instantiate_fresh_process") &&
    benchSrc.includes("warm_in_process_instantiate") &&
    benchSrc.includes("--out"),
  "tools/bench_wasm.mjs must measure cold_instantiate_fresh_process via child processes, report warm_in_process_instantiate, and support --out"
);
assert.ok(
  !benchSrc.includes("cold_instantiate:"),
  "tools/bench_wasm.mjs must not emit the legacy warm-biased cold_instantiate key"
);

if (fs.existsSync(WASM_PATH)) {
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "rps-bench-test-"));
  const outJson = path.join(tmpDir, "bench.json");
  try {
    execFileSync(process.execPath, [path.join(REPO_ROOT, "tools", "bench_wasm.mjs"), WASM_PATH, "--out", outJson], {
      encoding: "utf8",
      stdio: ["ignore", "pipe", "pipe"],
    });
    const report = JSON.parse(fs.readFileSync(outJson, "utf8"));
    assert.equal(typeof report.wasm_opt_applied, "boolean", "bench report must include wasm_opt_applied");
    assert.ok(report.peak_wasm_memory_bytes > 0, "bench report must include peak_wasm_memory_bytes");
    assert.equal(report.benchmarks?.cold_instantiate_fresh_process?.n, 30);
    assert.equal(report.benchmarks?.warm_in_process_instantiate?.n, 30);
    assert.ok(report.benchmarks.cold_instantiate_fresh_process.p50_ms > 0);
    assert.ok(report.benchmarks.warm_in_process_instantiate.p50_ms >= 0);
    for (const v2Key of [
      "snapshot_chunk_chaos_180t",
      "joint_split_vote_transfer_220t",
      "read_drift_probe_12rate",
      "trace_bundle_verify",
    ]) {
      assert.ok(
        report.benchmarks?.[v2Key]?.p50_ms > 0,
        `bench report missing positive v0.2 benchmark key: ${v2Key}`
      );
    }
  } finally {
    fs.rmSync(tmpDir, { recursive: true, force: true });
  }
}

const readmeTxt = fs.readFileSync(path.join(REPO_ROOT, "README.md"), "utf8");
assert.ok(
  readmeTxt.includes("fresh process") || readmeTxt.includes("fresh-process") || readmeTxt.includes("fresh isolates"),
  "README.md must clearly document fresh-process cold WebAssembly.instantiate measurement"
);
assert.ok(
  readmeTxt.includes("Warm in-process"),
  "README.md must separately report warm in-process WebAssembly repeat timing"
);

// 3. Chrome --password-store=basic & CARGO_TARGET_DIR harness contract
const cdpTxt = fs.readFileSync(path.join(REPO_ROOT, "tools", "cdp_helper.mjs"), "utf8");
for (const flag of ["--password-store=basic", "--no-first-run", "--no-default-browser-check"]) {
  assert.ok(cdpTxt.includes(flag), `tools/cdp_helper.mjs missing ${flag}`);
}
const buildSh = fs.readFileSync(path.join(REPO_ROOT, "scripts", "build_wasm.sh"), "utf8");
assert.ok(buildSh.includes("CARGO_TARGET_DIR"), "scripts/build_wasm.sh must honor CARGO_TARGET_DIR");
const headlessTxt = fs.readFileSync(path.join(REPO_ROOT, "tools", "test_wasm_headless.mjs"), "utf8");
assert.ok(
  headlessTxt.includes("CARGO_TARGET_DIR"),
  "tools/test_wasm_headless.mjs must honor CARGO_TARGET_DIR"
);

// 4. Zero runtime npm dependencies contract
const webPkg = JSON.parse(fs.readFileSync(path.join(REPO_ROOT, "web", "package.json"), "utf8"));
assert.equal(
  Object.keys(webPkg.dependencies || {}).length,
  0,
  "web/package.json must maintain zero runtime dependencies"
);

console.log("test_release_hygiene.mjs: PASS (Original Version IBM Plex Mono, OFL metadata, v0.2 bench contract, zero runtime deps, Chrome/CARGO_TARGET_DIR hygiene)");
