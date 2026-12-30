import fs from "node:fs";
import path from "node:path";
import zlib from "node:zlib";
import { fileURLToPath } from "node:url";
import * as esbuild from "esbuild";

const WEB_DIR = path.dirname(fileURLToPath(import.meta.url));
const REPO_ROOT = path.resolve(WEB_DIR, "..");
const DIST_DIR = path.join(WEB_DIR, "dist");
const WASM_PATH = path.join(REPO_ROOT, "dist", "raft_stage.wasm");
const WASM_BUILD_META_PATH = path.join(REPO_ROOT, "dist", "wasm-build-meta.json");

if (!fs.existsSync(WASM_PATH)) {
  throw new Error(`Missing WASM binary at ${WASM_PATH}; run ./scripts/build_wasm.sh first`);
}

const wasmBuildMeta = fs.existsSync(WASM_BUILD_META_PATH)
  ? JSON.parse(fs.readFileSync(WASM_BUILD_META_PATH, "utf8"))
  : null;
const wasmOptApplied = Boolean(wasmBuildMeta?.wasm_opt_applied);

fs.rmSync(DIST_DIR, { recursive: true, force: true });
fs.mkdirSync(path.join(DIST_DIR, "fonts"), { recursive: true });

// 1. Bundle TypeScript application (zero external runtime deps)
await esbuild.build({
  entryPoints: [path.join(WEB_DIR, "src", "app.ts")],
  outfile: path.join(DIST_DIR, "app.js"),
  bundle: true,
  minify: true,
  sourcemap: true,
  format: "iife",
  target: ["es2022"],
  legalComments: "none",
});

// 2. Embed standalone .wasm into same-origin JS module so strict CSP connect-src 'none' holds
const wasmBuf = fs.readFileSync(WASM_PATH);
const wasmB64 = wasmBuf.toString("base64");
const wasmGzipBytes = zlib.gzipSync(wasmBuf, { level: 9 }).length;
const wasmBrotliBytes = zlib.brotliCompressSync(wasmBuf, {
  params: { [zlib.constants.BROTLI_PARAM_QUALITY]: 11 },
}).length;

const provisionalJs = Buffer.from(`window.__RAFT_WASM_B64__="${wasmB64}";\n`, "utf8");
const draftMeta = {
  wasmRawBytes: wasmBuf.length,
  wasmGzipBytes,
  wasmBrotliBytes,
  embeddedJsBytes: provisionalJs.length + 220,
  embeddedJsGzipBytes: zlib.gzipSync(provisionalJs, { level: 9 }).length,
  embeddedJsBrotliBytes: zlib.brotliCompressSync(provisionalJs, {
    params: { [zlib.constants.BROTLI_PARAM_QUALITY]: 11 },
  }).length,
  wasmOptApplied,
};
const firstJs = `window.__RAFT_WASM_META__=${JSON.stringify(draftMeta)};window.__RAFT_WASM_B64__="${wasmB64}";\n`;
const firstBuf = Buffer.from(firstJs, "utf8");
const exactMeta = {
  wasmRawBytes: wasmBuf.length,
  wasmGzipBytes,
  wasmBrotliBytes,
  embeddedJsBytes: firstBuf.length,
  embeddedJsGzipBytes: zlib.gzipSync(firstBuf, { level: 9 }).length,
  embeddedJsBrotliBytes: zlib.brotliCompressSync(firstBuf, {
    params: { [zlib.constants.BROTLI_PARAM_QUALITY]: 11 },
  }).length,
  wasmOptApplied,
};
const finalWasmJs = `window.__RAFT_WASM_META__=${JSON.stringify(exactMeta)};window.__RAFT_WASM_B64__="${wasmB64}";\n`;
fs.writeFileSync(path.join(DIST_DIR, "raft-wasm.js"), finalWasmJs, "utf8");

// 3. Copy static HTML, CSS, anti-FOUC theme.js, favicon, and local OFL WOFF2 fonts
for (const name of ["index.html", "styles.css", "theme.js", "favicon.svg"]) {
  fs.copyFileSync(path.join(WEB_DIR, name), path.join(DIST_DIR, name));
}
for (const f of fs.readdirSync(path.join(WEB_DIR, "fonts"))) {
  if (f.endsWith(".woff2") || f.endsWith(".txt")) {
    fs.copyFileSync(path.join(WEB_DIR, "fonts", f), path.join(DIST_DIR, "fonts", f));
  }
}

// 4. Write honest raw / embedded / gzip / brotli bundle telemetry
const wasmJsBuf = Buffer.from(finalWasmJs, "utf8");
const appJsBuf = fs.readFileSync(path.join(DIST_DIR, "app.js"));
const cssBuf = fs.readFileSync(path.join(DIST_DIR, "styles.css"));
const htmlBuf = fs.readFileSync(path.join(DIST_DIR, "index.html"));

const metrics = {
  wasmOptApplied,
  wasmRawBytes: wasmBuf.length,
  wasmRawKiB: Number((wasmBuf.length / 1024).toFixed(1)),
  wasmGzipBytes,
  wasmGzipKiB: Number((wasmGzipBytes / 1024).toFixed(1)),
  wasmBrotliBytes,
  wasmBrotliKiB: Number((wasmBrotliBytes / 1024).toFixed(1)),
  embeddedJsBytes: wasmJsBuf.length,
  embeddedJsKiB: Number((wasmJsBuf.length / 1024).toFixed(1)),
  embeddedJsGzipBytes: zlib.gzipSync(wasmJsBuf, { level: 9 }).length,
  embeddedJsGzipKiB: Number((zlib.gzipSync(wasmJsBuf, { level: 9 }).length / 1024).toFixed(1)),
  embeddedJsBrotliBytes: zlib.brotliCompressSync(wasmJsBuf, {
    params: { [zlib.constants.BROTLI_PARAM_QUALITY]: 11 },
  }).length,
  embeddedJsBrotliKiB: Number(
    (
      zlib.brotliCompressSync(wasmJsBuf, {
        params: { [zlib.constants.BROTLI_PARAM_QUALITY]: 11 },
      }).length / 1024
    ).toFixed(1)
  ),
  appJsBytes: appJsBuf.length,
  appJsGzipBytes: zlib.gzipSync(appJsBuf, { level: 9 }).length,
  cssBytes: cssBuf.length,
  cssGzipBytes: zlib.gzipSync(cssBuf, { level: 9 }).length,
  htmlBytes: htmlBuf.length,
};
fs.writeFileSync(path.join(DIST_DIR, "bundle-metrics.json"), JSON.stringify(metrics, null, 2) + "\n");
console.log("web build complete:", JSON.stringify(metrics, null, 2));
