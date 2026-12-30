import fs from "node:fs";
import http from "node:http";
import os from "node:os";
import path from "node:path";
import zlib from "node:zlib";
import { spawn } from "node:child_process";

const MIME = {
  ".html": "text/html; charset=utf-8",
  ".css": "text/css; charset=utf-8",
  ".js": "application/javascript; charset=utf-8",
  ".woff2": "font/woff2",
  ".svg": "image/svg+xml",
  ".json": "application/json; charset=utf-8",
  ".txt": "text/plain; charset=utf-8",
};

export function findChromeBinary() {
  const found =
    process.env.CHROME_BIN ||
    [
      "/usr/bin/google-chrome",
      "/usr/bin/google-chrome-stable",
      "/usr/bin/chromium",
      "/usr/bin/chromium-browser",
    ].find((p) => fs.existsSync(p));
  if (!found) throw new Error("No headless Chrome/Chromium binary found");
  return found;
}

export async function startStaticServer(distDir, extraRoutes = {}) {
  distDir = path.resolve(distDir);
  const cache = new Map();
  function getEntry(full) {
    if (cache.has(full)) return cache.get(full);
    const ext = path.extname(full);
    const raw = fs.readFileSync(full);
    const compressible = [".html", ".css", ".js", ".svg", ".json", ".map"].includes(ext);
    const entry = {
      mime: MIME[ext] || "application/octet-stream",
      raw,
      gz: compressible ? zlib.gzipSync(raw, { level: 6 }) : null,
      br: compressible
        ? zlib.brotliCompressSync(raw, { params: { [zlib.constants.BROTLI_PARAM_QUALITY]: 5 } })
        : null,
    };
    cache.set(full, entry);
    return entry;
  }

  const server = http.createServer((req, res) => {
    const urlPath = (req.url || "/").split("?")[0];
    let full = extraRoutes[urlPath];
    if (!full) {
      const rel = urlPath === "/" ? "index.html" : urlPath.replace(/^\/+/, "");
      full = path.resolve(distDir, rel);
      if (!full.startsWith(distDir + path.sep) && full !== path.join(distDir, "index.html")) {
        res.writeHead(403);
        res.end("forbidden");
        return;
      }
    }
    const stat = fs.statSync(full, { throwIfNoEntry: false });
    if (!stat || !stat.isFile()) {
      res.writeHead(404);
      res.end("not found");
      return;
    }
    try {
      const e = getEntry(full);
      const accept = req.headers["accept-encoding"] || "";
      const secHeaders = {
        "Content-Type": e.mime,
        "X-Content-Type-Options": "nosniff",
        "Referrer-Policy": "no-referrer",
        "Cache-Control": "no-store",
      };
      if (e.br && accept.includes("br")) {
        res.writeHead(200, { ...secHeaders, "Content-Encoding": "br" });
        res.end(e.br);
      } else if (e.gz && accept.includes("gzip")) {
        res.writeHead(200, { ...secHeaders, "Content-Encoding": "gzip" });
        res.end(e.gz);
      } else {
        res.writeHead(200, secHeaders);
        res.end(e.raw);
      }
    } catch {
      res.writeHead(500);
      res.end("internal error");
    }
  });
  await new Promise((r) => server.listen(0, "127.0.0.1", r));
  return { server, baseUrl: `http://127.0.0.1:${server.address().port}` };
}

async function openCdpSocket(url) {
  const ws = new WebSocket(url);
  await new Promise((res, rej) => {
    ws.onopen = res;
    ws.onerror = rej;
  });
  let id = 0;
  const pending = new Map();
  const listeners = new Map();
  ws.onmessage = (ev) => {
    const msg = JSON.parse(ev.data);
    if (msg.id && pending.has(msg.id)) {
      const { res, rej } = pending.get(msg.id);
      pending.delete(msg.id);
      msg.error ? rej(new Error(msg.error.message)) : res(msg.result);
    } else if (msg.method && listeners.has(msg.method)) {
      for (const fn of listeners.get(msg.method)) fn(msg.params);
    }
  };
  return {
    send(method, params = {}) {
      return new Promise((res, rej) => {
        const mid = ++id;
        pending.set(mid, { res, rej });
        ws.send(JSON.stringify({ id: mid, method, params }));
      });
    },
    on(method, fn) {
      if (!listeners.has(method)) listeners.set(method, []);
      listeners.get(method).push(fn);
    },
    close() {
      ws.close();
    },
  };
}

export async function launchHeadlessChrome(chromeBin = findChromeBinary()) {
  // Keep Chrome's SingletonSocket under POSIX AF_UNIX's 107-byte path limit.
  const rawTmp = os.tmpdir();
  const tmpBase = rawTmp.length <= 40 ? rawTmp : "/tmp";
  const userData = fs.mkdtempSync(path.join(tmpBase, "raft-cdp-chrome-"));
  const chromeArgs = [
    "--headless=new",
    "--disable-gpu",
    "--disable-dev-shm-usage",
    "--password-store=basic",
    "--no-first-run",
    "--no-default-browser-check",
    "--remote-debugging-port=0",
    `--user-data-dir=${userData}`,
    "about:blank",
  ];
  // Pass --no-sandbox only when running as root or inside containerized Linux environments.
  if (
    (typeof process.getuid === "function" && process.getuid() === 0) ||
    fs.existsSync("/.dockerenv") ||
    process.env.CHROME_NO_SANDBOX === "1"
  ) {
    chromeArgs.splice(1, 0, "--no-sandbox");
  }

  const chrome = spawn(chromeBin, chromeArgs, {
    stdio: ["ignore", "pipe", "pipe"],
    env: { ...process.env, TMPDIR: tmpBase },
  });

  const cleanupOnError = () => {
    try {
      chrome.kill("SIGKILL");
    } catch {
      // already exited
    }
    fs.rmSync(userData, { recursive: true, force: true, maxRetries: 5, retryDelay: 50 });
  };

  let wsUrl;
  let browser;
  let page;
  try {
    wsUrl = await new Promise((resolve, reject) => {
      let buf = "";
      const t = setTimeout(() => reject(new Error(`Chrome CDP timeout: ${buf}`)), 20000);
      chrome.stderr.on("data", (d) => {
        buf += d.toString();
        const m = buf.match(/DevTools listening on (ws:\/\/[^\s]+)/);
        if (m) {
          clearTimeout(t);
          resolve(m[1]);
        }
      });
      chrome.on("exit", (code, sig) => {
        clearTimeout(t);
        reject(new Error(`Chrome exited code=${code} sig=${sig}: ${buf}`));
      });
    });

    browser = await openCdpSocket(wsUrl);
    const { targetId } = await browser.send("Target.createTarget", { url: "about:blank" });
    page = await openCdpSocket(wsUrl.replace(/\/devtools\/browser\/.*/, `/devtools/page/${targetId}`));
  } catch (err) {
    try { page?.close(); } catch { /* ignore */ }
    try { browser?.close(); } catch { /* ignore */ }
    cleanupOnError();
    throw err;
  }

  async function evalJson(expr) {
    const r = await page.send("Runtime.evaluate", {
      expression: expr,
      awaitPromise: true,
      returnByValue: true,
    });
    if (r.exceptionDetails) {
      throw new Error(r.exceptionDetails.exception?.description || r.exceptionDetails.text || "JS exception");
    }
    return r.result.value;
  }

  async function close() {
    page.close();
    browser.close();
    chrome.kill("SIGTERM");
    await new Promise((resolve) => {
      const t = setTimeout(() => {
        chrome.kill("SIGKILL");
        resolve();
      }, 2000);
      chrome.once("exit", () => {
        clearTimeout(t);
        resolve();
      });
    });
    fs.rmSync(userData, { recursive: true, force: true, maxRetries: 5, retryDelay: 50 });
  }

  return { page, evalJson, close };
}
