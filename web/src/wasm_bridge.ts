import type {
  PresetMetadata,
  RunResponse,
  ScenarioSpec,
  TickDetail,
  WasmBundleMeta,
} from "./types.js";

interface RaftWasmExports {
  memory: WebAssembly.Memory;
  raft_abi_version(): number;
  raft_alloc_input(len: number): number;
  raft_output_ptr(): number;
  raft_presets_json(): number;
  raft_run_simulation(len: number): number;
  raft_get_tick_detail(tick: number): number;
  raft_encode_url(len: number): number;
  raft_decode_url(len: number): number;
}

declare global {
  interface Window {
    __RAFT_WASM_B64__?: string;
    __RAFT_WASM_META__?: WasmBundleMeta;
  }
}

function decodeBase64(b64: string): Uint8Array {
  const bin = atob(b64);
  const out = new Uint8Array(bin.length);
  for (let i = 0; i < bin.length; i++) {
    out[i] = bin.charCodeAt(i);
  }
  return out;
}

export class RaftEngine {
  private readonly wasmMod: WebAssembly.Module;
  private ex: RaftWasmExports;
  private lastGoodSpec: ScenarioSpec | null = null;
  private readonly enc = new TextEncoder();
  private readonly dec = new TextDecoder();
  public readonly meta: WasmBundleMeta;

  private constructor(wasmMod: WebAssembly.Module, ex: RaftWasmExports, meta: WasmBundleMeta) {
    this.wasmMod = wasmMod;
    this.ex = ex;
    this.meta = meta;
  }

  public static async init(): Promise<RaftEngine> {
    const b64 = window.__RAFT_WASM_B64__;
    if (!b64) {
      throw new Error("Embedded raft-wasm.js payload missing");
    }
    const bytes = decodeBase64(b64);
    const mod = await WebAssembly.compile(bytes.buffer as ArrayBuffer);
    const instance = await WebAssembly.instantiate(mod, {});
    const ex = instance.exports as unknown as RaftWasmExports;
    if (ex.raft_abi_version() !== 1) {
      throw new Error(`Unsupported WASM ABI version: ${ex.raft_abi_version()}`);
    }
    const meta: WasmBundleMeta = window.__RAFT_WASM_META__ ?? {
      wasmRawBytes: bytes.length,
      wasmGzipBytes: 0,
      wasmBrotliBytes: 0,
      embeddedJsBytes: b64.length,
      embeddedJsGzipBytes: 0,
      embeddedJsBrotliBytes: 0,
    };
    return new RaftEngine(mod, ex, meta);
  }

  private resetInstance(): void {
    const fresh = new WebAssembly.Instance(this.wasmMod, {});
    this.ex = fresh.exports as unknown as RaftWasmExports;
    if (this.lastGoodSpec) {
      try {
        const bytes = this.enc.encode(
          JSON.stringify({ spec: this.lastGoodSpec, include_counterfactuals: false })
        );
        const ptr = this.ex.raft_alloc_input(bytes.length) >>> 0;
        if (ptr !== 0) {
          new Uint8Array(this.ex.memory.buffer, ptr, bytes.length).set(bytes);
          this.ex.raft_run_simulation(bytes.length);
        }
      } catch {
        // Leave fresh instance clean if resync fails
      }
    }
  }

  private withRecovery<T>(op: () => T): T {
    try {
      return op();
    } catch (err: unknown) {
      if (err instanceof WebAssembly.RuntimeError) {
        this.resetInstance();
        throw new Error(`WebAssembly trap recovered cleanly: ${err.message}`);
      }
      throw err;
    }
  }

  private readJson<T>(outLen: number): T {
    const ptr = this.ex.raft_output_ptr() >>> 0;
    const view = new Uint8Array(this.ex.memory.buffer, ptr, outLen >>> 0);
    return JSON.parse(this.dec.decode(view)) as T;
  }

  private callJson<T>(fn: () => (len: number) => number, payload: unknown): T {
    return this.withRecovery(() => {
      const bytes = this.enc.encode(JSON.stringify(payload));
      const ptr = this.ex.raft_alloc_input(bytes.length) >>> 0;
      if (ptr === 0) {
        throw new Error("Input payload exceeds WASM 128 KiB limit");
      }
      new Uint8Array(this.ex.memory.buffer, ptr, bytes.length).set(bytes);
      const outLen = fn()(bytes.length) >>> 0;
      return this.readJson<T>(outLen);
    });
  }

  public getPresets(): PresetMetadata[] {
    return this.withRecovery(() => {
      const len = this.ex.raft_presets_json() >>> 0;
      const res = this.readJson<{ ok: boolean; presets?: PresetMetadata[]; error?: string }>(len);
      if (!res.ok || !res.presets) {
        throw new Error(res.error ?? "Failed to load presets");
      }
      return res.presets;
    });
  }

  public runSimulation(spec: ScenarioSpec, includeCounterfactuals = true): RunResponse {
    const res = this.callJson<RunResponse | { ok: false; error: string }>(
      () => (len: number) => this.ex.raft_run_simulation(len),
      { spec, include_counterfactuals: includeCounterfactuals }
    );
    if (!res.ok) {
      throw new Error(res.error);
    }
    this.lastGoodSpec = structuredClone(spec);
    return res;
  }

  public getTickDetail(tick: number): TickDetail {
    return this.withRecovery(() => {
      const len = this.ex.raft_get_tick_detail(tick >>> 0) >>> 0;
      const res = this.readJson<{ ok: boolean; detail?: TickDetail; error?: string }>(len);
      if (!res.ok || !res.detail) {
        throw new Error(res.error ?? `Failed to load tick detail ${tick}`);
      }
      return res.detail;
    });
  }

  public encodeUrl(spec: ScenarioSpec, tick: number): string {
    const res = this.callJson<{ ok: boolean; url?: string; error?: string }>(
      () => (len: number) => this.ex.raft_encode_url(len),
      { spec, tick }
    );
    if (!res.ok || !res.url) {
      throw new Error(res.error ?? "Failed to encode URL");
    }
    return res.url;
  }

  public decodeUrl(url: string): { spec: ScenarioSpec; tick: number } {
    const res = this.callJson<{ ok: boolean; spec?: ScenarioSpec; tick?: number; error?: string }>(
      () => (len: number) => this.ex.raft_decode_url(len),
      { url }
    );
    if (!res.ok || !res.spec || typeof res.tick !== "number") {
      throw new Error(res.error ?? "Failed to decode URL");
    }
    return { spec: res.spec, tick: res.tick };
  }
}
