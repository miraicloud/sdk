/**
 * Effect v4 `ZstdDecompressor` service for MiraiCloud unified Sui streams.
 *
 * Every binary payload on `wss://api.mirai.cloud/v1/sui/mainnet/stream` is a
 * mandatory standalone RFC 8878 zstd frame (`28 B5 2F FD`).
 *
 * - `ZstdDecompressor.layerNative`: auto-detects `Bun.zstdDecompressSync` OR
 *   Node.js `node:zlib` `zstdDecompressSync` (Node 22.15+ / 24+) with zero
 *   external npm dependencies.
 * - `ZstdDecompressor.layerCustom(fn)`: plug in any sync or async decoder
 *   (e.g. WASM zstd for browsers or Cloudflare Workers).
 */

import { Context, Effect, Layer } from "effect";
import { SuiStreamDecompressionError } from "./errors.js";

export type ZstdDecompressFn = (compressed: Uint8Array) => Uint8Array | Promise<Uint8Array>;

export interface ZstdDecompressorShape {
  readonly decompress: (
    compressed: Uint8Array,
    channel?: string,
  ) => Effect.Effect<Uint8Array, SuiStreamDecompressionError>;
}

const toUint8Array = (value: unknown): Uint8Array => {
  if (value instanceof Uint8Array) return value;
  if (value instanceof ArrayBuffer) return new Uint8Array(value);
  if (ArrayBuffer.isView(value)) return new Uint8Array(value.buffer, value.byteOffset, value.byteLength);
  throw new TypeError(`zstd decompressor returned unsupported type: ${typeof value}`);
};

const wrapError = (cause: unknown, channel?: string): SuiStreamDecompressionError =>
  cause instanceof SuiStreamDecompressionError
    ? cause
    : new SuiStreamDecompressionError({
        message: `zstd decompression failed: ${cause instanceof Error ? cause.message : String(cause)}`,
        channel,
        cause,
      });

type SyncZstdFn = (input: Uint8Array) => Uint8Array;

const detectBunZstd = (): SyncZstdFn | undefined => {
  const g = globalThis as { readonly Bun?: { readonly zstdDecompressSync?: unknown } };
  const fn = g.Bun?.zstdDecompressSync;
  if (typeof fn === "function") {
    return (input: Uint8Array) => toUint8Array((fn as (b: Uint8Array) => unknown)(input));
  }
  return undefined;
};

let cachedNodeZstd: Promise<SyncZstdFn | undefined> | undefined;

const detectNodeZstd = (): Promise<SyncZstdFn | undefined> => {
  if (cachedNodeZstd !== undefined) return cachedNodeZstd;
  cachedNodeZstd = (async () => {
    try {
      const modName = "node:zlib";
      const zlib = (await import(/* @vite-ignore */ modName)) as { readonly zstdDecompressSync?: unknown };
      if (typeof zlib.zstdDecompressSync === "function") {
        const fn = zlib.zstdDecompressSync as (b: Uint8Array) => unknown;
        return (input: Uint8Array) => toUint8Array(fn(input));
      }
      return undefined;
    } catch {
      return undefined;
    }
  })();
  return cachedNodeZstd;
};

const makeNativeDecompressor = (): ZstdDecompressorShape => {
  let syncFn: SyncZstdFn | undefined = detectBunZstd();

  return {
    decompress: (compressed, channel) => {
      if (syncFn !== undefined) {
        const fn = syncFn;
        return Effect.try({
          try: () => fn(compressed),
          catch: (cause) => wrapError(cause, channel),
        });
      }
      return Effect.tryPromise({
        try: async () => {
          const resolved = await detectNodeZstd();
          if (resolved === undefined) {
            throw new Error(
              "no native zstd decompressor available (requires Bun or Node.js >= 22.15 with node:zlib zstdDecompressSync; provide ZstdDecompressor.layerCustom(fn) in browsers or Workers)",
            );
          }
          syncFn = resolved;
          return resolved(compressed);
        },
        catch: (cause) => wrapError(cause, channel),
      });
    },
  };
};

const makeCustomDecompressor = (fn: ZstdDecompressFn): ZstdDecompressorShape => ({
  decompress: (compressed, channel) =>
    Effect.tryPromise({
      try: async () => toUint8Array(await fn(compressed)),
      catch: (cause) => wrapError(cause, channel),
    }),
});

/** Effect v4 service tag for standalone zstd frame decompression. */
export class ZstdDecompressor extends Context.Service<ZstdDecompressor, ZstdDecompressorShape>()(
  "@miraicloud/sdk/sui-stream/ZstdDecompressor",
) {
  /**
   * Native zero-dependency zstd layer: auto-detects `Bun.zstdDecompressSync` or
   * Node.js `node:zlib` `zstdDecompressSync`.
   */
  static readonly layerNative: Layer.Layer<ZstdDecompressor> = Layer.sync(
    ZstdDecompressor,
    makeNativeDecompressor,
  );

  /**
   * Custom zstd layer for browsers, Cloudflare Workers, or custom WASM decoders.
   */
  static readonly layerCustom = (fn: ZstdDecompressFn): Layer.Layer<ZstdDecompressor> =>
    Layer.succeed(ZstdDecompressor, makeCustomDecompressor(fn));
}
