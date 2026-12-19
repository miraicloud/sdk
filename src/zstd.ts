/**
 * Shared Effect v4 `ZstdDecompressor` service for all compressed MiraiCloud
 * streams (Sui and future products).
 *
 * - `ZstdDecompressor.layerNative`: auto-detects `Bun.zstdDecompressSync` OR
 *   Node.js `node:zlib` `zstdDecompressSync` (Node 22.15+ / 24+) with zero
 *   external npm dependencies.
 * - `ZstdDecompressor.layerCustom(fn)`: plug in any sync or async decoder
 *   (e.g. WASM zstd for browsers or Cloudflare Workers).
 */

import { Context, Data, Effect, Layer, Predicate } from "effect";
import { asBytes } from "./internal/bytes.js";

/** Typed decompression failure emitted by `ZstdDecompressor`. */
export class ZstdError extends Data.TaggedError("ZstdError")<{
  readonly message: string;
  readonly context?: string | undefined;
  readonly cause?: unknown;
}> {}

export type ZstdDecompressFn = (compressed: Uint8Array) => Uint8Array | Promise<Uint8Array>;

export interface ZstdDecompressorShape {
  readonly decompress: (compressed: Uint8Array, context?: string) => Effect.Effect<Uint8Array, ZstdError>;
}

const wrapError = (cause: unknown, context?: string): ZstdError =>
  cause instanceof ZstdError
    ? cause
    : new ZstdError({
        message: `zstd decompression failed: ${cause instanceof Error ? cause.message : String(cause)}`,
        context,
        cause,
      });

interface NativeZstd {
  readonly zstdDecompressSync?: ZstdDecompressFn;
}

const detectNative = Effect.gen(function* () {
  const { Bun } = globalThis as { readonly Bun?: NativeZstd };
  if (typeof Bun?.zstdDecompressSync === "function") return Bun.zstdDecompressSync;

  const modName = "node:zlib";
  const zlib = yield* Effect.tryPromise((): Promise<NativeZstd> => import(/* @vite-ignore */ modName)).pipe(
    Effect.orElseSucceed(() => undefined),
  );
  return typeof zlib?.zstdDecompressSync === "function" ? zlib.zstdDecompressSync : undefined;
});

const makeDecompressor = (resolve: Effect.Effect<ZstdDecompressFn | undefined>): ZstdDecompressorShape => ({
  decompress: Effect.fnUntraced(function* (compressed: Uint8Array, context?: string) {
    const fn = yield* resolve;
    if (fn === undefined) {
      return yield* new ZstdError({
        message:
          "zstd decompression failed: no native zstd decompressor available (requires Bun or Node.js >= 22.15 with node:zlib zstdDecompressSync; provide ZstdDecompressor.layerCustom(fn) in browsers or Workers)",
        context,
      });
    }

    const onError = (cause: unknown) => wrapError(cause, context);
    const result = yield* Effect.try({ try: () => fn(compressed), catch: onError });
    const value = Predicate.isPromiseLike(result)
      ? yield* Effect.tryPromise({ try: () => result, catch: onError })
      : result;

    return yield* Effect.fromOption(asBytes(value), () =>
      onError(new TypeError(`zstd decompressor returned unsupported type: ${typeof value}`)),
    );
  }),
});

/** Effect v4 service tag for standalone zstd frame decompression. */
export class ZstdDecompressor extends Context.Service<ZstdDecompressor, ZstdDecompressorShape>()(
  "@miraicloud/sdk/ZstdDecompressor",
) {
  /**
   * Native zero-dependency zstd layer: auto-detects `Bun.zstdDecompressSync` or
   * Node.js `node:zlib` `zstdDecompressSync`.
   */
  static readonly layerNative: Layer.Layer<ZstdDecompressor> = Layer.effect(
    ZstdDecompressor,
    Effect.map(Effect.cached(detectNative), makeDecompressor),
  );

  /**
   * Custom zstd layer for browsers, Cloudflare Workers, or custom WASM decoders.
   */
  static readonly layerCustom = (fn: ZstdDecompressFn): Layer.Layer<ZstdDecompressor> =>
    Layer.succeed(ZstdDecompressor, makeDecompressor(Effect.succeed(fn)));
}
