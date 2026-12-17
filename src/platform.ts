/**
 * Unified MiraiCloud platform layer (`MiraiCloud.layer(...)`) composing shared
 * platform configuration, native/custom zstd decompression, and chain services.
 */

import { Layer } from "effect";
import { MiraiCloudConfig, type MiraiCloudConfigInput } from "./config.js";
import { SuiStream } from "./sui/stream/client.js";
import type { SuiStreamConfigOverrides } from "./sui/stream/config.js";
import { ZstdDecompressor, type ZstdDecompressFn } from "./zstd.js";

/** Configuration accepted by `MiraiCloud.layer(...)`. */
export interface MiraiCloudLayerInput extends MiraiCloudConfigInput {
  /** Optional custom zstd decompressor (defaults to `ZstdDecompressor.layerNative`). */
  readonly zstd?: ZstdDecompressFn | undefined;
  /** Optional per-service overrides for `SuiStream`. */
  readonly suiStream?: SuiStreamConfigOverrides | undefined;
}

/**
 * Convenience namespace for constructing unified MiraiCloud Effect v4 layers.
 *
 * Example:
 * ```ts
 * import { Effect, Redacted } from "effect";
 * import { MiraiCloud } from "@miraicloud/sdk";
 * import { SuiStream } from "@miraicloud/sdk/sui/stream";
 *
 * const program = Effect.gen(function* () {
 *   const sui = yield* SuiStream;
 *   // ...
 * }).pipe(
 *   Effect.provide(MiraiCloud.layer({ apiKey: Redacted.make(process.env.MIRAICLOUD_API_KEY!) })),
 * );
 * ```
 */
export const MiraiCloud = {
  /**
   * Batteries-included platform layer providing `MiraiCloudConfig`,
   * `ZstdDecompressor`, and `SuiStream` (plus future MiraiCloud chain services).
   */
  layer: (
    config: MiraiCloudLayerInput,
  ): Layer.Layer<MiraiCloudConfig | ZstdDecompressor | SuiStream> => {
    const configLayer = MiraiCloudConfig.layer(config);
    const zstdLayer =
      config.zstd !== undefined
        ? ZstdDecompressor.layerCustom(config.zstd)
        : ZstdDecompressor.layerNative;
    const baseLayer = Layer.merge(configLayer, zstdLayer);
    return SuiStream.layerFromPlatform(config.suiStream).pipe(Layer.provideMerge(baseLayer));
  },

  /** Alias for `MiraiCloudConfig.layer(config)`. */
  layerConfig: (config: MiraiCloudConfigInput): Layer.Layer<MiraiCloudConfig> =>
    MiraiCloudConfig.layer(config),
} as const;
