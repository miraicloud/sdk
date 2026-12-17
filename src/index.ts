/**
 * `@miraicloud/sdk`: Official Effect v4 TypeScript SDK for mirai.cloud.
 *
 * Provides shared platform configuration (`MiraiCloud`, `MiraiCloudConfig`),
 * shared `ZstdDecompressor`, and modular chain/product namespaces (`Sui`).
 */

export {
  DEFAULT_BASE_URL,
  DEFAULT_WS_BASE_URL,
  deriveWsBaseUrl,
  MiraiCloudConfig,
  type MiraiCloudConfigInput,
  type MiraiCloudConfigShape,
} from "./config.js";
export { MiraiCloud, type MiraiCloudLayerInput } from "./platform.js";
export {
  ZstdDecompressor,
  ZstdError,
  type ZstdDecompressFn,
  type ZstdDecompressorShape,
} from "./zstd.js";
export * as Sui from "./sui/index.js";
export { SuiStream, SuiStreamConfig } from "./sui/stream/index.js";
