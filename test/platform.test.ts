/**
 * Platform-level tests for `@miraicloud/sdk`: `MiraiCloudConfig`, `deriveWsBaseUrl`,
 * `SuiStreamConfig.fromPlatform`, `MiraiCloud.layer`, shared `ZstdDecompressor`,
 * and subpath exports.
 */

import { describe, expect, test } from "bun:test";
import { Effect, Layer, Redacted, Stream } from "effect";
import * as ConfigSubpath from "../src/config.js";
import * as RootSdk from "../src/index.js";
import {
  DEFAULT_BASE_URL,
  DEFAULT_WS_BASE_URL,
  deriveWsBaseUrl,
  MiraiCloud,
  MiraiCloudConfig,
  Sui,
  SuiStream,
  SuiStreamConfig,
  ZstdDecompressor,
  ZstdError,
} from "../src/index.js";
import * as SuiSubpath from "../src/sui/index.js";
import * as SuiStreamSubpath from "../src/sui/stream/index.js";
import * as ZstdSubpath from "../src/zstd.js";

describe("MiraiCloud platform config & URL helpers", () => {
  test("deriveWsBaseUrl converts http(s) to ws(s) and trims trailing slashes", () => {
    expect(DEFAULT_BASE_URL).toBe("https://api.mirai.cloud");
    expect(DEFAULT_WS_BASE_URL).toBe("wss://api.mirai.cloud");
    expect(deriveWsBaseUrl("https://api.mirai.cloud")).toBe("wss://api.mirai.cloud");
    expect(deriveWsBaseUrl("https://api.mirai.cloud/")).toBe("wss://api.mirai.cloud");
    expect(deriveWsBaseUrl("https://api.mirai.cloud///")).toBe("wss://api.mirai.cloud");
    expect(deriveWsBaseUrl("http://127.0.0.1:8080/")).toBe("ws://127.0.0.1:8080");
    expect(deriveWsBaseUrl("wss://custom.mirai.cloud/")).toBe("wss://custom.mirai.cloud");
    expect(deriveWsBaseUrl("ws://localhost:9000/")).toBe("ws://localhost:9000");
  });

  test("MiraiCloudConfig.layer applies defaults and derives wsBaseUrl from baseUrl unless overridden", async () => {
    const defaultCfg = await Effect.runPromise(
      Effect.gen(function* () {
        return yield* MiraiCloudConfig;
      }).pipe(Effect.provide(MiraiCloudConfig.layer({ apiKey: Redacted.make("mc1_default") }))),
    );
    expect(Redacted.value(defaultCfg.apiKey)).toBe("mc1_default");
    expect(defaultCfg.baseUrl).toBe("https://api.mirai.cloud");
    expect(defaultCfg.wsBaseUrl).toBe("wss://api.mirai.cloud");

    const derivedCfg = await Effect.runPromise(
      Effect.gen(function* () {
        return yield* MiraiCloudConfig;
      }).pipe(
        Effect.provide(
          MiraiCloud.layerConfig({
            apiKey: Redacted.make("mc1_local"),
            baseUrl: "http://127.0.0.1:8787/",
          }),
        ),
      ),
    );
    expect(derivedCfg.baseUrl).toBe("http://127.0.0.1:8787");
    expect(derivedCfg.wsBaseUrl).toBe("ws://127.0.0.1:8787");

    const explicitWsCfg = await Effect.runPromise(
      Effect.gen(function* () {
        return yield* MiraiCloudConfig;
      }).pipe(
        Effect.provide(
          MiraiCloudConfig.layer({
            apiKey: Redacted.make("mc1_explicit"),
            baseUrl: "https://api.mirai.cloud/",
            wsBaseUrl: "wss://ws.mirai.cloud/",
          }),
        ),
      ),
    );
    expect(explicitWsCfg.baseUrl).toBe("https://api.mirai.cloud");
    expect(explicitWsCfg.wsBaseUrl).toBe("wss://ws.mirai.cloud");
  });

  test("SuiStreamConfig.fromPlatform derives endpoint and inherits apiKey from MiraiCloudConfig", async () => {
    const derived = await Effect.runPromise(
      Effect.gen(function* () {
        return yield* SuiStreamConfig;
      }).pipe(
        Effect.provide(
          SuiStreamConfig.fromPlatform().pipe(
            Layer.provide(
              MiraiCloudConfig.layer({
                apiKey: Redacted.make("mc1_platform_key"),
                baseUrl: "https://staging.mirai.cloud/",
              }),
            ),
          ),
        ),
      ),
    );
    expect(Redacted.value(derived.apiKey)).toBe("mc1_platform_key");
    expect(derived.endpoint).toBe("wss://staging.mirai.cloud/v1/sui/mainnet/stream");

    const overridden = await Effect.runPromise(
      Effect.gen(function* () {
        return yield* SuiStreamConfig;
      }).pipe(
        Effect.provide(
          SuiStreamConfig.fromPlatform({
            endpoint: "ws://127.0.0.1:9999/custom",
            authMode: "query",
          }).pipe(
            Layer.provide(MiraiCloudConfig.layer({ apiKey: Redacted.make("mc1_override") })),
          ),
        ),
      ),
    );
    expect(Redacted.value(overridden.apiKey)).toBe("mc1_override");
    expect(overridden.endpoint).toBe("ws://127.0.0.1:9999/custom");
    expect(overridden.authMode).toBe("query");
  });
});

describe("Shared ZstdDecompressor & MiraiCloud.layer integration", () => {
  test("ZstdDecompressor round-trips payloads and emits typed ZstdError on failure", async () => {
    const raw = new TextEncoder().encode("mirai.cloud shared zstd");
    const compressed = Bun.zstdCompressSync(raw);

    const out = await Effect.runPromise(
      ZstdDecompressor.use((z) => z.decompress(compressed, "unit")).pipe(
        Effect.provide(ZstdDecompressor.layerNative),
      ),
    );
    expect(new TextDecoder().decode(out)).toBe("mirai.cloud shared zstd");

    const err = await Effect.runPromise(
      ZstdDecompressor.use((z) => z.decompress(new Uint8Array([1, 2, 3, 4]), "bad_ctx")).pipe(
        Effect.provide(ZstdDecompressor.layerNative),
        Effect.catchTag("ZstdError", (e) => Effect.succeed(e)),
      ),
    );
    expect(err).toBeInstanceOf(ZstdError);
    if (err instanceof ZstdError) {
      expect(err._tag).toBe("ZstdError");
      expect(err.context).toBe("bad_ctx");
    }
  });

  test("custom zstd decoders run lazily and preserve typed failures from async plugins", async () => {
    const bytes = new Uint8Array([1, 2]);
    let calls = 0;
    const decoder = Effect.runSync(
      Effect.service(ZstdDecompressor).pipe(
        Effect.provide(
          ZstdDecompressor.layerCustom((input) => {
            calls++;
            return input;
          }),
        ),
      ),
    );
    const decode = decoder.decompress(bytes);
    expect(calls).toBe(0);
    expect(Effect.runSync(decode)).toBe(bytes);
    expect(Effect.runSync(decode)).toBe(bytes);
    expect(calls).toBe(2);

    const cause = new Error("decoder failed");
    const error = await Effect.runPromise(
      ZstdDecompressor.use((z) => z.decompress(bytes, "custom")).pipe(
        Effect.provide(
          ZstdDecompressor.layerCustom(async () => {
            throw cause;
          }),
        ),
        Effect.flip,
      ),
    );
    expect(error).toBeInstanceOf(ZstdError);
    expect(error.context).toBe("custom");
    expect(error.cause).toBe(cause);
  });

  test("MiraiCloud.layer provides MiraiCloudConfig, ZstdDecompressor, and SuiStream wired to baseUrl", async () => {
    const seenPaths: string[] = [];
    const seenAuth: (string | null)[] = [];

    const server = Bun.serve<{ url: string }>({
      port: 0,
      fetch(req, srv) {
        seenPaths.push(new URL(req.url).pathname);
        seenAuth.push(req.headers.get("authorization"));
        if (srv.upgrade(req, { data: { url: req.url } })) return;
        return new Response("upgrade required", { status: 426 });
      },
      websocket: {
        open(ws) {
          ws.send(
            JSON.stringify({
              op: "subscribed",
              channels: ["certified_checkpoints"],
              compression: "zstd",
            }),
          );
        },
        message() {},
      },
    });

    try {
      const result = await Effect.runPromise(
        Effect.gen(function* () {
          const cfg = yield* MiraiCloudConfig;
          const zstd = yield* ZstdDecompressor;
          const sui = yield* SuiStream;

          const roundTripped = yield* zstd.decompress(
            Bun.zstdCompressSync(new TextEncoder().encode("ok")),
          );
          const events = yield* sui
            .stream({ channels: ["certified_checkpoints"] })
            .pipe(Stream.take(1), Stream.runCollect);

          return {
            wsBaseUrl: cfg.wsBaseUrl,
            roundTripped: new TextDecoder().decode(roundTripped),
            firstEvent: [...events][0],
          };
        }).pipe(
          Effect.provide(
            MiraiCloud.layer({
              apiKey: Redacted.make("mc1_unified_layer"),
              baseUrl: `http://127.0.0.1:${server.port}/`,
            }),
          ),
        ),
      );

      expect(result.wsBaseUrl).toBe(`ws://127.0.0.1:${server.port}`);
      expect(result.roundTripped).toBe("ok");
      expect(result.firstEvent).toEqual({
        _tag: "Subscribed",
        channels: ["certified_checkpoints"],
        compression: "zstd",
      });
      expect(seenPaths).toEqual(["/v1/sui/mainnet/stream"]);
      expect(seenAuth).toEqual(["Bearer mc1_unified_layer"]);
    } finally {
      server.stop(true);
    }
  });

  test("subpath modules share identical service tags and exports", () => {
    expect(RootSdk.MiraiCloudConfig).toBe(ConfigSubpath.MiraiCloudConfig);
    expect(RootSdk.deriveWsBaseUrl).toBe(ConfigSubpath.deriveWsBaseUrl);
    expect(RootSdk.ZstdDecompressor).toBe(ZstdSubpath.ZstdDecompressor);
    expect(RootSdk.ZstdError).toBe(ZstdSubpath.ZstdError);
    expect(SuiStreamSubpath.ZstdDecompressor).toBe(ZstdSubpath.ZstdDecompressor);
    expect(RootSdk.SuiStream).toBe(SuiStreamSubpath.SuiStream);
    expect(Sui.SuiStream).toBe(SuiStreamSubpath.SuiStream);
    expect(Sui.Stream.SuiStream).toBe(SuiStreamSubpath.SuiStream);
    expect(SuiSubpath.SuiStream).toBe(SuiStreamSubpath.SuiStream);
    expect(SuiSubpath.Stream.SuiStreamConfig).toBe(SuiStreamSubpath.SuiStreamConfig);
  });
});
