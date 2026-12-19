/** Subscription parameters and binary messages exchanged on the Sui stream WebSocket. */
import { Effect, type Redacted, Result } from "effect";
import { Url, UrlParams } from "effect/http";
import { type ClientControl, encodeControlFrame, decodeServerControl } from "./control-frame.js";
import { SuiStreamProtocolError } from "./errors.js";
import { type ConnectOptions, type PongEvent, type ServerErrorEvent, type SubscribedEvent } from "./types.js";

export const streamUrl = (
  endpoint: string,
  options?: ConnectOptions,
  queryApiKey?: string | Redacted.Redacted<string>,
) =>
  Url.fromString(endpoint).pipe(
    Result.map(
      Url.modifyUrlParams(
        UrlParams.setAll({
          channels: options?.channels?.join(","),
          non_empty: options?.nonEmpty ? 1 : undefined,
          authors: options?.authors?.length ? options.authors.join(",") : undefined,
          has_events: options?.hasEvents ? 1 : undefined,
          api_key: queryApiKey || undefined,
        }),
      ),
    ),
  );

export type { ClientControl };
export const encodeControl = (msg: ClientControl) => Effect.try(() => encodeControlFrame(msg));

export const decodeControlFrame = (bytes: Uint8Array) =>
  Effect.try({
    try: (): SubscribedEvent | PongEvent | ServerErrorEvent => {
      const msg = decodeServerControl(bytes);
      switch (msg.op) {
        case "subscribed":
          return { _tag: "Subscribed", channels: msg.channels, compression: "zstd" };
        case "error":
          return { _tag: "ServerError", code: msg.code, message: msg.message };
        case "pong":
          return {
            _tag: "Pong",
            ...(msg.id !== undefined ? { id: msg.id } : {}),
            ...(typeof msg.id === "number" ? { ts: msg.id } : {}),
          };
      }
    },
    catch: () => new SuiStreamProtocolError({ message: "invalid server binary control frame" }),
  });
