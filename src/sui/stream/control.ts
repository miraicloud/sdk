/** Subscription parameters and JSON messages exchanged on the Sui stream WebSocket. */
import { Effect, Predicate, type Redacted, Result, Schema, SchemaGetter, Struct } from "effect";
import { Url, UrlParams } from "effect/http";
import { SuiStreamDecodeError, SuiStreamProtocolError } from "./errors.js";
import {
  ALL_CHANNELS,
  type ConnectOptions,
  type PongEvent,
  type ServerErrorEvent,
  type SubscribedEvent,
} from "./types.js";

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

const Channels = Schema.Array(Schema.Literals(ALL_CHANNELS));
const PingId = Schema.Union([Schema.String, Schema.Number]);

const ClientControl = Schema.Union([
  Schema.Struct({
    op: Schema.Literal("subscribe"),
    channels: Channels,
    nonEmpty: Schema.optional(Schema.Boolean),
    authors: Schema.optional(Schema.NullOr(Schema.Array(Schema.Number))),
    hasEvents: Schema.optional(Schema.Boolean),
  }).pipe(Schema.encodeKeys({ nonEmpty: "non_empty", hasEvents: "has_events" })),
  Schema.Struct({
    op: Schema.Literal("unsubscribe"),
    channels: Schema.optional(Channels),
  }),
  Schema.Struct({ op: Schema.Literal("ping"), id: PingId }),
]);

export type ClientControl = typeof ClientControl.Type;
export const encodeControl = Schema.encodeEffect(Schema.fromJsonString(ClientControl));

// Optional server metadata is best-effort. Invalid or absent values use the
// same defaults, while subscription acknowledgments must match the wire format.
const optionalMetadata = <S extends Schema.Constraint>(schema: S) =>
  Schema.optional(schema).pipe(Schema.catchDecoding(() => Effect.succeedNone));

const stringWithFallback = (fallback: string) =>
  Schema.String.pipe(
    Schema.withDecodingDefaultKey(Effect.succeed(fallback)),
    Schema.catchDecoding(() => Effect.succeedSome(fallback)),
  );

const ServerControl = Schema.Union([
  Schema.Struct({
    op: Schema.Literal("subscribed").transform("Subscribed"),
    channels: Channels,
    compression: Schema.Literal("zstd"),
  }),
  Schema.Struct({
    op: Schema.Literal("pong").transform("Pong"),
    id: optionalMetadata(PingId),
    ts: optionalMetadata(Schema.Number),
  }).pipe(
    Schema.decode({
      decode: SchemaGetter.transform((pong) =>
        pong.ts === undefined && Predicate.isNumber(pong.id) ? { ...pong, ts: pong.id } : pong,
      ),
      encode: SchemaGetter.passthrough(),
    }),
  ),
  Schema.Struct({
    op: Schema.Literal("error").transform("ServerError"),
    code: stringWithFallback("SERVER_ERROR"),
    message: stringWithFallback("unknown server error"),
  }),
]);

const parseJson = Schema.decodeEffect(Schema.fromJsonString(Schema.Unknown));
const decodeControl = Schema.decodeUnknownEffect(ServerControl);

/** Parse a server JSON control frame (`subscribed`, `pong`, `error`). */
export const decodeTextFrame = Effect.fn("SuiStream.decodeTextFrame")(function* (
  text: string,
): Effect.fn.Return<
  SubscribedEvent | PongEvent | ServerErrorEvent,
  SuiStreamProtocolError | SuiStreamDecodeError
> {
  const parsed = yield* parseJson(text).pipe(
    Effect.mapError(
      (cause) =>
        new SuiStreamDecodeError({
          message: `failed to parse server JSON control frame: ${cause.message}`,
          format: "json",
          cause,
        }),
    ),
  );
  const frame = yield* decodeControl(parsed).pipe(
    Effect.mapError((cause) => {
      if (!Predicate.isObject(parsed)) {
        return new SuiStreamProtocolError({ message: "server control frame must be a JSON object" });
      }
      return new SuiStreamProtocolError({
        message:
          parsed.op === "subscribed"
            ? `invalid server subscribed frame: ${cause.message}`
            : `unknown server control op "${Predicate.isString(parsed.op) ? parsed.op : typeof parsed.op}"`,
        detail: text,
      });
    }),
  );

  return Struct.renameKeys(frame, { op: "_tag" });
});
