/**
 * Typed `Data.TaggedError` hierarchy for `@miraicloud/sdk/sui/stream`.
 *
 * Every failure mode carries a distinct `_tag` so callers can handle errors
 * exhaustively with `Effect.catchTag(...)` and `Stream.catchTag(...)`.
 */

import { Cause, Data, Match, Redacted } from "effect";

/** WebSocket handshake, transport, or send failure. */
export class SuiStreamConnectionError extends Data.TaggedError("SuiStreamConnectionError")<{
  readonly message: string;
  readonly url?: string | undefined;
  readonly code?: number | undefined;
  /** Authenticated transport causes are wrapped in Redacted to keep request credentials out of logs. */
  readonly cause?: unknown;
}> {}

/** Binary frame framing, wire version, channel prefix, flag, or zstd magic violation. */
export class SuiStreamProtocolError extends Data.TaggedError("SuiStreamProtocolError")<{
  readonly message: string;
  readonly channel?: string | undefined;
  readonly detail?: string | undefined;
}> {}

/** Standalone RFC 8878 zstd decompression failure (or missing native/custom zstd backend). */
export class SuiStreamDecompressionError extends Data.TaggedError("SuiStreamDecompressionError")<{
  readonly message: string;
  readonly channel?: string | undefined;
  readonly cause?: unknown;
}> {}

/** Protobuf (`SubscribeCheckpointsResponse`, `SubscribeTransactionsResponse`), BCS (`SignedBlock`), or JSON control decode failure. */
export class SuiStreamDecodeError extends Data.TaggedError("SuiStreamDecodeError")<{
  readonly message: string;
  readonly channel?: string | undefined;
  readonly format: "protobuf" | "bcs" | "json";
  readonly cause?: unknown;
}> {}

/** Server-originated `{ op: "error", code, message }` error frame. */
export class SuiStreamServerError extends Data.TaggedError("SuiStreamServerError")<{
  readonly code: string;
  readonly message: string;
}> {}

/** WebSocket closed unexpectedly by the server or network, or operation attempted on a closed session. */
export class SuiStreamClosedError extends Data.TaggedError("SuiStreamClosedError")<{
  readonly message: string;
  readonly code?: number | undefined;
  readonly reason?: string | undefined;
  readonly wasClean?: boolean | undefined;
}> {}

/** Discriminated union of all typed errors emitted by `SuiStream`. */
export type SuiStreamError =
  | SuiStreamConnectionError
  | SuiStreamProtocolError
  | SuiStreamDecompressionError
  | SuiStreamDecodeError
  | SuiStreamServerError
  | SuiStreamClosedError;

/** Terminal HTTP upgrade (`401`, `403`, `429`) and WebSocket close (`4401`, `4403`, `4429`) codes that must NOT be auto-retried. */
export const NON_RETRYABLE_CLOSE_CODES: ReadonlySet<number> = new Set([401, 403, 429, 4401, 4403, 4429]);

const isInvalidArgument = (cause: unknown): boolean =>
  Cause.isIllegalArgumentError(Redacted.isRedacted(cause) ? Redacted.value(cause) : cause);

/** Whether an error represents a transient transport/disconnect condition eligible for automatic reconnect. */
export const isRetryableError = Match.type<SuiStreamError>().pipe(
  Match.when({ _tag: "SuiStreamConnectionError", cause: isInvalidArgument }, () => false),
  Match.tag(
    "SuiStreamConnectionError",
    "SuiStreamClosedError",
    ({ code }) => code === undefined || !NON_RETRYABLE_CLOSE_CODES.has(code),
  ),
  Match.orElse(() => false),
);
