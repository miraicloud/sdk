/** Adapt the SDK's injectable WebSocket factory and transport errors to Effect Socket. */
import {
  Array as Arr,
  Cause,
  Duration,
  Effect,
  Exit,
  Function,
  Iterable,
  MutableRef,
  Option,
  pipe,
  Predicate,
  Redacted,
  Schema,
  Scope,
  Semaphore,
  Stream,
  String as Str,
} from "effect";
import { Url, UrlParams } from "effect/http";
import { Socket } from "effect/socket";
import { asBytes } from "../../internal/bytes.js";
import {
  makeDefaultWebSocketFactory,
  shouldUseQueryApiKey,
  type SuiStreamConfigShape,
  type WebSocketEventLike,
} from "./config.js";
import { type ClientControl, encodeControl, streamUrl } from "./control.js";
import { SuiStreamClosedError, SuiStreamConnectionError } from "./errors.js";
import type { ConnectOptions } from "./types.js";

const HTTP_STATUS_RE = /(?:status(?:\s+code)?|server\s+response|HTTP)[:\s]+([1-5]\d{2})\b/i;
const isHttpStatus = Schema.is(Schema.Int.check(Schema.isBetween({ minimum: 100, maximum: 599 })));

const httpStatus = (cause: unknown, message: string): number | undefined => {
  // Runtimes put upgrade failures on the event, its nested error, or just in the message.
  const seen = new WeakSet<object>();
  const errors = Iterable.unfold(cause, (error) => {
    if (!Predicate.isObject(error) || seen.has(error)) return Option.none();
    seen.add(error);
    return Option.some([error, error.error] as const);
  });
  return pipe(
    Iterable.flatMap(errors, (error) => [error.status, error.statusCode]),
    Iterable.findFirst(isHttpStatus),
    Option.orElse(() => Option.map(Str.match(message, HTTP_STATUS_RE), (match) => Number(match[1]))),
    Option.getOrUndefined,
  );
};

const errorMessage = (cause: unknown): string => {
  if (Predicate.isString(cause)) return cause;
  if (Predicate.isObject(cause)) {
    if (Predicate.isString(cause.message) && cause.message !== "") return cause.message;
    if (Predicate.isError(cause.error)) return cause.error.message;
  }
  return "WebSocket transport error";
};

const encodeSecret = Schema.encodeOption(Schema.StringFromUriComponent);
const scrub = (text: string, secret: string): string =>
  secret === ""
    ? text
    : Arr.reduce(
        Arr.dedupe([
          secret,
          Option.getOrElse(encodeSecret(secret), () => secret),
          UrlParams.toString({ api_key: secret }).slice("api_key=".length),
        ]),
        text,
        (message, value) => Str.replaceAll(message, value, "<redacted>"),
      );

const releaseSocket = (ws: Socket.WebSocketLike, exit: Exit.Exit<unknown, unknown>) =>
  Effect.try(() => {
    if (ws.readyState > 1) return;
    const close =
      Exit.isSuccess(exit) && Socket.isCloseEvent(exit.value)
        ? exit.value
        : new Socket.CloseEvent(1000, "scope closed");
    ws.close(close.code, close.reason);
  }).pipe(Effect.ignore);

// The SDK also accepts custom sockets with read-only binaryType, arbitrary byte
// views and Blob frames. Socket reads Blobs asynchronously in its event listener,
// which can reorder them with text or close events. Queue a unique byte view in
// the same position and materialize its Blob only when the stream pulls it.
const adaptSocket = Effect.fnUntraced(function* (ws: Socket.WebSocketLike) {
  yield* Effect.try(() => {
    if ("binaryType" in ws) ws.binaryType = "arraybuffer";
  }).pipe(Effect.ignore);
  const blobs = new WeakMap<Uint8Array, Blob>();
  const closed = MutableRef.make<WebSocketEventLike | undefined>(undefined);
  type Listener = (event: Socket.WebSocketEvent) => void;

  // The same listener identity must be used for registration and removal.
  const message = Function.memoize((listener: Listener) => ({ data }: WebSocketEventLike) => {
    if (Predicate.isString(data)) {
      listener({ data });
    } else if (typeof Blob !== "undefined" && data instanceof Blob) {
      const frame = new Uint8Array(0);
      blobs.set(frame, data);
      listener({ data: frame });
    } else {
      const bytes = asBytes(data);
      if (Option.isSome(bytes)) listener({ data: bytes.value });
    }
  });
  // SocketCloseError carries code and reason, but the SDK also exposes wasClean.
  const close = Function.memoize((listener: Listener) => (event: WebSocketEventLike) => {
    MutableRef.set(closed, event);
    listener(event);
  });
  const adapt = (type: string, listener: Listener) =>
    type === "message" ? message(listener) : type === "close" ? close(listener) : listener;

  const transport: Socket.WebSocketLike = {
    get readyState() {
      return ws.readyState;
    },
    send: ws.send.bind(ws),
    close: ws.close.bind(ws),
    addEventListener: (type, listener) => ws.addEventListener(type, adapt(type, listener)),
    removeEventListener: (type, listener) => ws.removeEventListener(type, adapt(type, listener)),
  };
  return { transport, closed, blobs };
});

export const openSocket = Effect.fnUntraced(function* (
  config: SuiStreamConfigShape,
  options?: ConnectOptions,
) {
  const scope = yield* Effect.scope;
  const apiKey = Redacted.value(config.apiKey);
  const query = shouldUseQueryApiKey(config);
  const headers: Readonly<Record<string, string>> =
    apiKey && !query ? { Authorization: `Bearer ${apiKey}` } : {};
  // Raw errors and CloseEvents may contain the request URL or authorization headers.
  // Redact the nested cause too, since Effect's Cause.pretty renders the whole chain.
  const protect = (cause: unknown) =>
    apiKey && cause !== undefined && !Redacted.isRedacted(cause) ? Redacted.make(cause) : cause;

  const url = yield* Effect.fromResult(
    streamUrl(config.endpoint, options, query && apiKey ? config.apiKey : undefined),
  ).pipe(
    Effect.mapError(
      (cause) =>
        new SuiStreamConnectionError({ message: "invalid WebSocket endpoint", cause: protect(cause) }),
    ),
  );
  const safeUrl = Url.modifyUrlParams(url, UrlParams.remove("api_key")).href;
  const connectionError =
    (prefix: string, handshake = false) =>
    (cause: unknown) => {
      const message = errorMessage(cause);
      return new SuiStreamConnectionError({
        message: prefix + scrub(message, apiKey),
        url: safeUrl,
        code: handshake ? httpStatus(cause, message) : undefined,
        cause: protect(cause),
      });
    };

  const factory =
    config.webSocketFactory ??
    Option.match(yield* Effect.serviceOption(Socket.WebSocketConstructor), {
      onNone: () => makeDefaultWebSocketFactory(config.authMode),
      onSome: (make) => (endpoint: string) => make(endpoint, query || !apiKey ? undefined : { headers }),
    });
  const failed = connectionError("failed to create WebSocket connection: ", true);
  const ws = yield* Effect.acquireRelease(
    Effect.gen(function* () {
      const result = yield* Effect.try({
        try: () => factory(url.href, { headers }),
        catch: failed,
      });
      if (!Predicate.isPromiseLike(result)) return result;
      // A pending custom factory cannot be cancelled. If interrupted, release
      // its eventual socket without holding the caller's scope open.
      const pending = Effect.tryPromise({ try: () => result, catch: failed });
      return yield* Effect.interruptible(pending).pipe(
        Effect.onInterrupt(() =>
          pending.pipe(
            Effect.flatMap((late) => releaseSocket(late, Exit.void)),
            Effect.ignore,
            Effect.forkDetach,
          ),
        ),
      );
    }),
    releaseSocket,
  );

  const { transport, closed, blobs } = yield* adaptSocket(ws);
  const socket = yield* Socket.fromWebSocket(Effect.succeed(transport), {
    disableReconnects: true,
    openTimeout: Duration.infinity,
  });
  const reader = yield* socket.reader.pipe(
    Effect.mapError(({ reason }) => {
      if (reason._tag !== "SocketCloseError") {
        return connectionError("WebSocket handshake failed: ", true)(reason.cause);
      }
      return new SuiStreamConnectionError({
        message: scrub(`WebSocket closed during handshake (code ${reason.message})`, apiKey),
        url: safeUrl,
        code: reason.code,
        cause: protect(closed.current),
      });
    }),
  );
  const writer = yield* socket.writer.pipe(
    Effect.mapError(({ reason }) => connectionError("failed to acquire WebSocket writer: ")(reason)),
  );

  // A Socket reader has a single pending pull. Serialize consumers of the same session.
  const reads = yield* Semaphore.make(1);
  const pull = reads.withPermit(reader.pull).pipe(
    Effect.mapError(({ reason }) => {
      if (reason._tag !== "SocketCloseError") return connectionError("")(reason.cause);
      // Closing the reader scope wakes pending pulls after buffered frames drain.
      if (scope.state._tag === "Closed" && !closed.current) return Cause.Done();
      const detail = reason.closeReason && scrub(reason.closeReason, apiKey);
      return new SuiStreamClosedError({
        message: `SuiStream WebSocket closed (code ${reason.code})${detail ? `: ${detail}` : ""}`,
        code: reason.code,
        reason: detail,
        wasClean: closed.current?.wasClean,
      });
    }),
  );

  const sendFailed = connectionError("failed to send WebSocket control message: ");
  const send = Effect.fnUntraced(function* (payload: ClientControl) {
    if (scope.state._tag === "Closed" || ws.readyState !== 1) {
      return yield* new SuiStreamClosedError({
        message: "cannot send control message: SuiStream WebSocket is not open",
      });
    }
    const message = yield* encodeControl(payload).pipe(Effect.mapError(sendFailed));
    yield* writer
      .write(message)
      .pipe(
        Effect.mapError(({ reason }) =>
          sendFailed(reason._tag === "SocketWriteError" ? reason.cause : reason),
        ),
      );
  });

  const frames = Stream.fromPull(Effect.succeed(pull)).pipe(
    Stream.mapEffect((frame) => {
      const blob = typeof frame === "string" ? undefined : blobs.get(frame);
      return blob === undefined
        ? Effect.succeed(frame)
        : Effect.tryPromise({
            try: () => blob.arrayBuffer(),
            catch: connectionError("failed to read binary WebSocket Blob: "),
          }).pipe(Effect.map((buffer) => new Uint8Array(buffer)));
    }),
  );
  return { frames, send };
});
