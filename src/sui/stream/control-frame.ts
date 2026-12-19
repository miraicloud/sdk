/** Sui stream controls. Keep the wire layout in sync with both public SDKs. */
import { ALL_CHANNELS as channels, type Channel } from "./types.js";

export const MAX_CONTROL_BYTES = 16 * 1024;
const encoder = new TextEncoder();
const decoder = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });

export type ClientControl =
  | {
      op: "subscribe";
      channels: readonly Channel[];
      nonEmpty?: boolean;
      hasEvents?: boolean;
      authors?: readonly number[] | null;
    }
  | { op: "unsubscribe"; channels?: readonly Channel[] | undefined }
  | { op: "ping"; id?: string | number };

export type ServerControl =
  | { op: "subscribed"; channels: readonly Channel[] }
  | { op: "pong"; id?: string | number }
  | { op: "error"; code: string; message: string };

function check(ok: unknown): asserts ok {
  if (!ok) throw new Error("invalid binary stream control");
}

function mask(names: readonly Channel[]): number {
  check(Array.isArray(names));
  let bits = 0;
  for (const name of names) {
    const i = channels.indexOf(name);
    check(i >= 0);
    bits |= 1 << i;
  }
  return bits;
}

function names(bits: number): Channel[] {
  check(bits <= 15);
  return channels.filter((_, i) => bits & (1 << i));
}

function allocate(n: number) {
  check(n <= MAX_CONTROL_BYTES);
  return new Uint8Array(n);
}

function view(bytes: Uint8Array) {
  return new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
}

export function encodeControlFrame(msg: ClientControl | ServerControl): Uint8Array<ArrayBuffer> {
  switch (msg.op) {
    case "subscribe": {
      check(msg.nonEmpty === undefined || typeof msg.nonEmpty === "boolean");
      check(msg.hasEvents === undefined || typeof msg.hasEvents === "boolean");
      const authors = msg.authors ?? [];
      check(Array.isArray(authors));
      const out = allocate(5 + authors.length * 2);
      out[0] = 0x80;
      out[1] = mask(msg.channels);
      // Presence bits allow a filter to be explicitly cleared or left unchanged.
      out[2] =
        (msg.nonEmpty === undefined ? 0 : msg.nonEmpty ? 5 : 4) |
        (msg.hasEvents === undefined ? 0 : msg.hasEvents ? 10 : 8) |
        (msg.authors === undefined ? 0 : 16);
      const v = view(out);
      v.setUint16(3, authors.length, true);
      for (let i = 0; i < authors.length; i++) {
        const id = authors[i]!;
        check(Number.isInteger(id) && id >= 0 && id <= 65535);
        v.setUint16(5 + 2 * i, id, true);
      }
      return out;
    }
    case "unsubscribe":
      return Uint8Array.of(0x81, msg.channels ? mask(msg.channels) : 15);
    case "subscribed":
      return Uint8Array.of(0x83, mask(msg.channels));
    case "ping":
    case "pong": {
      const op = msg.op === "ping" ? 0x82 : 0x84;
      if (msg.id === undefined) return Uint8Array.of(op);
      if (typeof msg.id === "string") {
        const id = encoder.encode(msg.id);
        const out = allocate(2 + id.length);
        out.set([op, 2]);
        out.set(id, 2);
        return out;
      }
      check(Number.isFinite(msg.id));
      const out = allocate(10);
      out.set([op, 1]);
      view(out).setFloat64(2, msg.id, true);
      return out;
    }
    case "error": {
      const code = encoder.encode(msg.code);
      const message = encoder.encode(msg.message);
      check(code.length > 0 && code.length <= 255);
      const out = allocate(2 + code.length + message.length);
      out.set([0x85, code.length]);
      out.set(code, 2);
      out.set(message, 2 + code.length);
      return out;
    }
  }
}

function echo(b: Uint8Array) {
  if (b.length === 1) return {};
  if (b[1] === 2) return { id: decoder.decode(b.subarray(2)) };
  check(b[1] === 1 && b.length === 10);
  const id = view(b).getFloat64(2, true);
  check(Number.isFinite(id));
  return { id };
}

export function decodeClientControl(b: Uint8Array): ClientControl {
  check(b.length <= MAX_CONTROL_BYTES);
  if (b[0] === 0x82) return { op: "ping", ...echo(b) };
  if (b[0] === 0x81 && b.length === 2) return { op: "unsubscribe", channels: names(b[1]!) };
  check(b[0] === 0x80 && b.length >= 5);
  const flags = b[2]!;
  const v = view(b);
  const count = v.getUint16(3, true);
  // Reject reserved flags and value bits without the corresponding update bit.
  check(flags < 32 && (!(flags & 1) || flags & 4) && (!(flags & 2) || flags & 8));
  check(b.length === 5 + count * 2 && (!count || flags & 16));
  return {
    op: "subscribe",
    channels: names(b[1]!),
    ...(flags & 4 ? { nonEmpty: !!(flags & 1) } : {}),
    ...(flags & 8 ? { hasEvents: !!(flags & 2) } : {}),
    ...(flags & 16 ? { authors: Array.from({ length: count }, (_, i) => v.getUint16(5 + 2 * i, true)) } : {}),
  };
}

export function decodeServerControl(b: Uint8Array): ServerControl {
  check(b.length <= MAX_CONTROL_BYTES);
  if (b[0] === 0x83 && b.length === 2) return { op: "subscribed", channels: names(b[1]!) };
  if (b[0] === 0x84) return { op: "pong", ...echo(b) };
  const n = b[1]!;
  check(b[0] === 0x85 && n > 0 && n + 2 <= b.length);
  return {
    op: "error",
    code: decoder.decode(b.subarray(2, 2 + n)),
    message: decoder.decode(b.subarray(2 + n)),
  };
}
