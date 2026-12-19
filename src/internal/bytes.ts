import { Match, Predicate } from "effect";

/** Preserve view boundaries when a runtime supplies a Buffer, DataView, or another typed array. */
export const asBytes = Match.type<unknown>().pipe(
  Match.when(Predicate.isUint8Array, (bytes) => bytes),
  Match.when(Match.instanceOf(ArrayBuffer), (buffer) => new Uint8Array(buffer)),
  Match.when(ArrayBuffer.isView, (view) => new Uint8Array(view.buffer, view.byteOffset, view.byteLength)),
  Match.option,
);
