import { Array as Arr, Iterable } from "effect";
import type { ExecutedEventItem, ExecutedTxBatchEvent } from "./types.js";

/** Keep large event batches lazy so the stream can pull them in chunks. */
export const executedEventItems = (batch: ExecutedTxBatchEvent): Iterable<ExecutedEventItem> =>
  Iterable.flatMap(batch.transactions, (tx) => {
    const { transaction } = tx;
    if (transaction === undefined) return Iterable.empty();
    return Iterable.map(tx.events, (event, i) => ({
      checkpoint: tx.checkpoint,
      watermarkCheckpoint: tx.watermarkCheckpoint,
      txDigest: tx.digest,
      get txDigestHex() { return tx.digestHex; },
      eventIndex: event.eventIndex ?? i,
      event,
      transaction,
    }));
  });

/** Flatten all Move events emitted across an `ExecutedTxBatchEvent` (skipping watermark ticks and zero-event txs). */
export const flattenExecutedEvents = (batch: ExecutedTxBatchEvent): ReadonlyArray<ExecutedEventItem> =>
  Arr.fromIterable(executedEventItems(batch));
