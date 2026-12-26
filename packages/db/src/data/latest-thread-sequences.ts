import { sql } from "drizzle-orm";
import {
  rootConnectionOf,
  type DbConnection,
  type DbQueryConnection,
} from "../connection.js";
import { events } from "../schema.js";
import {
  getDatabaseDataVersion,
  getThreadEventRewriteGeneration,
  isDatabaseDataVersionPinned,
} from "./event-rewrite-generation.js";
import { prepareCachedQuery } from "../connection.js";

interface LatestSequences {
  dataVersion: number;
  byThreadId: Map<string, { generation: number; sequence: number }>;
}

const caches = new WeakMap<DbConnection, LatestSequences>();

const prepareLatestThreadSequences = (db: DbQueryConnection) =>
  db
    .select({
      sequence: sql<number | null>`(
        SELECT MAX(latest.sequence)
        FROM ${events} AS latest INDEXED BY events_thread_sequence_idx
        WHERE latest.thread_id = requested.value
      )`,
      threadId: sql<string>`requested.value`,
    })
    .from(sql`json_each(${sql.placeholder("threadIds")}) AS requested`)
    .prepare();

function readLatestThreadSequences(
  db: DbQueryConnection,
  threadIds: readonly string[],
): Map<string, number> {
  const rows = prepareCachedQuery(db, prepareLatestThreadSequences).all({
    threadIds: JSON.stringify(threadIds),
  });
  return new Map(rows.map((row) => [row.threadId, row.sequence ?? 0]));
}

/**
 * Each thread's newest event sequence. Only threads written to since the last
 * call are read: one index page per thread took 7.8 s for every thread on a
 * cold 50 GB database. Every statement that inserts events must call
 * forgetLatestThreadSequence.
 */
export function getLatestThreadSequences(
  db: DbQueryConnection,
  threadIds: readonly string[],
): Map<string, number> {
  const root = rootConnectionOf(db);
  // A transaction may still roll back, and a read worker cannot see the main
  // connection's writes.
  if (
    root === undefined ||
    root.$client.inTransaction ||
    isDatabaseDataVersionPinned()
  ) {
    return readLatestThreadSequences(db, threadIds);
  }
  const dataVersion = getDatabaseDataVersion(root);
  let cache = caches.get(root);
  if (cache === undefined || cache.dataVersion !== dataVersion) {
    cache = { byThreadId: new Map(), dataVersion };
    caches.set(root, cache);
  }
  const { byThreadId } = cache;
  const stale = threadIds.filter(
    (threadId) =>
      byThreadId.get(threadId)?.generation !==
      getThreadEventRewriteGeneration(threadId),
  );
  if (stale.length > 0) {
    for (const [threadId, sequence] of readLatestThreadSequences(db, stale)) {
      byThreadId.set(threadId, {
        generation: getThreadEventRewriteGeneration(threadId),
        sequence,
      });
    }
  }
  return new Map(
    threadIds.map((threadId) => [
      threadId,
      byThreadId.get(threadId)?.sequence ?? 0,
    ]),
  );
}

export function forgetLatestThreadSequence(
  db: DbQueryConnection,
  threadId: string,
): void {
  const root = rootConnectionOf(db);
  if (root !== undefined) caches.get(root)?.byThreadId.delete(threadId);
}
