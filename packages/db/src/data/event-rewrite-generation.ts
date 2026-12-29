import { eq } from "drizzle-orm";
import type { DbConnection, DbQueryConnection } from "../connection.js";
import { threadConversationOutlines } from "../schema.js";

const generationsByThreadId = new Map<string, number>();

export type ConversationOutlineRewrite = "none" | "completed-deltas" | "any";

export interface ConversationOutlineRewriteGenerations {
  all: number;
  exceptCompletedDeltas: number;
  /** Unchanged by pruning, which only touches PRUNABLE_THREAD_EVENT_TYPES. */
  exceptPruning: number;
}

const UNCHANGED_OUTLINE_GENERATIONS: ConversationOutlineRewriteGenerations = {
  all: 0,
  exceptCompletedDeltas: 0,
  exceptPruning: 0,
};
const outlineGenerationsByThreadId = new Map<
  string,
  ConversationOutlineRewriteGenerations
>();

export function getThreadEventRewriteGeneration(threadId: string): number {
  return generationsByThreadId.get(threadId) ?? 0;
}

export function getConversationOutlineRewriteGenerations(
  threadId: string,
): ConversationOutlineRewriteGenerations {
  return (
    outlineGenerationsByThreadId.get(threadId) ?? UNCHANGED_OUTLINE_GENERATIONS
  );
}

export function bumpThreadEventRewriteGeneration(
  db: DbQueryConnection,
  threadId: string,
  outlineRewrite: ConversationOutlineRewrite = "any",
  source: "pruning" | "rewrite" = "rewrite",
): void {
  generationsByThreadId.set(
    threadId,
    getThreadEventRewriteGeneration(threadId) + 1,
  );
  if (outlineRewrite === "none") return;
  db.delete(threadConversationOutlines)
    .where(eq(threadConversationOutlines.threadId, threadId))
    .run();
  const previous = getConversationOutlineRewriteGenerations(threadId);
  outlineGenerationsByThreadId.set(threadId, {
    all: previous.all + 1,
    exceptCompletedDeltas:
      previous.exceptCompletedDeltas + (outlineRewrite === "any" ? 1 : 0),
    exceptPruning:
      previous.exceptPruning +
      (outlineRewrite === "any" && source === "rewrite" ? 1 : 0),
  });
}

export function syncThreadEventRewriteGeneration(
  threadId: string,
  generation: number,
  outlineGenerations: ConversationOutlineRewriteGenerations,
): void {
  generationsByThreadId.set(threadId, generation);
  outlineGenerationsByThreadId.set(threadId, outlineGenerations);
}

export function forgetThreadEventRewriteGenerations(): void {
  generationsByThreadId.clear();
  outlineGenerationsByThreadId.clear();
}

let dataVersionPinned = false;

export function pinDatabaseDataVersion(): void {
  dataVersionPinned = true;
}

export function isDatabaseDataVersionPinned(): boolean {
  return dataVersionPinned;
}

export function getDatabaseDataVersion(db: DbConnection): number {
  if (dataVersionPinned) return 0;
  const version: unknown = db.$client.pragma("data_version", { simple: true });
  if (typeof version !== "number") {
    throw new Error("PRAGMA data_version did not return a number");
  }
  return version;
}
