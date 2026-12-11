// Cursor's account history call returns an empty page for recent Grok Build runs.
// The SDK still stores each run's token totals on disk, so Usage counts those
// runs when the account history does not already include them.

import type {
  ProviderUsageScan,
  UsageRecord,
  UsageSpeed,
} from "@t3tools/provider-core/server/usage";
import { tokenCount } from "@t3tools/provider-core/server/usage";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as PlatformError from "effect/PlatformError";
import * as NodeSqlite from "node:sqlite";

import { cursorRateModel } from "./accountUsage.ts";

/** Remote events and the local run that produced them can differ by this much. */
export const CURSOR_LOCAL_REMOTE_OVERLAP_MS = 60_000;

const UNREADABLE_DATABASE = "A local Cursor usage database could not be read.";

export function cursorSdkTimestampMs(value: unknown): number | null {
  if (typeof value === "bigint") return cursorSdkTimestampMs(Number(value));
  if (typeof value === "number" && Number.isFinite(value)) {
    const millis = Math.abs(value) > 10_000_000_000 ? value : value * 1000;
    return Number.isFinite(millis) ? Math.trunc(millis) : null;
  }
  if (typeof value !== "string" || value.trim() === "") return null;
  const text = value.trim();
  if (/^-?\d+(\.\d+)?$/.test(text)) return cursorSdkTimestampMs(Number(text));
  const parsed = Date.parse(text);
  return Number.isNaN(parsed) ? null : parsed;
}

function cursorSdkText(value: unknown): string {
  if (typeof value === "string") return value;
  if (value instanceof Uint8Array) return new TextDecoder().decode(value);
  return "";
}

function cursorSdkFast(value: unknown): boolean {
  if (Array.isArray(value)) return value.some(cursorSdkFast);
  if (typeof value !== "object" || value === null) return false;
  const record = value as Record<string, unknown>;
  if (record.id === "fast" && (record.value === true || record.value === "true")) return true;
  if (record.fast === true || record.fastMode === true) return true;
  return Object.values(record).some(cursorSdkFast);
}

export function cursorSdkSpeed(model: string, modelParamsJson: unknown): UsageSpeed {
  if (model.endsWith("-fast")) return "fast";
  const params = cursorSdkText(modelParamsJson).trim();
  if (params === "") return "standard";
  try {
    return cursorSdkFast(JSON.parse(params)) ? "fast" : "standard";
  } catch {
    return "standard";
  }
}

export function cursorSdkRunRecord(row: {
  readonly runId: unknown;
  readonly agentId: unknown;
  readonly model: unknown;
  readonly modelParamsJson: unknown;
  readonly usageJson: unknown;
  readonly startedAt: unknown;
  readonly createdAt: unknown;
}): UsageRecord | null {
  const runId = cursorSdkText(row.runId).trim();
  const timestampMs = cursorSdkTimestampMs(row.startedAt) ?? cursorSdkTimestampMs(row.createdAt);
  const usageJson = cursorSdkText(row.usageJson);
  if (runId === "" || timestampMs === null || usageJson.trim() === "") return null;
  let usage: unknown;
  try {
    usage = JSON.parse(usageJson);
  } catch {
    return null;
  }
  if (typeof usage !== "object" || usage === null || Array.isArray(usage)) return null;
  const fields = usage as Record<string, unknown>;
  const inputTokens = tokenCount(fields.inputTokens);
  const cachedInputTokens = tokenCount(fields.cacheReadTokens);
  const cacheCreationTokens = tokenCount(fields.cacheWriteTokens);
  const outputTokens = tokenCount(fields.outputTokens);
  // inputTokens already includes cache reads and cache writes.
  const uncachedInputTokens = Math.max(0, inputTokens - cachedInputTokens - cacheCreationTokens);
  if (uncachedInputTokens + cachedInputTokens + cacheCreationTokens + outputTokens === 0) {
    return null;
  }
  const model = cursorSdkText(row.model).trim() || "default";
  return {
    provider: "cursor",
    timestampMs,
    model,
    rateModel: cursorRateModel(model),
    sessionId: cursorSdkText(row.agentId),
    totals: {
      uncachedInputTokens,
      cachedInputTokens,
      cacheCreationTokens,
      outputTokens,
      reasoningTokens: Math.min(tokenCount(fields.reasoningTokens), outputTokens),
    },
    reportedCostUsd: null,
    speed: cursorSdkSpeed(model, row.modelParamsJson),
    dedupeKey: `cursor-sdk:${runId}`,
  };
}

export function newestCursorTimestampMs(
  sources: ReadonlyArray<Pick<ProviderUsageScan, "files">>,
): number | null {
  let newest: number | null = null;
  for (const source of sources) {
    if (source.files === null) continue;
    for (const file of source.files) {
      for (const record of file.records) {
        if (newest === null || record.timestampMs > newest) newest = record.timestampMs;
      }
    }
  }
  return newest;
}

/** A local run at or before the newest account event is already in that history. */
export function cursorLocalRunIsNew(timestampMs: number, remoteNewestMs: number | null): boolean {
  return remoteNewestMs === null || timestampMs > remoteNewestMs + CURSOR_LOCAL_REMOTE_OVERLAP_MS;
}

const missingTable = (error: unknown) =>
  error instanceof Error && /no such table/i.test(error.message);

const readDatabase = (databasePath: string) =>
  Effect.sync(() => {
    let database: NodeSqlite.DatabaseSync | undefined;
    try {
      database = new NodeSqlite.DatabaseSync(databasePath, { readOnly: true });
      database.exec("PRAGMA busy_timeout = 100");
      const rows = database
        .prepare(
          `SELECT run_id, agent_id, model, model_params_json, usage_json, started_at, created_at
           FROM runs
           WHERE usage_json IS NOT NULL AND usage_json != ''`,
        )
        .all();
      const records: UsageRecord[] = [];
      for (const row of rows) {
        if (typeof row !== "object" || row === null) continue;
        const fields = row as Record<string, unknown>;
        const record = cursorSdkRunRecord({
          runId: fields.run_id,
          agentId: fields.agent_id,
          model: fields.model,
          modelParamsJson: fields.model_params_json,
          usageJson: fields.usage_json,
          startedAt: fields.started_at,
          createdAt: fields.created_at,
        });
        if (record !== null) records.push(record);
      }
      return { records, unreadable: false };
    } catch (error) {
      if (missingTable(error)) return { records: [] as UsageRecord[], unreadable: false };
      return { records: [] as UsageRecord[], unreadable: true };
    } finally {
      database?.close();
    }
  });

const listDirectory = (fileSystem: FileSystem.FileSystem, directory: string) =>
  fileSystem.readDirectory(directory).pipe(
    Effect.map((names) => ({ names, missing: false, unreadable: false })),
    Effect.catch((error) =>
      Effect.succeed(
        PlatformError.isPlatformError(error) && error.reason._tag === "NotFound"
          ? { names: [] as ReadonlyArray<string>, missing: true, unreadable: false }
          : { names: [] as ReadonlyArray<string>, missing: false, unreadable: true },
      ),
    ),
  );

export const readCursorLocalSdkUsage = Effect.fn("readCursorLocalSdkUsage")(function* (input: {
  readonly home: string;
  readonly windowStartMs: number;
  readonly remoteNewestMs: number | null;
}) {
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const projectsDir = path.join(input.home, ".cursor", "projects");
  const projects = yield* listDirectory(fileSystem, projectsDir);
  if (projects.missing) return [] satisfies ReadonlyArray<ProviderUsageScan>;

  const records: UsageRecord[] = [];
  const seen = new Set<string>();
  let unreadable = projects.unreadable;
  for (const projectName of projects.names) {
    const storesDir = path.join(projectsDir, projectName, "sdk-agent-store");
    const stores = yield* listDirectory(fileSystem, storesDir);
    if (stores.missing) continue;
    unreadable ||= stores.unreadable;
    for (const storeName of stores.names) {
      const databasePath = path.join(storesDir, storeName, "index.db");
      if (!(yield* fileSystem.exists(databasePath))) continue;
      const read = yield* readDatabase(databasePath);
      unreadable ||= read.unreadable;
      for (const record of read.records) {
        if (record.timestampMs < input.windowStartMs) continue;
        if (!cursorLocalRunIsNew(record.timestampMs, input.remoteNewestMs)) continue;
        if (record.dedupeKey === null || seen.has(record.dedupeKey)) continue;
        seen.add(record.dedupeKey);
        records.push(record);
      }
    }
  }

  if (records.length === 0 && !unreadable) return [];
  return [
    {
      dir: projectsDir,
      files: [
        {
          path: path.join(projectsDir, "sdk-agent-store"),
          records,
        },
      ],
      ...(unreadable
        ? { status: "partial" as const, message: UNREADABLE_DATABASE }
        : { status: "ok" as const }),
    },
  ] satisfies ReadonlyArray<ProviderUsageScan>;
});
