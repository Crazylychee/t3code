import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import { ProviderInstanceId } from "@t3tools/contracts";
import * as TestProviderHost from "@t3tools/provider-testing/TestProviderHost";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as NodeSqlite from "node:sqlite";

import * as CursorAccountReader from "./CursorAccountReader.ts";
import * as CursorUsageAccounts from "./CursorUsageAccounts.ts";
import {
  CURSOR_LOCAL_REMOTE_OVERLAP_MS,
  cursorLocalRunIsNew,
  cursorSdkRunRecord,
} from "./localSdkUsage.ts";

const usageJson = JSON.stringify({
  inputTokens: 1_000,
  cacheReadTokens: 700,
  cacheWriteTokens: 50,
  outputTokens: 80,
  reasoningTokens: 30,
});

const writeStore = (
  home: string,
  path: Path.Path,
  fileSystem: FileSystem.FileSystem,
  runs: ReadonlyArray<{
    readonly id: string;
    readonly model: string;
    readonly at: string;
    readonly params?: string;
  }>,
) =>
  Effect.gen(function* () {
    const directory = path.join(home, ".cursor", "projects", "demo", "sdk-agent-store", "store");
    yield* fileSystem.makeDirectory(directory, { recursive: true });
    const databasePath = path.join(directory, "index.db");
    yield* Effect.sync(() => {
      const database = new NodeSqlite.DatabaseSync(databasePath);
      try {
        database.exec(
          `CREATE TABLE runs (
            run_id TEXT PRIMARY KEY,
            agent_id TEXT,
            model TEXT,
            model_params_json TEXT,
            usage_json TEXT,
            started_at TEXT,
            created_at TEXT
          )`,
        );
        const insert = database.prepare(
          `INSERT INTO runs
             (run_id, agent_id, model, model_params_json, usage_json, started_at, created_at)
           VALUES (?, ?, ?, ?, ?, ?, ?)`,
        );
        for (const run of runs) {
          insert.run(run.id, "agent-1", run.model, run.params ?? null, usageJson, run.at, run.at);
        }
      } finally {
        database.close();
      }
    });
  });

it("splits inclusive Cursor input tokens and prices Grok", () => {
  const record = cursorSdkRunRecord({
    runId: "run-1",
    agentId: "agent-1",
    model: "grok-4.7",
    modelParamsJson: JSON.stringify({ id: "fast", value: "true" }),
    usageJson,
    startedAt: "2026-12-11T00:00:00.000Z",
    createdAt: null,
  });
  assert.deepStrictEqual(record?.totals, {
    uncachedInputTokens: 250,
    cachedInputTokens: 700,
    cacheCreationTokens: 50,
    outputTokens: 80,
    reasoningTokens: 30,
  });
  assert.strictEqual(record?.rateModel, "xai/grok-4.7");
  assert.strictEqual(record?.speed, "fast");
  assert.strictEqual(record?.dedupeKey, "cursor-sdk:run-1");
});

it("keeps a local run only when account history does not already cover it", () => {
  const remoteNewestMs = Date.parse("2026-12-10T00:00:00.000Z");
  assert.isFalse(cursorLocalRunIsNew(remoteNewestMs, remoteNewestMs));
  assert.isFalse(
    cursorLocalRunIsNew(remoteNewestMs + CURSOR_LOCAL_REMOTE_OVERLAP_MS, remoteNewestMs),
  );
  assert.isTrue(
    cursorLocalRunIsNew(remoteNewestMs + CURSOR_LOCAL_REMOTE_OVERLAP_MS + 1, remoteNewestMs),
  );
  assert.isTrue(cursorLocalRunIsNew(remoteNewestMs, null));
});

const scanLayer = (
  home: string,
  records: CursorAccountReader.CursorAccountReader["Service"]["read"],
) =>
  CursorUsageAccounts.layer.pipe(
    Layer.provide(Layer.succeed(CursorAccountReader.CursorAccountReader, { read: records })),
    Layer.provide(TestProviderHost.layer()),
    Layer.provide(NodeCrypto.layer),
    Layer.provide(Layer.succeed(HostProcess.HomeDirectory, home)),
    Layer.provideMerge(NodeServices.layer),
  );

it.effect("counts local SDK runs when Cursor returns no account history", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const home = yield* fileSystem.makeTempDirectoryScoped();
    yield* writeStore(home, path, fileSystem, [
      { id: "local-run", model: "grok-4.7", at: "2026-12-11T01:00:00.000Z" },
    ]);
    const sources = yield* Effect.gen(function* () {
      const accounts = yield* CursorUsageAccounts.CursorUsageAccounts;
      return yield* accounts.scan({
        instances: [
          {
            instanceId: ProviderInstanceId.make("cursor"),
            environment: { CURSOR_API_KEY: "test-key" },
          },
        ],
        windowStartMs: 0,
        retentionCutoffMs: 0,
        awaitRefresh: true,
      });
    }).pipe(
      Effect.provide(
        scanLayer(home, () =>
          Effect.succeed({
            accountKey: "account",
            records: [],
            missing: false,
            error: null,
          }),
        ),
      ),
    );
    const local = sources.find((source) =>
      source.dir.endsWith(`${path.sep}.cursor${path.sep}projects`),
    );
    const record = local?.files?.[0]?.records[0];
    assert.strictEqual(sources.length, 2);
    assert.strictEqual(record?.model, "grok-4.7");
    assert.strictEqual(record?.totals.uncachedInputTokens, 250);
    assert.strictEqual(record?.totals.outputTokens, 80);
  }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);

it.effect("leaves out local runs already covered by account history", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const home = yield* fileSystem.makeTempDirectoryScoped();
    const at = "1970-01-01T00:00:00.000Z";
    yield* writeStore(home, path, fileSystem, [{ id: "covered-run", model: "grok-4.7", at }]);
    const sources = yield* Effect.gen(function* () {
      const accounts = yield* CursorUsageAccounts.CursorUsageAccounts;
      return yield* accounts.scan({
        instances: [
          {
            instanceId: ProviderInstanceId.make("cursor"),
            environment: { CURSOR_API_KEY: "test-key" },
          },
        ],
        windowStartMs: 0,
        retentionCutoffMs: 0,
        awaitRefresh: true,
      });
    }).pipe(
      Effect.provide(
        scanLayer(home, () =>
          Effect.succeed({
            accountKey: "account",
            records: [
              {
                provider: "cursor",
                timestampMs: Date.parse(at),
                model: "grok-4.7",
                sessionId: "remote",
                totals: {
                  uncachedInputTokens: 1,
                  cachedInputTokens: 0,
                  cacheCreationTokens: 0,
                  outputTokens: 1,
                  reasoningTokens: 0,
                },
                reportedCostUsd: null,
                speed: "standard",
                dedupeKey: "cursor-account:account:event:0",
              },
            ],
            missing: false,
            error: null,
          }),
        ),
      ),
    );
    assert.strictEqual(sources.length, 1);
    assert.strictEqual(sources[0]?.files?.[0]?.records.length, 1);
    assert.strictEqual(
      sources[0]?.files?.[0]?.records[0]?.dedupeKey,
      "cursor-account:account:event:0",
    );
  }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);
