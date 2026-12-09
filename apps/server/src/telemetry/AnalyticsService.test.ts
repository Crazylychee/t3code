import { assert, it } from "@effect/vitest";
import * as Effect from "effect/Effect";

import * as AnalyticsService from "./AnalyticsService.ts";

it.effect("does not record or send product analytics", () =>
  Effect.gen(function* () {
    const analytics = yield* AnalyticsService.AnalyticsService;
    assert.isFalse(yield* analytics.record("server.boot.heartbeat", { threadCount: 1 }));
    assert.isFalse(
      yield* analytics.record("install.owner_observed", { ownerId: "hash" }, { anonymous: true }),
    );
    yield* analytics.recordOwners([{ source: "connect", ownerId: "hash" }], "server");
    yield* analytics.flush;
  }).pipe(Effect.provide(AnalyticsService.layer)),
);
