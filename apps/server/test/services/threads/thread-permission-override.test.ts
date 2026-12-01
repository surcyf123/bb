import {
  getThreadExecutionOverride,
  setThreadExecutionOverride,
  updateHost,
} from "@bb/db";
import { describe, expect, it } from "vitest";
import { recoverThreadExecutionOverride } from "../../../src/services/threads/thread-execution-override.js";
import { buildExecutionOptions } from "../../../src/services/threads/thread-commands.js";
import { availableModelFixture } from "../../helpers/available-models.js";
import { registerProviderHostRpcResponder } from "../../helpers/host-rpc.js";
import { readJson } from "../../helpers/json.js";
import {
  seedEnvironment,
  seedHostSession,
  seedProjectWithSource,
  seedThread,
} from "../../helpers/seed.js";
import { withTestHarness, type TestAppHarness } from "../../helpers/test-app.js";

function seedClaudeThread(harness: TestAppHarness, name: string) {
  const { host, session } = seedHostSession(harness.deps, {
    id: `host-${name}`,
  });
  const { project } = seedProjectWithSource(harness.deps, {
    hostId: host.id,
    path: `/tmp/${name}`,
  });
  const environment = seedEnvironment(harness.deps, {
    hostId: host.id,
    projectId: project.id,
    path: `/tmp/${name}`,
    status: "ready",
  });
  const thread = seedThread(harness.deps, {
    environmentId: environment.id,
    projectId: project.id,
    providerId: "claude-code",
    status: "idle",
  });
  setThreadExecutionOverride(harness.db, {
    threadId: thread.id,
    modelOverride: "claude-opus-4-8[1m]",
  });
  registerProviderHostRpcResponder(harness, {
    hostId: host.id,
    sessionId: session.id,
    modelsByProviderId: {
      "claude-code": {
        models: [availableModelFixture({ model: "claude-opus-4-8[1m]" })],
        selectedOnlyModels: [],
      },
    },
  });
  return { host, thread };
}

function patchThread(
  harness: TestAppHarness,
  threadId: string,
  body: Record<string, unknown>,
) {
  return harness.app.request(`/api/v1/threads/${threadId}`, {
    method: "PATCH",
    headers: { "content-type": "application/json" },
    body: JSON.stringify(body),
  });
}

describe("sticky thread permission mode", () => {
  it("applies the saved mode to later turns until a turn asks for another", async () => {
    await withTestHarness(async (harness) => {
      const { thread } = seedClaudeThread(harness, "sticky-permission");

      await expect(
        buildExecutionOptions(harness.deps, {}, { threadId: thread.id }),
      ).resolves.toMatchObject({ permissionMode: "auto" });

      const response = await patchThread(harness, thread.id, {
        permissionMode: "full",
      });
      expect(response.status).toBe(200);
      expect(
        getThreadExecutionOverride(harness.db, thread.id)
          ?.permissionModeOverride,
      ).toBe("full");
      await expect(
        buildExecutionOptions(harness.deps, {}, { threadId: thread.id }),
      ).resolves.toMatchObject({ permissionMode: "full" });
      await expect(
        buildExecutionOptions(
          harness.deps,
          { permissionMode: "accept-edits" },
          { threadId: thread.id },
        ),
      ).resolves.toMatchObject({ permissionMode: "accept-edits" });

      const cleared = await patchThread(harness, thread.id, {
        permissionMode: null,
      });
      expect(cleared.status).toBe(200);
      expect(
        getThreadExecutionOverride(harness.db, thread.id)
          ?.permissionModeOverride,
      ).toBeNull();
    });
  });

  it("rejects a mode above the machine's permission limit", async () => {
    await withTestHarness(async (harness) => {
      const { host, thread } = seedClaudeThread(harness, "permission-ceiling");
      updateHost(harness.db, harness.deps.hub, host.id, {
        maxPermissionMode: "auto",
      });

      const response = await patchThread(harness, thread.id, {
        permissionMode: "full",
      });
      expect(response.status).toBe(400);
      expect(await readJson(response)).toMatchObject({
        code: "invalid_request",
      });
      expect(
        getThreadExecutionOverride(harness.db, thread.id)
          ?.permissionModeOverride,
      ).toBeNull();
    });
  });

  it("follows an explicit user send but not a client preference", async () => {
    await withTestHarness(async (harness) => {
      const { thread } = seedClaudeThread(harness, "permission-recovery");
      setThreadExecutionOverride(harness.db, {
        threadId: thread.id,
        permissionModeOverride: "full",
      });
      const recovery = {
        model: undefined,
        modelSource: undefined,
        reasoningLevel: undefined,
        reasoningLevelSource: undefined,
        thread,
      };

      await recoverThreadExecutionOverride(harness.deps, {
        ...recovery,
        permissionMode: "auto",
        permissionModeSource: "client-preference",
      });
      expect(
        getThreadExecutionOverride(harness.db, thread.id)
          ?.permissionModeOverride,
      ).toBe("full");

      await recoverThreadExecutionOverride(harness.deps, {
        ...recovery,
        permissionMode: "accept-edits",
        permissionModeSource: "explicit",
      });
      expect(
        getThreadExecutionOverride(harness.db, thread.id)
          ?.permissionModeOverride,
      ).toBe("accept-edits");
    });
  });
});
