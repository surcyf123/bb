import { describe, expect, it } from "vitest";
import { createTestProviderRegistry } from "../../helpers/provider-registry.js";
import { resolveThreadExecutionOverrideUpdate } from "../../../src/services/threads/thread-execution-override.js";
import { availableModelFixture } from "../../helpers/available-models.js";

const OPUS = availableModelFixture({
  model: "claude-opus-4-8",
  reasoningLevels: ["low", "medium", "high", "xhigh", "max"],
  defaultReasoningLevel: "medium",
});
const HAIKU = availableModelFixture({ model: "claude-haiku-4-5" });
const CATALOG = [OPUS, HAIKU];
const EMPTY = {
  modelOverride: null,
  reasoningLevelOverride: null,
  permissionModeOverride: null,
};

const registry = await createTestProviderRegistry();

describe("resolveThreadExecutionOverrideUpdate", () => {
  it("accepts an explicit reasoning level supported by the target model", () => {
    expect(
      resolveThreadExecutionOverrideUpdate(registry, {
        existing: EMPTY,
        patch: { model: "claude-opus-4-8", reasoningLevel: "high" },
        models: CATALOG,
        providerId: "claude-code",
        fallbackModel: null,
      }),
    ).toEqual({
      modelOverride: "claude-opus-4-8",
      reasoningLevelOverride: "high",
      permissionModeOverride: null,
    });
  });

  it("rejects an explicit reasoning level the target model does not support", () => {
    expect(() =>
      resolveThreadExecutionOverrideUpdate(registry, {
        existing: EMPTY,
        patch: { model: "claude-haiku-4-5", reasoningLevel: "max" },
        models: CATALOG,
        providerId: "claude-code",
        fallbackModel: null,
      }),
    ).toThrow(
      /Reasoning level "max" is not supported by model "claude-haiku-4-5"/,
    );
  });

  it("reconciles an incompatible stored reasoning level on a model-only change", () => {
    expect(
      resolveThreadExecutionOverrideUpdate(registry, {
        existing: {
          modelOverride: "claude-opus-4-8",
          reasoningLevelOverride: "max",
          permissionModeOverride: null,
        },
        patch: { model: "claude-haiku-4-5" },
        models: CATALOG,
        providerId: "claude-code",
        fallbackModel: null,
      }),
    ).toEqual({
      modelOverride: "claude-haiku-4-5",
      reasoningLevelOverride: "low",
      permissionModeOverride: null,
    });
  });

  it("keeps a compatible stored reasoning level on a model-only change", () => {
    expect(
      resolveThreadExecutionOverrideUpdate(registry, {
        existing: {
          modelOverride: "claude-haiku-4-5",
          reasoningLevelOverride: "high",
          permissionModeOverride: null,
        },
        patch: { model: "claude-opus-4-8" },
        models: CATALOG,
        providerId: "claude-code",
        fallbackModel: null,
      }),
    ).toEqual({
      modelOverride: "claude-opus-4-8",
      reasoningLevelOverride: "high",
      permissionModeOverride: null,
    });
  });

  it("clears both overrides when both are set to null", () => {
    expect(
      resolveThreadExecutionOverrideUpdate(registry, {
        existing: {
          modelOverride: "claude-opus-4-8",
          reasoningLevelOverride: "high",
          permissionModeOverride: null,
        },
        patch: { model: null, reasoningLevel: null },
        models: CATALOG,
        providerId: "claude-code",
        fallbackModel: null,
      }),
    ).toEqual(EMPTY);
  });

  it("validates a reasoning-only change against the fallback (next-turn) model", () => {
    expect(() =>
      resolveThreadExecutionOverrideUpdate(registry, {
        existing: EMPTY,
        patch: { reasoningLevel: "high" },
        models: CATALOG,
        providerId: "claude-code",
        fallbackModel: "claude-haiku-4-5",
      }),
    ).toThrow(/not supported by model "claude-haiku-4-5"/);

    expect(
      resolveThreadExecutionOverrideUpdate(registry, {
        existing: EMPTY,
        patch: { reasoningLevel: "xhigh" },
        models: CATALOG,
        providerId: "claude-code",
        fallbackModel: "claude-opus-4-8",
      }),
    ).toEqual({
      modelOverride: null,
      reasoningLevelOverride: "xhigh",
      permissionModeOverride: null,
    });
  });

  it("leaves an unspecified field unchanged", () => {
    expect(
      resolveThreadExecutionOverrideUpdate(registry, {
        existing: {
          modelOverride: "claude-opus-4-8",
          reasoningLevelOverride: "high",
          permissionModeOverride: null,
        },
        patch: { reasoningLevel: "max" },
        models: CATALOG,
        providerId: "claude-code",
        fallbackModel: null,
      }),
    ).toEqual({
      modelOverride: "claude-opus-4-8",
      reasoningLevelOverride: "max",
      permissionModeOverride: null,
    });
  });

  it("reconciles a stored level the unchanged model no longer advertises", () => {
    const narrowedOpus = availableModelFixture({
      model: "claude-opus-4-8",
      reasoningLevels: ["high", "max"],
      defaultReasoningLevel: "high",
    });

    expect(
      resolveThreadExecutionOverrideUpdate(registry, {
        existing: {
          modelOverride: "claude-opus-4-8",
          reasoningLevelOverride: "medium",
          permissionModeOverride: null,
        },
        patch: {},
        models: [narrowedOpus, HAIKU],
        providerId: "claude-code",
        fallbackModel: "claude-opus-4-8",
      }),
    ).toEqual({
      modelOverride: "claude-opus-4-8",
      reasoningLevelOverride: "high",
      permissionModeOverride: null,
    });
  });
});
