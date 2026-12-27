import { describe, expect, it } from "vitest";
import type { AgentModelOption } from "../types";
import {
  parseModelCatalog,
  pickDefaultVariantForBase,
  resolveVariantForCapabilityChange,
} from "./modelOptions";

describe("modelOptions", () => {
  it("groups Cursor bracket-parameterized Grok models, defaults Fast Mode to Off, and toggles capabilities cleanly", () => {
    const models: AgentModelOption[] = [
      {
        id: "grok-4.6[effort=high,fast=true]",
        display_name: "Grok 4.6 (High, Fast)",
        is_default: true,
      },
      {
        id: "grok-4.6[effort=high]",
        display_name: "Grok 4.6 (High)",
        is_default: false,
      },
      {
        id: "grok-4.6[effort=low]",
        display_name: "Grok 4.6 (Low)",
        is_default: false,
      },
      {
        id: "grok-4.7[context=500k,fast=true,reasoning_effort=high]",
        display_name: "Grok 4.7 [context=500k,fast=true,reasoning_effort=high]",
        is_default: false,
      },
      {
        id: "grok-4.7[context=500k,reasoning_effort=high]",
        display_name: "Grok 4.7 [context=500k,reasoning_effort=high]",
        is_default: false,
      },
      {
        id: "grok-4.7[context=1m,reasoning_effort=medium]",
        display_name: "Grok 4.7 [context=1m,reasoning_effort=medium]",
        is_default: false,
      },
    ];

    const catalog = parseModelCatalog(models);
    expect(catalog.baseModels).toHaveLength(2);

    const grok46 = catalog.byBaseId.get("grok-4.6")!;
    expect(grok46.displayName).toBe("Grok 4.6");
    expect(grok46.effortOptions).toEqual([
      { value: "low", label: "Low" },
      { value: "high", label: "High" },
    ]);
    expect(grok46.contextOptions).toEqual([]);
    expect(grok46.fastOptions).toEqual([
      { value: "false", label: "Off" },
      { value: "true", label: "On" },
    ]);

    // Switching to Grok 4.6 defaults to fast=false even though fast=true had is_default=true.
    const defaultGrok46 = pickDefaultVariantForBase(grok46);
    expect(defaultGrok46.id).toBe("grok-4.6[effort=high]");
    expect(defaultGrok46.fast).toBe(false);

    // Toggling Fast Mode On resolves to the exact fast=true variant.
    const fastOn = resolveVariantForCapabilityChange(grok46, defaultGrok46, {
      kind: "fast",
      value: "true",
    });
    expect(fastOn.id).toBe("grok-4.6[effort=high,fast=true]");

    // Switching effort to Low when no [effort=low,fast=true] exists falls back deterministically to grok-4.6[effort=low].
    const lowFallback = resolveVariantForCapabilityChange(grok46, fastOn, {
      kind: "effort",
      value: "low",
    });
    expect(lowFallback.id).toBe("grok-4.6[effort=low]");
    expect(lowFallback.fast).toBe(false);

    // Grok 4.7 normalizes reasoning_effort, context window ordering (500k < 1M), and omitted fast=false.
    const grok47 = catalog.byBaseId.get("grok-4.7")!;
    expect(grok47.displayName).toBe("Grok 4.7");
    expect(grok47.contextOptions).toEqual([
      { value: "500k", label: "500k" },
      { value: "1m", label: "1M" },
    ]);
    expect(grok47.effortOptions).toEqual([
      { value: "medium", label: "Medium" },
      { value: "high", label: "High" },
    ]);
    expect(grok47.fastOptions).toEqual([
      { value: "false", label: "Off" },
      { value: "true", label: "On" },
    ]);

    const defaultGrok47 = pickDefaultVariantForBase(grok47);
    expect(defaultGrok47.id).toBe("grok-4.7[context=1m,reasoning_effort=medium]");
    expect(defaultGrok47.fast).toBe(false);

    const switchedContext = resolveVariantForCapabilityChange(
      grok47,
      defaultGrok47,
      { kind: "context", value: "500k" },
    );
    expect(switchedContext.id).toBe("grok-4.7[context=500k,reasoning_effort=high]");
    expect(switchedContext.fast).toBe(false);

    const switchedFast = resolveVariantForCapabilityChange(
      grok47,
      switchedContext,
      { kind: "fast", value: "true" },
    );
    expect(switchedFast.id).toBe(
      "grok-4.7[context=500k,fast=true,reasoning_effort=high]",
    );
  });

  it("handles fast=true-only models and extra dimensions like optimize_for and thinking", () => {
    const models: AgentModelOption[] = [
      {
        id: "composer-2.5[fast=true]",
        display_name: "Composer 2.5 (Fast)",
      },
      {
        id: "auto-smart[optimize_for=balanced]",
        display_name: "Auto Smart [optimize_for=balanced]",
      },
      {
        id: "auto-smart[optimize_for=speed]",
        display_name: "Auto Smart [optimize_for=speed]",
      },
      {
        id: "claude-opus-5[thinking=true]",
        display_name: "Claude Opus 5 (Thinking)",
      },
      {
        id: "claude-opus-5",
        display_name: "Claude Opus 5",
      },
    ];

    const catalog = parseModelCatalog(models);

    const composer = catalog.byBaseId.get("composer-2.5")!;
    expect(composer.fastOptions).toEqual([
      { value: "true", label: "On (only option)" },
    ]);
    expect(pickDefaultVariantForBase(composer).id).toBe("composer-2.5[fast=true]");

    const autoSmart = catalog.byBaseId.get("auto-smart")!;
    expect(autoSmart.extraDimensions).toEqual([
      {
        key: "optimize_for",
        label: "Optimize For",
        isBoolean: false,
        options: [
          { value: "balanced", label: "Balanced" },
          { value: "speed", label: "Speed" },
        ],
      },
    ]);
    const initialAuto = pickDefaultVariantForBase(autoSmart);
    expect(initialAuto.id).toBe("auto-smart[optimize_for=balanced]");
    const speedAuto = resolveVariantForCapabilityChange(autoSmart, initialAuto, {
      kind: "extra",
      key: "optimize_for",
      value: "speed",
    });
    expect(speedAuto.id).toBe("auto-smart[optimize_for=speed]");

    const opus = catalog.byBaseId.get("claude-opus-5")!;
    expect(opus.displayName).toBe("Claude Opus 5");
    expect(opus.extraDimensions).toEqual([
      {
        key: "thinking",
        label: "Thinking",
        isBoolean: true,
        options: [
          { value: "false", label: "Off" },
          { value: "true", label: "On" },
        ],
      },
    ]);
    const opusBase = catalog.byVariantId.get("claude-opus-5")!.variant;
    const opusThinking = resolveVariantForCapabilityChange(opus, opusBase, {
      kind: "extra",
      key: "thinking",
      value: "true",
    });
    expect(opusThinking.id).toBe("claude-opus-5[thinking=true]");
  });

  it("groups Antigravity effort-suffixed models only when 2+ share a stem", () => {
    const models: AgentModelOption[] = [
      { id: "gemini-4-neon-low", display_name: "Gemini 4 Neon (Low)" },
      { id: "gemini-4-neon-medium", display_name: "Gemini 4 Neon (Medium)" },
      {
        id: "gemini-4-neon-high",
        display_name: "Gemini 4 Neon (High)",
        is_default: true,
      },
      { id: "gemini-4-neon-xhigh", display_name: "Gemini 4 Neon (XHigh)" },
      { id: "standalone-high", display_name: "Standalone High" },
    ];

    const catalog = parseModelCatalog(models);
    expect(catalog.baseModels).toHaveLength(2);

    const neon = catalog.byBaseId.get("gemini-4-neon")!;
    expect(neon.displayName).toBe("Gemini 4 Neon");
    expect(neon.isDefault).toBe(true);
    expect(neon.effortOptions).toEqual([
      { value: "low", label: "Low" },
      { value: "medium", label: "Medium" },
      { value: "high", label: "High" },
      { value: "xhigh", label: "XHigh" },
    ]);
    expect(neon.contextOptions).toEqual([]);
    expect(neon.fastOptions).toEqual([]);
    expect(pickDefaultVariantForBase(neon).id).toBe("gemini-4-neon-high");

    const xhigh = resolveVariantForCapabilityChange(
      neon,
      pickDefaultVariantForBase(neon),
      { kind: "effort", value: "xhigh" },
    );
    expect(xhigh.id).toBe("gemini-4-neon-xhigh");

    // Single model ending with -high is NOT grouped into an effort dimension.
    const standalone = catalog.byBaseId.get("standalone-high")!;
    expect(standalone.displayName).toBe("Standalone High");
    expect(standalone.effortOptions).toEqual([]);
  });

  it("keeps Codex flat models as single base models with no capability dimensions", () => {
    const models: AgentModelOption[] = [
      { id: "gpt-6.3-astra", display_name: "GPT-6.3 Astra", is_default: true },
      { id: "gpt-5", display_name: "GPT-5" },
    ];

    const catalog = parseModelCatalog(models);
    expect(catalog.baseModels).toHaveLength(2);
    const astra = catalog.byBaseId.get("gpt-6.3-astra")!;
    expect(astra.displayName).toBe("GPT-6.3 Astra");
    expect(astra.effortOptions).toEqual([]);
    expect(astra.contextOptions).toEqual([]);
    expect(astra.fastOptions).toEqual([]);
    expect(astra.extraDimensions).toEqual([]);
    expect(pickDefaultVariantForBase(astra).id).toBe("gpt-6.3-astra");
  });

  it("keeps bare bracket modifiers as plain distinct models so they never collapse", () => {
    const models: AgentModelOption[] = [
      { id: "claude-sonnet-4-5", display_name: "Claude Sonnet 4.5" },
      { id: "claude-sonnet-4-5[1m]", display_name: "Claude Sonnet 4.5 [1m]" },
      {
        id: "grok-4.6[effort=high,fast]",
        display_name: "Grok 4.6 [effort=high,fast]",
      },
    ];

    const catalog = parseModelCatalog(models);
    expect(catalog.baseModels).toHaveLength(3);
    expect(catalog.byBaseId.has("claude-sonnet-4-5")).toBe(true);
    expect(catalog.byBaseId.has("claude-sonnet-4-5[1m]")).toBe(true);
    expect(catalog.byBaseId.has("grok-4.6[effort=high,fast]")).toBe(true);
    expect(catalog.byVariantId.get("claude-sonnet-4-5[1m]")?.variant.id).toBe(
      "claude-sonnet-4-5[1m]",
    );
  });

  it("does not double-strip or mid-word corrupt display names in cleanBaseDisplayName", () => {
    const models: AgentModelOption[] = [
      { id: "qwen-3-max-max", display_name: "Qwen 3 Max (Max)" },
      { id: "qwen-3-max-low", display_name: "Qwen 3 Max (Low)" },
      { id: "gemini-flow-low", display_name: "Gemini Flow (Low)" },
      { id: "gemini-flow-high", display_name: "Gemini Flow (High)" },
    ];

    const catalog = parseModelCatalog(models);
    expect(catalog.byBaseId.get("qwen-3-max")?.displayName).toBe("Qwen 3 Max");
    expect(catalog.byBaseId.get("gemini-flow")?.displayName).toBe(
      "Gemini Flow",
    );
  });

  it("preserves harness default effort when turning Fast Mode off in pickDefaultVariantForBase", () => {
    const models: AgentModelOption[] = [
      {
        id: "grok-4.6[effort=medium]",
        display_name: "Grok 4.6 (Medium)",
        is_default: false,
      },
      {
        id: "grok-4.6[effort=high,fast=true]",
        display_name: "Grok 4.6 (High, Fast)",
        is_default: true,
      },
      {
        id: "grok-4.6[effort=high]",
        display_name: "Grok 4.6 (High)",
        is_default: false,
      },
    ];

    const catalog = parseModelCatalog(models);
    const grok46 = catalog.byBaseId.get("grok-4.6")!;
    const picked = pickDefaultVariantForBase(grok46);
    expect(picked.id).toBe("grok-4.6[effort=high]");
    expect(picked.fast).toBe(false);
    expect(picked.effort).toBe("high");
  });
});
