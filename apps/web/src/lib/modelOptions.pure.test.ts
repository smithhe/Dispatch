import { describe, expect, it } from "vitest";
import type { AgentModelOption } from "../types";
import {
  formatCapabilityKeyLabel,
  formatCapabilityValueLabel,
  formatContextWindowLabel,
  formatEffortLabel,
  formatModelDisplayLabel,
  parseModelCatalog,
  parseParameterizedModelId,
  pickDefaultVariantForBase,
  resolveSelectedModel,
  resolveVariantForCapabilityChange,
  serializeParameterizedModelId,
  type CapabilityChange,
} from "./modelOptions";

const choices = (...values: string[]) =>
  values.map((value) => ({ value, label: value }));

/** One model with every kind of option, one with a single option, and one with none. */
const MODELS: AgentModelOption[] = [
  {
    id: "atlas-2",
    display_name: "Atlas 2",
    is_default: true,
    options: [
      { id: "context", name: "Context", values: choices("200k", "1m") },
      { id: "effort", name: "Effort", values: choices("low", "medium", "high") },
      { id: "fast", name: "Fast", values: choices("false", "true") },
      { id: "style", name: "Style", values: choices("brief", "full") },
    ],
  },
  {
    id: "atlas-mini",
    display_name: "Atlas Mini",
    options: [{ id: "effort", name: "Effort", values: choices("low", "high") }],
  },
  { id: "atlas-basic", display_name: "Atlas Basic" },
];
const catalog = parseModelCatalog(MODELS);

/** Every combination of a model's option values. */
function combinations(model: AgentModelOption): Record<string, string>[] {
  return (model.options ?? []).reduce<Record<string, string>[]>(
    (all, option) =>
      all.flatMap((values) =>
        option.values!.map(({ value }) => ({ ...values, [option.id]: value })),
      ),
    [{}],
  );
}

describe("parseParameterizedModelId", () => {
  it("splits a model from its parameters, in order", () => {
    expect(
      parseParameterizedModelId(" atlas-2[effort=high,context=1m] "),
    ).toEqual({
      baseId: "atlas-2",
      pairs: [
        ["effort", "high"],
        ["context", "1m"],
      ],
    });
    expect(parseParameterizedModelId("atlas[mode=a=b]").pairs).toEqual([
      ["mode", "a=b"],
    ]);
  });

  it.each([
    "atlas-2",
    "atlas-2[1m]",
    "atlas-2[]",
    "atlas-2[effort=]",
    "atlas-2[=high]",
    "atlas-2[effort=high,]",
    "atlas-2[effort=high, fast=true]",
    "atlas-2[effort=high][fast=true]",
    "atlas 2[effort=high]",
    "[effort=high]",
    "",
  ])("takes %j as a plain ID", (id) => {
    expect(parseParameterizedModelId(id)).toEqual({ baseId: id, pairs: [] });
  });
});

describe("parameterized model IDs", () => {
  it("survive being saved and read back", () => {
    for (const model of MODELS) {
      const base = catalog.byBaseId.get(model.id)!;
      for (const values of combinations(model)) {
        const id = serializeParameterizedModelId(base, values);
        expect(Object.fromEntries(parseParameterizedModelId(id).pairs)).toEqual(
          values,
        );
        const selected = resolveSelectedModel(catalog, id)!;
        expect(selected.base).toBe(base);
        expect(selected.variant.optionValues ?? {}).toEqual(values);
        expect(
          serializeParameterizedModelId(
            base,
            selected.variant.optionValues ?? {},
          ),
        ).toBe(id);
      }
    }
  });

  it("list options in the model's order and leave out unset ones", () => {
    const base = catalog.byBaseId.get("atlas-2")!;
    expect(
      serializeParameterizedModelId(base, {
        fast: "true",
        unknown: "x",
        effort: "low",
        style: "",
      }),
    ).toBe("atlas-2[effort=low,fast=true]");
    expect(serializeParameterizedModelId(base, {})).toBe("atlas-2");
  });

  it("read the same in any parameter order", () => {
    for (const id of [
      "atlas-2[context=1m,effort=low,fast=true]",
      "atlas-2[fast=true,effort=low,context=1m]",
    ]) {
      expect(resolveSelectedModel(catalog, id)!.variant.optionValues, id).toEqual({
        context: "1m",
        effort: "low",
        fast: "true",
        // The ID leaves it out, so it is the default: the first of its values.
        style: "brief",
      });
    }
  });

  it.each([
    "atlas-2[effort=extreme]",
    "atlas-2[unknown=1]",
    "atlas-3[effort=high]",
    "atlas-3",
    "",
    "  ",
  ])("select nothing for %j", (id) => {
    expect(resolveSelectedModel(catalog, id)).toBeNull();
  });
});

describe("changing one capability", () => {
  const base = catalog.byBaseId.get("atlas-2")!;
  const CHANGES: [string, CapabilityChange][] = [
    ["effort", { kind: "effort", value: "low" }],
    ["context", { kind: "context", value: "1m" }],
    ["fast", { kind: "fast", value: "true" }],
    ["style", { kind: "extra", key: "style", value: "full" }],
  ];

  it.each(CHANGES)("sets %s and keeps the rest", (id, change) => {
    for (const values of combinations(MODELS[0]!)) {
      const current = resolveSelectedModel(
        catalog,
        serializeParameterizedModelId(base, values),
      )!.variant;
      const next = resolveVariantForCapabilityChange(base, current, change);
      expect(next.optionValues).toEqual({ ...values, [id]: change.value });
      // Making the same change twice is the same as making it once.
      expect(
        resolveVariantForCapabilityChange(base, next, change).id,
      ).toBe(next.id);
    }
  });

  it("keeps the current choice when the model has no such option or value", () => {
    const mini = catalog.byBaseId.get("atlas-mini")!;
    const current = pickDefaultVariantForBase(mini);
    for (const change of [
      { kind: "effort", value: "extreme" },
      { kind: "context", value: "1m" },
      { kind: "fast", value: "true" },
      { kind: "extra", key: "style", value: "full" },
    ] satisfies CapabilityChange[]) {
      expect(resolveVariantForCapabilityChange(mini, current, change)).toBe(
        current,
      );
    }
  });
});

describe("capability labels", () => {
  it("names efforts", () => {
    expect(["xhigh", " HIGH ", "custom", ""].map(formatEffortLabel)).toEqual([
      "XHigh",
      "High",
      "Custom",
      "Default",
    ]);
  });

  it("normalizes the unit of a context window", () => {
    expect(
      ["200K", "1m", "1.5M", "long", " "].map(formatContextWindowLabel),
    ).toEqual(["200k", "1M", "1.5M", "long", "Default"]);
  });

  it("writes option keys as words", () => {
    expect(
      ["optimize_for", "serviceTier", "max-output", "_"].map(
        formatCapabilityKeyLabel,
      ),
    ).toEqual(["Optimize For", "Service Tier", "Max Output", "Option"]);
  });

  it("writes switches as On and Off and other values as words", () => {
    expect(formatCapabilityValueLabel("true", true)).toBe("On");
    expect(formatCapabilityValueLabel("false", true)).toBe("Off");
    expect(formatCapabilityValueLabel("true")).toBe("True");
    expect(formatCapabilityValueLabel("very_long")).toBe("Very Long");
    expect(formatCapabilityValueLabel("", true)).toBe("Default");
  });
});

describe("formatModelDisplayLabel", () => {
  it.each([
    ["atlas-2[context=1m,effort=xhigh,fast=true]", "atlas-2 XHigh · 1M · Fast"],
    ["atlas-2[service_tier=priority]", "atlas-2 · Fast"],
    ["atlas-2[service_tier=default]", "atlas-2"],
    ["atlas-2[thinking=true,style=very_brief]", "atlas-2 · Thinking · Very Brief"],
    ["atlas-2[thinking=false]", "atlas-2"],
    ["atlas-2[1m]", "atlas-2[1m]"],
    ["atlas-2[effort=]", "atlas-2[effort=]"],
    ["  atlas-2  ", "atlas-2"],
    [undefined, ""],
  ])("shows %j as %j", (id, label) => {
    expect(formatModelDisplayLabel(id)).toBe(label);
  });
});
