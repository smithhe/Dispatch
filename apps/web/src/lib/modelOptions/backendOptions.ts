import type {
  AgentModelCapabilityOption,
  AgentModelOption,
} from "../../types";
import {
  formatCapabilityKeyLabel,
  formatCapabilityValueLabel,
  formatContextWindowLabel,
  formatEffortLabel,
} from "./labels";
import {
  CONTEXT_KEYS,
  EFFORT_KEYS,
  FAST_KEYS,
  normalizeParamKey,
  parseBooleanValue,
} from "./parameters";
import type {
  BaseModelGroup,
  CapabilityOptionSlot,
  CapabilitySelectOption,
  ExtraCapabilityDimension,
  ModelCapabilityOptionSpec,
} from "./types";
import { pickDefaultVariantForBase } from "./variants";

function classifyBackendOptionSlot(
  opt: AgentModelCapabilityOption,
  usedSlots: Set<CapabilityOptionSlot>,
): CapabilityOptionSlot {
  const catLower = (opt.category ?? "").trim().toLowerCase();
  const idLower = normalizeParamKey(opt.id);

  if (
    !usedSlots.has("effort") &&
    (catLower === "thought_level" || EFFORT_KEYS.has(idLower))
  ) {
    return "effort";
  }
  if (
    !usedSlots.has("context") &&
    (catLower === "context_window" || CONTEXT_KEYS.has(idLower))
  ) {
    return "context";
  }
  if (
    !usedSlots.has("fast") &&
    (catLower === "fast_mode" || FAST_KEYS.has(idLower))
  ) {
    const vals = opt.values ?? [];
    const allBool =
      vals.length > 0 &&
      vals.every((v) => parseBooleanValue(v.value) !== undefined);
    if (allBool) {
      return "fast";
    }
  }
  return "extra";
}

export function buildBackendOptionsGroup(
  model: AgentModelOption,
): BaseModelGroup {
  const baseId = model.id.trim();
  const displayName = (model.display_name ?? "").trim() || baseId;
  const rawOptions = model.options ?? [];

  const usedSlots = new Set<CapabilityOptionSlot>();
  const optionSpecs: ModelCapabilityOptionSpec[] = [];
  let effortOptions: CapabilitySelectOption[] = [];
  let contextOptions: CapabilitySelectOption[] = [];
  let fastOptions: CapabilitySelectOption[] = [];
  const extraDimensions: ExtraCapabilityDimension[] = [];
  let effortOptionId: string | undefined;
  let contextOptionId: string | undefined;
  let fastOptionId: string | undefined;

  for (const opt of rawOptions) {
    const optId = opt.id.trim();
    const validValues = (opt.values ?? []).filter((v) =>
      Boolean(v.value?.trim()),
    );
    if (!optId || validValues.length === 0) continue;
    const slot = classifyBackendOptionSlot(opt, usedSlots);
    if (slot !== "extra") {
      usedSlots.add(slot);
    }

    const isBoolean =
      slot === "fast" ||
      validValues.every((v) => parseBooleanValue(v.value) !== undefined);

    const choices: CapabilitySelectOption[] = validValues.map((choice) => {
      const normalizedValue =
        slot === "fast"
          ? String(parseBooleanValue(choice.value) ?? false)
          : choice.value.trim();
      const label =
        (choice.label ?? "").trim() ||
        (slot === "effort"
          ? formatEffortLabel(normalizedValue)
          : slot === "context"
            ? formatContextWindowLabel(normalizedValue)
            : formatCapabilityValueLabel(normalizedValue, isBoolean));
      return { value: normalizedValue, label };
    });

    const normalizedDefault = (() => {
      const rawDef = (opt.default_value ?? "").trim();
      if (!rawDef) return undefined;
      if (slot === "fast") {
        const b = parseBooleanValue(rawDef);
        if (b !== undefined) {
          const s = String(b);
          if (choices.some((c) => c.value === s)) return s;
        }
      }
      const exact = choices.find((c) => c.value === rawDef);
      if (exact) return exact.value;
      const ci = choices.find(
        (c) => c.value.toLowerCase() === rawDef.toLowerCase(),
      );
      return ci?.value;
    })();

    const spec: ModelCapabilityOptionSpec = {
      id: optId,
      name: (opt.name ?? "").trim() || formatCapabilityKeyLabel(optId),
      slot,
      defaultValue: normalizedDefault,
      isBoolean,
      values: choices,
    };
    optionSpecs.push(spec);

    if (slot === "effort") {
      effortOptionId = optId;
      effortOptions = choices;
    } else if (slot === "context") {
      contextOptionId = optId;
      contextOptions = choices;
    } else if (slot === "fast") {
      fastOptionId = optId;
      fastOptions =
        choices.length === 1
          ? choices.map((c) => ({
              value: c.value,
              label:
                c.value === "true" ? "On (only option)" : "Off (only option)",
            }))
          : choices;
    } else {
      extraDimensions.push({
        key: optId,
        label: spec.name,
        isBoolean,
        options:
          isBoolean && choices.length === 1
            ? choices.map((c) => ({
                value: c.value,
                label:
                  c.value === "true" ? "On (only option)" : "Off (only option)",
              }))
            : choices,
      });
    }
  }

  const group: BaseModelGroup = {
    baseId,
    displayName,
    isDefault: Boolean(model.is_default),
    variants: [],
    effortOptions,
    contextOptions,
    fastOptions,
    extraDimensions,
    optionSpecs,
    effortOptionId,
    contextOptionId,
    fastOptionId,
    rawModel: model,
  };

  group.variants = [pickDefaultVariantForBase(group)];
  return group;
}
