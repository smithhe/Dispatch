import type { AgentModelOption } from "../../types";
import { buildBackendOptionsGroup } from "./backendOptions";
import { buildLegacyGroups } from "./legacyGroups";
import type {
  BaseModelGroup,
  ParsedModelCatalog,
  ParsedModelVariant,
} from "./types";

/**
 * Parses a flat list of discovered harness models into structured Base Models
 * and their selectable capability options/variants.
 *
 * - Models carrying backend-provided `model.options` are parsed directly from
 *   those structured option schemas (Cursor `cursor/list_available_models`, Codex
 *   `model/list`) and serialize deterministically to `base[id1=val1,id2=val2,...]`.
 * - Models without `model.options` fall back to bracket-parameterized variant
 *   grouping and Antigravity effort-suffix grouping, always resolving back to
 *   exact discovered `model.id` strings.
 */
export function parseModelCatalog(
  models: readonly AgentModelOption[],
): ParsedModelCatalog {
  const baseModels: BaseModelGroup[] = [];
  const byBaseId = new Map<string, BaseModelGroup>();
  const byVariantId = new Map<
    string,
    { base: BaseModelGroup; variant: ParsedModelVariant }
  >();

  // Preserve original discovery ordering across both backend-option models and legacy flat models.
  type SlotItem =
    | { kind: "backend_options"; model: AgentModelOption }
    | { kind: "legacy_placeholder"; baseId: string };

  const legacyModels: AgentModelOption[] = [];
  const backendModels: AgentModelOption[] = [];
  const orderedIds: Array<{
    kind: "backend" | "legacy";
    model: AgentModelOption;
  }> = [];

  for (const model of models) {
    const hasValidBackendOption = Boolean(
      model.options?.some(
        (opt) =>
          Boolean(opt.id?.trim()) &&
          Boolean(opt.values?.some((choice) => Boolean(choice.value?.trim()))),
      ),
    );
    if (hasValidBackendOption) {
      backendModels.push(model);
      orderedIds.push({ kind: "backend", model });
    } else {
      legacyModels.push(model);
      orderedIds.push({ kind: "legacy", model });
    }
  }

  // Build backend-option groups keyed by baseId.
  const backendGroupsByBaseId = new Map<string, BaseModelGroup>();
  for (const model of backendModels) {
    const group = buildBackendOptionsGroup(model);
    if (!backendGroupsByBaseId.has(group.baseId)) {
      backendGroupsByBaseId.set(group.baseId, group);
    }
  }

  const { legacyGroupsByBaseId, legacyRawToBaseId } = buildLegacyGroups(
    legacyModels,
    backendGroupsByBaseId,
  );

  // Emit groups in original discovery order without duplicates.
  const emittedBaseIds = new Set<string>();
  const itemsToEmit: SlotItem[] = [];
  for (const item of orderedIds) {
    if (item.kind === "backend") {
      const baseId = item.model.id.trim();
      if (!emittedBaseIds.has(baseId)) {
        emittedBaseIds.add(baseId);
        itemsToEmit.push({ kind: "backend_options", model: item.model });
      }
    } else {
      const baseId = legacyRawToBaseId.get(item.model) ?? item.model.id.trim();
      if (!emittedBaseIds.has(baseId)) {
        emittedBaseIds.add(baseId);
        itemsToEmit.push({ kind: "legacy_placeholder", baseId });
      }
    }
  }

  for (const slotItem of itemsToEmit) {
    const group =
      slotItem.kind === "backend_options"
        ? (backendGroupsByBaseId.get(slotItem.model.id.trim()) ??
          legacyGroupsByBaseId.get(slotItem.model.id.trim()))
        : (backendGroupsByBaseId.get(slotItem.baseId) ??
          legacyGroupsByBaseId.get(slotItem.baseId));
    if (!group) continue;
    baseModels.push(group);
    byBaseId.set(group.baseId, group);
    for (const variant of group.variants) {
      byVariantId.set(variant.id, { base: group, variant });
    }
  }

  return { baseModels, byBaseId, byVariantId };
}
