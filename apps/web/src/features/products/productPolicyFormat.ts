import type { ActionType, EnvironmentTier } from "../../types";

export function formatActionLabel(action: ActionType): string {
  return action.replace(/_/g, " ");
}

export function envTierChipClass(tier: EnvironmentTier): string {
  switch (tier) {
    case "production":
      return "prod-env-chip is-prod";
    case "staging":
      return "prod-env-chip is-staging";
    case "development":
      return "prod-env-chip is-dev";
  }
}
