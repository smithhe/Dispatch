import type { LiveActivityKind } from "../types";

const PATHS: Record<LiveActivityKind, string> = {
  // A card with its title line
  ticket: "M2.5 3.5h11v9h-11zM5 6.5h6M5 9.5h3.5",
  // One speech bubble
  chat: "M2.5 3h11v7.5H7.5l-3 2.75V10.5h-2z",
  // Two bubbles in conversation
  comms: "M2 2.75h8v5.5H5.75L3.75 10V8.25H2zM12 6h2v5.5h-1.5v1.75l-2-1.75H7V10",
};

export function ActivityKindIcon({ kind }: { kind: LiveActivityKind }) {
  return (
    <svg
      width="11"
      height="11"
      viewBox="0 0 16 16"
      fill="none"
      aria-hidden="true"
    >
      <path
        d={PATHS[kind]}
        stroke="currentColor"
        strokeWidth="1.5"
        strokeLinecap="round"
        strokeLinejoin="round"
      />
    </svg>
  );
}
