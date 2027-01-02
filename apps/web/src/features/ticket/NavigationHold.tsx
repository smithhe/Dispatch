import { useBlocker } from "@tanstack/react-router";

/**
 * Holds navigation while the owner decides. Search results, sidebar links, and the
 * browser's Back button leave a ticket without asking the pane.
 */
export function NavigationHold({
  askBeforeNavigating,
}: {
  askBeforeNavigating: (nextTicketId: unknown) => boolean | Promise<boolean>;
}) {
  useBlocker({
    enableBeforeUnload: false,
    shouldBlockFn: ({ current, next }) =>
      askBeforeNavigating(
        next.pathname === current.pathname
          ? (next.search as { ticket?: unknown }).ticket
          : undefined,
      ),
  });
  return null;
}
