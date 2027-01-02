import { useEffect, useState } from "react";
import { useRouterState } from "@tanstack/react-router";
import {
  CHAT_WORKSPACE_TITLES,
  chatWorkspaceSection,
  DEFAULT_RETURN_TARGET,
  returnTargetFor,
} from "../../lib/chatWorkspace";

/** Where the shell is, which Chat workspace section that is, and the page to go back to from it. */
export function useShellRoute() {
  const pathname = useRouterState({
    select: (state) => state.location.pathname,
  });
  const locationSearch = useRouterState({
    select: (state) => state.location.search as Record<string, unknown>,
  });

  const chatSection = chatWorkspaceSection(pathname, locationSearch);
  const workspaceTitle = chatSection ? CHAT_WORKSPACE_TITLES[chatSection] : null;
  useEffect(() => {
    if (!workspaceTitle) return;
    const previousTitle = document.title;
    document.title = workspaceTitle;
    return () => {
      document.title = previousTitle;
    };
  }, [workspaceTitle]);

  const [backTarget, setBackTarget] = useState(DEFAULT_RETURN_TARGET);
  useEffect(() => {
    const target = returnTargetFor(pathname, locationSearch);
    if (target) setBackTarget(target);
  }, [locationSearch, pathname]);

  return { pathname, locationSearch, chatSection, backTarget };
}
