import { useRef, useState } from "react";
import { useMutation, useQueryClient } from "@tanstack/react-query";
import { ApiError } from "../../api/client";
import { useWorkspaceApi } from "../../api/workspace";
import type { OwnerProjectDetail } from "../../types";

/**
 * State and mutation behind the Halt Project confirmation modal. Call this from the view rather
 * than the modal: an in-flight halt has to outlive the modal being closed or reopened.
 */
export function useHaltProjectModal({
  setStatusBanner,
}: {
  setStatusBanner: (message: string) => void;
}) {
  const api = useWorkspaceApi();
  const queryClient = useQueryClient();

  const [stopTarget, setStopTarget] = useState<OwnerProjectDetail | null>(null);
  const [stopReason, setStopReason] = useState("");
  const [stopError, setStopError] = useState<string | null>(null);
  const stopModalSessionRef = useRef(0);

  function openStopProjectModal(project: OwnerProjectDetail) {
    stopModalSessionRef.current += 1;
    setStopTarget(project);
    setStopReason("");
    setStopError(null);
  }

  function closeStopProjectModal() {
    stopModalSessionRef.current += 1;
    setStopTarget(null);
    setStopReason("");
    setStopError(null);
  }

  const stopProjectMutation = useMutation({
    mutationFn: (payload: {
      project: OwnerProjectDetail;
      sessionId: number;
      reason?: string;
    }) =>
      api.stopProject(payload.project.id, {
        reason: payload.reason,
      }),
    onSuccess: (res, variables) => {
      if (stopModalSessionRef.current === variables.sessionId) {
        setStopTarget(null);
        setStopReason("");
        setStopError(null);
      }
      setStatusBanner(
        `Halted project "${variables.project.title}" (${res.affected_executions} active execution(s) cancelling).`,
      );
      void queryClient.invalidateQueries({ queryKey: ["projects"] });
      void queryClient.invalidateQueries({ queryKey: ["dashboard"] });
      void queryClient.invalidateQueries({ queryKey: ["products"] });
      void queryClient.invalidateQueries({ queryKey: ["tickets"] });
      void queryClient.invalidateQueries({ queryKey: ["ticket-detail"] });
    },
    onError: (err, variables) => {
      if (stopModalSessionRef.current !== variables.sessionId) {
        return;
      }
      setStopError(
        err instanceof ApiError ? err.message : "Failed to stop project.",
      );
    },
  });

  function confirmStopProject(project: OwnerProjectDetail) {
    stopProjectMutation.mutate({
      project,
      sessionId: stopModalSessionRef.current,
      reason: stopReason.trim() || undefined,
    });
  }

  return {
    stopTarget,
    stopReason,
    setStopReason,
    stopError,
    isHalting: stopProjectMutation.isPending,
    openStopProjectModal,
    closeStopProjectModal,
    confirmStopProject,
  };
}

export type HaltProjectModalState = ReturnType<typeof useHaltProjectModal>;
