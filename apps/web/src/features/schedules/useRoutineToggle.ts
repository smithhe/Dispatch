import { useRef, useState } from "react";
import { useMutation, useQueryClient } from "@tanstack/react-query";
import { ApiError } from "../../api/client";
import { useWorkspaceApi } from "../../api/workspace";
import type { OwnerRoutineItem } from "../../types";

/** Pauses and resumes routines. Only the latest toggle may change the error on screen. */
export function useRoutineToggle() {
  const api = useWorkspaceApi();
  const queryClient = useQueryClient();

  const [routineToggleError, setRoutineToggleError] = useState<string | null>(
    null,
  );
  const toggleRoutineSeqRef = useRef(0);

  const toggleRoutineMutation = useMutation({
    mutationFn: (payload: {
      routineId: string;
      enabled: boolean;
      seq: number;
    }) => api.updateRoutine(payload.routineId, { enabled: payload.enabled }),
    onMutate: () => {
      setRoutineToggleError(null);
    },
    onSuccess: (_res, variables) => {
      if (toggleRoutineSeqRef.current === variables.seq) {
        setRoutineToggleError(null);
      }
      void queryClient.invalidateQueries({ queryKey: ["routines"] });
      void queryClient.invalidateQueries({ queryKey: ["products"] });
    },
    onError: (err, variables) => {
      if (toggleRoutineSeqRef.current !== variables.seq) {
        return;
      }
      setRoutineToggleError(
        err instanceof ApiError
          ? err.message
          : "Failed to update recurring schedule state.",
      );
    },
  });

  function toggleRoutine(routine: OwnerRoutineItem) {
    toggleRoutineSeqRef.current += 1;
    toggleRoutineMutation.mutate({
      routineId: routine.id,
      enabled: !routine.enabled,
      seq: toggleRoutineSeqRef.current,
    });
  }

  return {
    routineToggleError,
    isToggling: toggleRoutineMutation.isPending,
    toggleRoutine,
  };
}
