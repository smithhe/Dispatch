import { useEffect, useMemo, useRef, useState, type FormEvent } from "react";
import { useMutation, useQueryClient } from "@tanstack/react-query";
import { ApiError } from "../../api/client";
import { useWorkspaceApi } from "../../api/workspace";
import type { OwnerProductDetail } from "../../types";

/**
 * Form state, validation, and mutation behind the `+ New Routine` modal. Call this from the view
 * rather than the modal: an in-flight create has to outlive the modal being closed or reopened.
 */
export function useNewRoutineModal({
  products,
  orgId,
  setStatusBanner,
}: {
  /** Must be referentially stable between renders; the default-product sync effect depends on it. */
  products: OwnerProductDetail[];
  orgId: string | undefined;
  setStatusBanner: (message: string) => void;
}) {
  const api = useWorkspaceApi();
  const queryClient = useQueryClient();

  const [newRoutineOpen, setNewRoutineOpen] = useState(false);
  const [routineProductId, setRoutineProductId] = useState("");
  const [routineProjectId, setRoutineProjectId] = useState("");
  const [routineAgentId, setRoutineAgentId] = useState("");
  const [routineName, setRoutineName] = useState("");
  const [routineCron, setRoutineCron] = useState("0 9 * * 1-5");
  const [routinePrompt, setRoutinePrompt] = useState("");
  const [routineError, setRoutineError] = useState<string | null>(null);
  const routineModalSessionRef = useRef(0);

  const activeProducts = useMemo(
    () => products.filter((p) => p.status !== "archived"),
    [products],
  );
  const allProductsArchived =
    products.length > 0 && activeProducts.length === 0;

  // Sync default product when `products` finishes loading while `+ New Routine` is open.
  useEffect(() => {
    if (!newRoutineOpen) return;
    const firstActive = activeProducts[0];
    if (!firstActive) {
      if (routineProductId !== "") {
        setRoutineProductId("");
        setRoutineProjectId("");
      }
      return;
    }
    if (
      !routineProductId ||
      !activeProducts.some((p) => p.product_id === routineProductId)
    ) {
      setRoutineProductId(firstActive.product_id);
      setRoutineProjectId("");
    }
  }, [newRoutineOpen, activeProducts, routineProductId]);

  function openNewRoutineModal() {
    routineModalSessionRef.current += 1;
    setRoutineProductId(activeProducts[0]?.product_id ?? "");
    setRoutineProjectId("");
    setRoutineAgentId("");
    setRoutineName("");
    setRoutineCron("0 9 * * 1-5");
    setRoutinePrompt("");
    setRoutineError(null);
    setNewRoutineOpen(true);
  }

  function closeNewRoutineModal() {
    routineModalSessionRef.current += 1;
    setNewRoutineOpen(false);
    setRoutineError(null);
  }

  useEffect(() => {
    if (!newRoutineOpen) return;
    function onKeyDown(event: KeyboardEvent) {
      if (event.key !== "Escape" || event.defaultPrevented) {
        return;
      }
      event.preventDefault();
      closeNewRoutineModal();
    }
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, [newRoutineOpen]);

  const createRoutineMutation = useMutation({
    mutationFn: (payload: {
      sessionId: number;
      body: Parameters<typeof api.createRoutine>[0];
    }) => api.createRoutine(payload.body),
    onSuccess: (created, variables) => {
      if (routineModalSessionRef.current === variables.sessionId) {
        setNewRoutineOpen(false);
        setRoutineError(null);
        setRoutineName("");
        setRoutinePrompt("");
      }
      setStatusBanner(
        `Scheduled routine "${created.name}" (${created.schedule_cron}).`,
      );
      void queryClient.invalidateQueries({ queryKey: ["routines"] });
      void queryClient.invalidateQueries({ queryKey: ["products"] });
    },
    onError: (err, variables) => {
      if (routineModalSessionRef.current !== variables.sessionId) {
        return;
      }
      setRoutineError(
        err instanceof ApiError ? err.message : "Failed to create routine.",
      );
    },
  });

  function handleRoutineSubmit(event: FormEvent) {
    event.preventDefault();
    setRoutineError(null);
    if (allProductsArchived) {
      setRoutineError(
        "All products are archived. Unarchive or create a product before scheduling routines.",
      );
      return;
    }
    const effectiveProductId =
      activeProducts.find((p) => p.product_id === routineProductId)
        ?.product_id ??
      activeProducts[0]?.product_id ??
      "";
    if (!effectiveProductId) {
      setRoutineError("Select an active product first.");
      return;
    }
    if (!routineName.trim() || !routineCron.trim() || !routinePrompt.trim()) {
      setRoutineError("Name, 5-field cron schedule, and prompt are required.");
      return;
    }
    createRoutineMutation.mutate({
      sessionId: routineModalSessionRef.current,
      body: {
        org_id: orgId,
        product_id: effectiveProductId,
        project_id: routineProjectId || undefined,
        assigned_agent_id: routineAgentId || undefined,
        name: routineName.trim(),
        schedule_cron: routineCron.trim(),
        prompt_template: routinePrompt.trim(),
        enabled: true,
      },
    });
  }

  function handleSelectRoutineProduct(productId: string) {
    setRoutineProductId(productId);
    setRoutineProjectId("");
  }

  return {
    newRoutineOpen,
    activeProducts,
    allProductsArchived,
    routineProductId,
    routineProjectId,
    setRoutineProjectId,
    routineAgentId,
    setRoutineAgentId,
    routineName,
    setRoutineName,
    routineCron,
    setRoutineCron,
    routinePrompt,
    setRoutinePrompt,
    routineError,
    isCreating: createRoutineMutation.isPending,
    openNewRoutineModal,
    closeNewRoutineModal,
    handleSelectRoutineProduct,
    handleRoutineSubmit,
  };
}

export type NewRoutineModalState = ReturnType<typeof useNewRoutineModal>;
