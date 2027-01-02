import { useEffect, useMemo, useRef, useState, type FormEvent } from "react";
import { useMutation, useQueryClient } from "@tanstack/react-query";
import { ApiError } from "../../api/client";
import { useWorkspaceApi } from "../../api/workspace";
import { formatGuardrailDuration } from "../../lib/meta";
import type { ActionType, OwnerProductDetail } from "../../types";

/**
 * Form state, validation, and mutation behind the `+ New Project` modal. Call this from the view
 * rather than the modal: an in-flight create has to outlive the modal being closed or reopened.
 */
export function useNewProjectModal({
  products,
  initialProductId,
  orgId,
  setStatusBanner,
}: {
  /** Must be referentially stable between renders; the default-product sync effect depends on it. */
  products: OwnerProductDetail[];
  initialProductId: string | undefined;
  orgId: string | undefined;
  setStatusBanner: (message: string) => void;
}) {
  const api = useWorkspaceApi();
  const queryClient = useQueryClient();

  const [newProjectOpen, setNewProjectOpen] = useState(false);
  const [projectProductId, setProjectProductId] = useState("");
  const [projectTitle, setProjectTitle] = useState("");
  const [projectDescription, setProjectDescription] = useState("");
  const [selectedRepos, setSelectedRepos] = useState<string[]>([]);
  const [selectedEnvNames, setSelectedEnvNames] = useState<string[]>([]);
  const [selectedActions, setSelectedActions] = useState<ActionType[]>([]);
  const [projectMaxActiveHours, setProjectMaxActiveHours] = useState("");
  const [useCeilingActiveSecs, setUseCeilingActiveSecs] = useState(false);
  const [projectMaxAttempts, setProjectMaxAttempts] = useState("");
  const [projectMaxReviewRounds, setProjectMaxReviewRounds] = useState("");
  const [projectFormError, setProjectFormError] = useState<string | null>(null);
  const projectModalSessionRef = useRef(0);

  const activeProducts = useMemo(
    () => products.filter((p) => p.status !== "archived"),
    [products],
  );
  const selectableProducts = activeProducts;
  const allProductsArchived =
    products.length > 0 && selectableProducts.length === 0;
  const selectedProduct =
    selectableProducts.find((p) => p.product_id === projectProductId) ??
    selectableProducts[0] ??
    null;

  // Sync default product when `products` finishes loading while `+ New Project` is open.
  // Scope and guardrails stay explicitly unselected until the owner chooses them.
  useEffect(() => {
    if (!newProjectOpen) return;
    const preferred =
      (initialProductId
        ? selectableProducts.find((p) => p.product_id === initialProductId)
        : undefined) ?? selectableProducts[0];
    if (!preferred) {
      if (projectProductId !== "") {
        setProjectProductId("");
      }
      return;
    }
    if (
      !projectProductId ||
      !selectableProducts.some((p) => p.product_id === projectProductId)
    ) {
      setProjectProductId(preferred.product_id);
      setSelectedRepos([]);
      setSelectedEnvNames([]);
      setSelectedActions([]);
      setProjectMaxActiveHours("");
      setUseCeilingActiveSecs(false);
      setProjectMaxAttempts("");
      setProjectMaxReviewRounds("");
    }
  }, [newProjectOpen, selectableProducts, projectProductId, initialProductId]);

  function openNewProjectModal() {
    projectModalSessionRef.current += 1;
    const preferred =
      (initialProductId
        ? selectableProducts.find((p) => p.product_id === initialProductId)
        : undefined) ?? selectableProducts[0];
    setProjectProductId(preferred?.product_id ?? "");
    setSelectedRepos([]);
    setSelectedEnvNames([]);
    setSelectedActions([]);
    setProjectMaxActiveHours("");
    setUseCeilingActiveSecs(false);
    setProjectMaxAttempts("");
    setProjectMaxReviewRounds("");
    setProjectTitle("");
    setProjectDescription("");
    setProjectFormError(null);
    setNewProjectOpen(true);
  }

  function closeNewProjectModal() {
    projectModalSessionRef.current += 1;
    setNewProjectOpen(false);
    setProjectFormError(null);
  }

  function handleSelectProjectProduct(productId: string) {
    setProjectProductId(productId);
    setSelectedRepos([]);
    setSelectedEnvNames([]);
    setSelectedActions([]);
    setProjectMaxActiveHours("");
    setUseCeilingActiveSecs(false);
    setProjectMaxAttempts("");
    setProjectMaxReviewRounds("");
    setProjectFormError(null);
  }

  const createProjectMutation = useMutation({
    mutationFn: (payload: {
      sessionId: number;
      body: Parameters<typeof api.createProject>[0];
    }) => api.createProject(payload.body),
    onSuccess: (created, variables) => {
      if (projectModalSessionRef.current === variables.sessionId) {
        setNewProjectOpen(false);
        setProjectFormError(null);
      }
      setStatusBanner(`Created project "${created.title}".`);
      void queryClient.invalidateQueries({ queryKey: ["projects"] });
      void queryClient.invalidateQueries({ queryKey: ["dashboard"] });
      void queryClient.invalidateQueries({ queryKey: ["products"] });
    },
    onError: (err, variables) => {
      if (projectModalSessionRef.current !== variables.sessionId) {
        return;
      }
      setProjectFormError(
        err instanceof ApiError ? err.message : "Failed to create project.",
      );
    },
  });

  function handleProjectSubmit(event: FormEvent) {
    event.preventDefault();
    setProjectFormError(null);
    if (!projectTitle.trim()) {
      setProjectFormError("Project title is required.");
      return;
    }
    const effectiveProductId = selectedProduct?.product_id ?? projectProductId;
    if (!effectiveProductId || !selectedProduct) {
      setProjectFormError("Select a product first.");
      return;
    }
    if (
      selectedProduct.allowed_repositories.length > 0 &&
      selectedRepos.length === 0
    ) {
      setProjectFormError("Select at least one repository for this project.");
      return;
    }
    if (
      selectedProduct.allowed_actions.length > 0 &&
      selectedActions.length === 0
    ) {
      setProjectFormError("Select at least one allowed action for this project.");
      return;
    }

    const activeHoursNum = Number(projectMaxActiveHours.trim());
    const attemptsNum = Number(projectMaxAttempts.trim());
    const reviewRoundsNum = Number(projectMaxReviewRounds.trim());
    if (
      !projectMaxActiveHours.trim() ||
      !Number.isFinite(activeHoursNum) ||
      activeHoursNum <= 0
    ) {
      setProjectFormError(
        "Enter an active time guardrail (or click Use Product ceiling).",
      );
      return;
    }
    const maxActiveSecs = useCeilingActiveSecs
      ? selectedProduct.project_guardrails.max_active_secs
      : Math.round(activeHoursNum * 3600);
    if (maxActiveSecs < 1) {
      setProjectFormError("Active time must be at least 1 second.");
      return;
    }
    if (maxActiveSecs > selectedProduct.project_guardrails.max_active_secs) {
      setProjectFormError(
        `Active time cannot exceed the product ceiling (${formatGuardrailDuration(selectedProduct.project_guardrails.max_active_secs)}).`,
      );
      return;
    }
    if (
      !projectMaxAttempts.trim() ||
      !Number.isInteger(attemptsNum) ||
      attemptsNum < 1 ||
      attemptsNum > selectedProduct.project_guardrails.max_attempts
    ) {
      setProjectFormError(
        `Max attempts must be an integer between 1 and ${selectedProduct.project_guardrails.max_attempts}.`,
      );
      return;
    }
    if (
      !projectMaxReviewRounds.trim() ||
      !Number.isInteger(reviewRoundsNum) ||
      reviewRoundsNum < 1 ||
      reviewRoundsNum > selectedProduct.project_guardrails.max_review_rounds
    ) {
      setProjectFormError(
        `Review rounds must be an integer between 1 and ${selectedProduct.project_guardrails.max_review_rounds}.`,
      );
      return;
    }

    const chosenEnvs = selectedProduct.allowed_environments.filter((env) =>
      selectedEnvNames.includes(env.name),
    );

    createProjectMutation.mutate({
      sessionId: projectModalSessionRef.current,
      body: {
        org_id: orgId,
        product_id: effectiveProductId,
        title: projectTitle.trim(),
        description: projectDescription.trim() || undefined,
        allowed_repositories: selectedRepos,
        allowed_environments: chosenEnvs,
        allowed_actions: selectedActions,
        guardrails: {
          max_active_secs: maxActiveSecs,
          max_attempts: attemptsNum,
          max_review_rounds: reviewRoundsNum,
        },
      },
    });
  }

  return {
    newProjectOpen,
    selectableProducts,
    allProductsArchived,
    selectedProduct,
    projectProductId,
    projectTitle,
    setProjectTitle,
    projectDescription,
    setProjectDescription,
    selectedRepos,
    setSelectedRepos,
    selectedEnvNames,
    setSelectedEnvNames,
    selectedActions,
    setSelectedActions,
    projectMaxActiveHours,
    setProjectMaxActiveHours,
    setUseCeilingActiveSecs,
    projectMaxAttempts,
    setProjectMaxAttempts,
    projectMaxReviewRounds,
    setProjectMaxReviewRounds,
    projectFormError,
    isCreating: createProjectMutation.isPending,
    openNewProjectModal,
    closeNewProjectModal,
    handleSelectProjectProduct,
    handleProjectSubmit,
  };
}

export type NewProjectModalState = ReturnType<typeof useNewProjectModal>;
