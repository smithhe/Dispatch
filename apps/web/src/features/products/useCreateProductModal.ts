import { useRef, useState, type FormEvent } from "react";
import { useMutation, useQueryClient } from "@tanstack/react-query";
import { ApiError } from "../../api/client";
import { useWorkspaceApi } from "../../api/workspace";
import type {
  EnvironmentTier,
  ProductListResponse,
  TargetEnvironment,
} from "../../types";

/**
 * Form state and mutation behind the `+ New Product` modal. Call this from the view rather than
 * the modal: an in-flight create has to outlive the modal being closed or reopened.
 */
export function useCreateProductModal({
  setStatusBanner,
}: {
  setStatusBanner: (message: string) => void;
}) {
  const api = useWorkspaceApi();
  const queryClient = useQueryClient();

  const [newProductOpen, setNewProductOpen] = useState(false);
  const [newName, setNewName] = useState("");
  const [newSlug, setNewSlug] = useState("");
  const [slugTouched, setSlugTouched] = useState(false);
  const [newDescription, setNewDescription] = useState("");
  const [initialRepos, setInitialRepos] = useState<string[]>([]);
  const [initialRepoDraft, setInitialRepoDraft] = useState("");
  const [initialEnvs, setInitialEnvs] = useState<TargetEnvironment[]>([]);
  const [initialEnvName, setInitialEnvName] = useState("");
  const [initialEnvTier, setInitialEnvTier] =
    useState<EnvironmentTier>("staging");
  const [createError, setCreateError] = useState<string | null>(null);
  const createModalSessionRef = useRef(0);

  function openNewProductModal() {
    createModalSessionRef.current += 1;
    setNewName("");
    setNewSlug("");
    setSlugTouched(false);
    setNewDescription("");
    setInitialRepos([]);
    setInitialRepoDraft("");
    setInitialEnvs([]);
    setInitialEnvName("");
    setInitialEnvTier("staging");
    setCreateError(null);
    setNewProductOpen(true);
  }

  function closeNewProductModal() {
    createModalSessionRef.current += 1;
    setNewProductOpen(false);
    setCreateError(null);
  }

  const createProductMutation = useMutation({
    mutationFn: (payload: {
      sessionId: number;
      body: Parameters<typeof api.createProduct>[0];
    }) => api.createProduct(payload.body),
    onSuccess: (created, variables) => {
      queryClient.setQueryData<ProductListResponse>(["products"], (prev) =>
        prev
          ? { ...prev, products: [...prev.products, created] }
          : { org_id: created.org_id, products: [created] },
      );
      if (createModalSessionRef.current === variables.sessionId) {
        setNewProductOpen(false);
        setCreateError(null);
      }
      setStatusBanner(`Created product "${created.name}".`);
      void queryClient.invalidateQueries({ queryKey: ["products"] });
      void queryClient.invalidateQueries({ queryKey: ["dashboard"] });
      void queryClient.invalidateQueries({ queryKey: ["projects"] });
    },
    onError: (err, variables) => {
      if (createModalSessionRef.current !== variables.sessionId) return;
      setCreateError(
        err instanceof ApiError ? err.message : "Failed to create product.",
      );
    },
  });

  function handleCreateSubmit(e: FormEvent) {
    e.preventDefault();
    if (!newName.trim()) {
      setCreateError("Product name is required.");
      return;
    }
    setCreateError(null);
    const trimmedSlug = newSlug.trim();
    createProductMutation.mutate({
      sessionId: createModalSessionRef.current,
      body: {
        name: newName.trim(),
        slug: trimmedSlug || undefined,
        description: newDescription,
        allowed_repositories:
          initialRepos.length > 0 ? [...initialRepos] : undefined,
        allowed_environments:
          initialEnvs.length > 0 ? [...initialEnvs] : undefined,
      },
    });
  }

  function handleAddInitialRepo() {
    const cleaned = initialRepoDraft.trim().toLowerCase();
    if (!cleaned) return;
    if (!initialRepos.includes(cleaned)) {
      setInitialRepos((prev) => [...prev, cleaned]);
    }
    setInitialRepoDraft("");
  }

  function handleAddInitialEnv() {
    const cleaned = initialEnvName.trim().toLowerCase();
    if (!cleaned) return;
    setInitialEnvs((prev) => [
      ...prev.filter((item) => item.name !== cleaned),
      { name: cleaned, tier: initialEnvTier },
    ]);
    setInitialEnvName("");
  }

  return {
    newProductOpen,
    newName,
    setNewName,
    newSlug,
    setNewSlug,
    slugTouched,
    setSlugTouched,
    newDescription,
    setNewDescription,
    initialRepos,
    setInitialRepos,
    initialRepoDraft,
    setInitialRepoDraft,
    initialEnvs,
    setInitialEnvs,
    initialEnvName,
    setInitialEnvName,
    initialEnvTier,
    setInitialEnvTier,
    createError,
    isCreating: createProductMutation.isPending,
    openNewProductModal,
    closeNewProductModal,
    handleCreateSubmit,
    handleAddInitialRepo,
    handleAddInitialEnv,
  };
}

export type CreateProductModalState = ReturnType<typeof useCreateProductModal>;
