import { useRef, useState, type FormEvent } from "react";
import { useMutation, useQueryClient } from "@tanstack/react-query";
import { ApiError } from "../../api/client";
import { useWorkspaceApi } from "../../api/workspace";
import type {
  OwnerProductDetail,
  ProductListResponse,
  ProductStatus,
} from "../../types";

/**
 * Form state and mutation behind the Edit Product modal. Call this from the view rather than the
 * modal: an in-flight update has to outlive the modal being closed or reopened.
 */
export function useEditProductModal({
  setStatusBanner,
}: {
  setStatusBanner: (message: string) => void;
}) {
  const api = useWorkspaceApi();
  const queryClient = useQueryClient();

  const [editTarget, setEditTarget] = useState<OwnerProductDetail | null>(null);
  const [editName, setEditName] = useState("");
  const [editDescription, setEditDescription] = useState("");
  const [editStatus, setEditStatus] = useState<ProductStatus>("active");
  const [editError, setEditError] = useState<string | null>(null);
  const editModalSessionRef = useRef(0);

  function openEditModal(product: OwnerProductDetail) {
    editModalSessionRef.current += 1;
    setEditTarget(product);
    setEditName(product.name);
    setEditDescription(product.description);
    setEditStatus(product.status);
    setEditError(null);
  }

  function closeEditModal() {
    editModalSessionRef.current += 1;
    setEditTarget(null);
    setEditError(null);
  }

  const updateProductMutation = useMutation({
    mutationFn: (payload: {
      sessionId: number;
      productId: string;
      name: string;
      description: string;
      status: ProductStatus;
    }) =>
      api.updateProduct(payload.productId, {
        name: payload.name,
        description: payload.description,
        status: payload.status,
      }),
    onSuccess: (updated, variables) => {
      queryClient.setQueryData<ProductListResponse>(["products"], (prev) =>
        prev
          ? {
              ...prev,
              products: prev.products.map((p) =>
                p.product_id === updated.product_id ? updated : p,
              ),
            }
          : prev,
      );
      if (editModalSessionRef.current === variables.sessionId) {
        setEditTarget(null);
        setEditError(null);
      }
      setStatusBanner(`Updated product "${updated.name}".`);
      void queryClient.invalidateQueries({ queryKey: ["products"] });
      void queryClient.invalidateQueries({ queryKey: ["dashboard"] });
      void queryClient.invalidateQueries({ queryKey: ["projects"] });
      void queryClient.invalidateQueries({ queryKey: ["tickets"] });
      void queryClient.invalidateQueries({ queryKey: ["ticket-detail"] });
      void queryClient.invalidateQueries({ queryKey: ["workspace-search"] });
      void queryClient.invalidateQueries({ queryKey: ["routines"] });
      void queryClient.invalidateQueries({ queryKey: ["inbox"] });
      void queryClient.invalidateQueries({ queryKey: ["chat-sessions"] });
      void queryClient.invalidateQueries({ queryKey: ["chat-session-detail"] });
    },
    onError: (err, variables) => {
      if (editModalSessionRef.current !== variables.sessionId) return;
      setEditError(
        err instanceof ApiError ? err.message : "Failed to update product.",
      );
    },
  });

  function handleEditSubmit(e: FormEvent) {
    e.preventDefault();
    if (!editTarget) return;
    if (!editName.trim()) {
      setEditError("Product name is required.");
      return;
    }
    setEditError(null);
    updateProductMutation.mutate({
      sessionId: editModalSessionRef.current,
      productId: editTarget.product_id,
      name: editName.trim(),
      description: editDescription,
      status: editStatus,
    });
  }

  return {
    editTarget,
    editName,
    setEditName,
    editDescription,
    setEditDescription,
    editStatus,
    setEditStatus,
    editError,
    isUpdating: updateProductMutation.isPending,
    openEditModal,
    closeEditModal,
    handleEditSubmit,
  };
}

export type EditProductModalState = ReturnType<typeof useEditProductModal>;
