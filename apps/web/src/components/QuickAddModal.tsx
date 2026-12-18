import { type FormEvent, useEffect, useMemo, useRef, useState } from "react";
import { useMutation, useQueryClient } from "@tanstack/react-query";
import { useNavigate } from "@tanstack/react-router";
import { ApiError } from "../api/client";
import { useWorkspaceApi } from "../api/workspace";
import { formatRuntimeLabel, resolveProductName } from "../lib/format";
import type {
  DashboardProjectSummary,
  OwnerAgentSummary,
  OwnerProductSummary,
  TicketKind,
  TicketStage,
} from "../types";

export interface QuickAddModalProps {
  open: boolean;
  onClose: () => void;
  orgId?: string;
  products: OwnerProductSummary[];
  projects: DashboardProjectSummary[];
  agents: OwnerAgentSummary[];
}

export function QuickAddModal({
  open,
  onClose,
  orgId,
  products,
  projects,
  agents,
}: QuickAddModalProps) {
  const api = useWorkspaceApi();
  const queryClient = useQueryClient();
  const navigate = useNavigate();

  const [title, setTitle] = useState("");
  const [description, setDescription] = useState("");
  const [productId, setProductId] = useState("");
  const [projectId, setProjectId] = useState("");
  const [kind, setKind] = useState<TicketKind>("code");
  const [stage, setStage] = useState<TicketStage>("backlog");
  const [assignedAgentId, setAssignedAgentId] = useState("");
  const [errorMessage, setErrorMessage] = useState<string | null>(null);
  const openRef = useRef(open);
  const openSessionRef = useRef(0);
  openRef.current = open;

  useEffect(() => {
    openSessionRef.current += 1;
    setErrorMessage(null);
  }, [open]);

  const activeProducts = useMemo(
    () => products.filter((p) => p.status !== "archived"),
    [products],
  );
  const allProductsArchived =
    products.length > 0 && activeProducts.length === 0;

  useEffect(() => {
    if (!open) {
      return;
    }
    if (products.length > 0) {
      const currentIsActive = activeProducts.some(
        (p) => p.product_id === productId,
      );
      const nextProduct = currentIsActive
        ? productId
        : (activeProducts[0]?.product_id ?? "");
      const productChanged = nextProduct !== productId;
      if (productChanged) {
        setProductId(nextProduct);
      }
      const matchingProjects = nextProduct
        ? projects.filter((p) => p.product_id === nextProduct)
        : [];
      if (matchingProjects.length === 0) {
        const belongsToDifferentProduct =
          projectId !== "" &&
          projects.some(
            (p) => p.id === projectId && p.product_id !== nextProduct,
          );
        if (
          projectId !== "" &&
          (!nextProduct || productChanged || belongsToDifferentProduct)
        ) {
          setProjectId("");
        }
      } else if (!matchingProjects.some((p) => p.id === projectId)) {
        setProjectId(matchingProjects[0]?.id ?? "");
      }
      return;
    }

    const matchingProjects = productId
      ? projects.filter((p) => p.product_id === productId)
      : projects;
    if (
      matchingProjects.length > 0 &&
      !matchingProjects.some((p) => p.id === projectId)
    ) {
      setProjectId(matchingProjects[0]?.id ?? "");
    }
  }, [open, products, activeProducts, projects, productId, projectId]);

  useEffect(() => {
    if (!open) return;
    function onKeyDown(event: KeyboardEvent) {
      if (event.key === "Escape") {
        event.preventDefault();
        onClose();
      }
    }
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, [open, onClose]);

  const createMutation = useMutation({
    mutationFn: (vars: { session: number }) => {
      void vars.session;
      return api.createTicket({
        org_id: orgId || undefined,
        product_id: productId.trim(),
        project_id: projectId.trim(),
        title: title.trim(),
        description: description.trim() || undefined,
        kind,
        stage,
        assigned_agent_id: assignedAgentId || undefined,
      });
    },
    onSuccess: (created, vars) => {
      void queryClient.invalidateQueries({ queryKey: ["tickets"] });
      void queryClient.invalidateQueries({ queryKey: ["dashboard"] });
      void queryClient.invalidateQueries({ queryKey: ["products"] });
      if (!openRef.current || openSessionRef.current !== vars.session) {
        return;
      }
      setTitle("");
      setDescription("");
      setAssignedAgentId("");
      setErrorMessage(null);
      onClose();
      void navigate({ to: "/board", search: { ticket: created.id } });
    },
    onError: (err, vars) => {
      if (!openRef.current || openSessionRef.current !== vars.session) {
        return;
      }
      setErrorMessage(
        err instanceof ApiError
          ? err.message
          : "Unable to create ticket. Verify server connection and inputs.",
      );
    },
  });

  if (!open) {
    return null;
  }

  const projectsForProduct =
    allProductsArchived || (products.length > 0 && !productId)
      ? []
      : productId
        ? projects.filter((p) => p.product_id === productId)
        : projects;

  function handleSubmit(event: FormEvent) {
    event.preventDefault();
    if (allProductsArchived) {
      setErrorMessage(
        "All products are archived. Unarchive or create a product before adding tickets.",
      );
      return;
    }
    if (!title.trim()) {
      setErrorMessage("Title is required.");
      return;
    }
    if (!productId.trim() || !projectId.trim()) {
      setErrorMessage("Product and Project are required.");
      return;
    }
    const chosenProduct = products.find((p) => p.product_id === productId);
    if (chosenProduct?.status === "archived") {
      setErrorMessage("Cannot create tickets under an archived product.");
      return;
    }
    setErrorMessage(null);
    createMutation.mutate({ session: openSessionRef.current });
  }

  return (
    <div
      className="modal-backdrop"
      role="presentation"
      onClick={(event) => {
        if (event.target === event.currentTarget) {
          onClose();
        }
      }}
    >
      <div
        className="modal-dialog"
        role="dialog"
        aria-modal="true"
        aria-labelledby="quick-add-title"
      >
        <div className="modal-head">
          <h2 id="quick-add-title" className="modal-title">
            Quick Add Ticket
          </h2>
          <button type="button" className="btn btn-sm" onClick={onClose}>
            Close
          </button>
        </div>

        <form onSubmit={handleSubmit}>
          <div className="modal-body">
            {errorMessage ? (
              <div className="form-error" role="alert">
                {errorMessage}
              </div>
            ) : null}

            <div className="form-field">
              <label htmlFor="qa-title">Title</label>
              <input
                id="qa-title"
                className="field-input"
                type="text"
                value={title}
                onChange={(e) => setTitle(e.target.value)}
                placeholder="Implement bounded retry backoff for webhook sync"
                autoFocus
                required
              />
            </div>

            <div className="form-row-2">
              <div className="form-field">
                <label htmlFor="qa-product">Product</label>
                {products.length > 0 ? (
                  <>
                    <select
                      id="qa-product"
                      className="field-select"
                      value={productId}
                      disabled={allProductsArchived}
                      onChange={(e) => {
                        const nextProduct = e.target.value;
                        setProductId(nextProduct);
                        const firstProject = projects.find(
                          (p) => p.product_id === nextProduct,
                        );
                        setProjectId(firstProject?.id ?? "");
                      }}
                    >
                      {allProductsArchived ? (
                        <option value="">No active products available</option>
                      ) : null}
                      {products.map((p) => (
                        <option
                          key={p.product_id}
                          value={p.product_id}
                          disabled={p.status === "archived"}
                        >
                          {resolveProductName(p.product_id, p.name)}
                          {p.status === "archived" ? " (Archived)" : ""}
                        </option>
                      ))}
                    </select>
                    {allProductsArchived ? (
                      <span className="field-hint" role="status">
                        All products are archived. Unarchive or create a product
                        to add tickets.
                      </span>
                    ) : null}
                  </>
                ) : (
                  <input
                    id="qa-product"
                    className="field-input"
                    type="text"
                    value={productId}
                    onChange={(e) => setProductId(e.target.value)}
                    placeholder="prod_core"
                    required
                  />
                )}
              </div>

              <div className="form-field">
                <label htmlFor="qa-project">Project</label>
                {projectsForProduct.length > 0 ? (
                  <select
                    id="qa-project"
                    className="field-select"
                    value={projectId}
                    disabled={allProductsArchived}
                    onChange={(e) => setProjectId(e.target.value)}
                  >
                    {projectsForProduct.map((p) => (
                      <option key={p.id} value={p.id}>
                        {p.title}
                      </option>
                    ))}
                  </select>
                ) : (
                  <input
                    id="qa-project"
                    className="field-input"
                    type="text"
                    value={projectId}
                    disabled={allProductsArchived}
                    onChange={(e) => setProjectId(e.target.value)}
                    placeholder="proj_1"
                    required
                  />
                )}
              </div>
            </div>

            <div className="form-row-2">
              <div className="form-field">
                <label htmlFor="qa-stage">Initial Stage</label>
                <select
                  id="qa-stage"
                  className="field-select"
                  value={stage}
                  onChange={(e) => setStage(e.target.value as TicketStage)}
                >
                  <option value="backlog">Backlog</option>
                  <option value="ready">Ready</option>
                </select>
              </div>

              <div className="form-field">
                <label htmlFor="qa-kind">Kind</label>
                <select
                  id="qa-kind"
                  className="field-select"
                  value={kind}
                  onChange={(e) => setKind(e.target.value as TicketKind)}
                >
                  <option value="code">Code (requires PR + verification)</option>
                  <option value="non_code">Non-Code (verification only)</option>
                </select>
              </div>
            </div>

            <div className="form-field">
              <label htmlFor="qa-agent">Assignee (Optional)</label>
              <select
                id="qa-agent"
                className="field-select"
                value={assignedAgentId}
                onChange={(e) => setAssignedAgentId(e.target.value)}
              >
                <option value="">Unassigned</option>
                {agents.map((agent) => (
                  <option key={agent.id} value={agent.id}>
                    {agent.name} · {formatRuntimeLabel(agent.runtime)}
                  </option>
                ))}
              </select>
            </div>

            <div className="form-field">
              <label htmlFor="qa-desc">Description</label>
              <textarea
                id="qa-desc"
                className="field-textarea"
                value={description}
                onChange={(e) => setDescription(e.target.value)}
                placeholder="Acceptance criteria, target repository, verification notes..."
              />
            </div>
          </div>

          <div className="modal-footer">
            <button type="button" className="btn" onClick={onClose}>
              Cancel
            </button>
            <button
              type="submit"
              className="btn btn-primary"
              disabled={createMutation.isPending || allProductsArchived}
            >
              {createMutation.isPending ? "Creating..." : "Create Ticket"}
            </button>
          </div>
        </form>
      </div>
    </div>
  );
}
