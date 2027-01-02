import { useEffect, useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { useNavigate } from "@tanstack/react-router";
import { ApiError } from "../api/client";
import { useWorkspaceApi } from "../api/workspace";
import { AgentChatPanel } from "../components/AgentChatPanel";
import { CreateProductModal } from "../features/products/CreateProductModal";
import { EditProductModal } from "../features/products/EditProductModal";
import { ProductOverviewCard } from "../features/products/ProductOverviewCard";
import { ProductPolicyDrawer } from "../features/products/ProductPolicyDrawer";
import { useCreateProductModal } from "../features/products/useCreateProductModal";
import { useEditProductModal } from "../features/products/useEditProductModal";
import { resolveProductName } from "../lib/format";

export function ProductsView() {
  const api = useWorkspaceApi();
  const navigate = useNavigate();

  const productsQuery = useQuery({
    queryKey: ["products"],
    queryFn: ({ signal }) => api.listProducts(undefined, signal),
    staleTime: 15_000,
    retry: false,
  });

  const productChatsQuery = useQuery({
    queryKey: ["chat-sessions", { scopeKind: "product", includeArchived: false }],
    queryFn: ({ signal }) =>
      api.listChatSessions({ scope_kind: "product" }, signal),
    staleTime: 15_000,
    retry: false,
  });

  // Page-level status banner
  const [statusBanner, setStatusBanner] = useState<string | null>(null);

  const createModal = useCreateProductModal({ setStatusBanner });
  const { newProductOpen, openNewProductModal, closeNewProductModal } =
    createModal;
  const editModal = useEditProductModal({ setStatusBanner });
  const { editTarget, openEditModal, closeEditModal } = editModal;

  // Secondary Policy & Safety drawer state (track by product_id so cache refreshes stay live)
  const [policyProductId, setPolicyProductId] = useState<string | null>(null);

  // Product-scoped Agent Chat drawer state (tracked by product_id so cache refreshes stay live)
  const [chatProductId, setChatProductId] = useState<string | null>(null);

  const products = productsQuery.data?.products ?? [];
  const totalActiveProjects = products.reduce(
    (sum, p) => sum + p.active_project_count,
    0,
  );
  const totalTickets = products.reduce((sum, p) => sum + p.ticket_count, 0);
  const policyProduct =
    policyProductId !== null
      ? (products.find((p) => p.product_id === policyProductId) ?? null)
      : null;
  const chatProduct =
    chatProductId !== null
      ? (products.find((p) => p.product_id === chatProductId) ?? null)
      : null;
  const activeChatCountByProduct = new Map<string, number>();
  for (const session of productChatsQuery.data?.sessions ?? []) {
    if (session.product_id && session.status === "active") {
      activeChatCountByProduct.set(
        session.product_id,
        (activeChatCountByProduct.get(session.product_id) ?? 0) + 1,
      );
    }
  }

  useEffect(() => {
    if (!newProductOpen && !editTarget) return;
    function handleKeyDown(e: KeyboardEvent) {
      if (e.key !== "Escape" || e.defaultPrevented) return;
      e.preventDefault();
      if (editTarget) {
        closeEditModal();
      } else if (newProductOpen) {
        closeNewProductModal();
      }
    }
    window.addEventListener("keydown", handleKeyDown);
    return () => window.removeEventListener("keydown", handleKeyDown);
  }, [newProductOpen, editTarget]);

  return (
    <div className="prod-page">
      <header className="proj-header">
        <div className="proj-header-copy">
          <span className="dash-eyebrow">Workspace</span>
          <div className="proj-title-row">
            <h1 className="dash-hero-title">Products</h1>
            {productsQuery.data ? (
              <span className="agents-count-meta">
                {products.length}{" "}
                {products.length === 1 ? "product" : "products"} ·{" "}
                {totalActiveProjects} active{" "}
                {totalActiveProjects === 1 ? "project" : "projects"} ·{" "}
                {totalTickets} {totalTickets === 1 ? "ticket" : "tickets"}
              </span>
            ) : null}
          </div>
        </div>

        <div className="proj-header-controls">
          <button
            type="button"
            className={`dash-action-icon${productsQuery.isFetching ? " is-spinning" : ""}`}
            aria-label="Refresh"
            title="Refresh products"
            onClick={() => {
              void productsQuery.refetch();
              void productChatsQuery.refetch();
            }}
          >
            <svg
              width="14"
              height="14"
              viewBox="0 0 16 16"
              fill="none"
              aria-hidden="true"
            >
              <path
                d="M13.5 8a5.5 5.5 0 1 1-1.35-3.6M13.5 2.75v2.75h-2.75"
                stroke="currentColor"
                strokeWidth="1.45"
                strokeLinecap="round"
                strokeLinejoin="round"
              />
            </svg>
          </button>
          <button
            type="button"
            className="dash-action-btn dash-action-primary"
            onClick={openNewProductModal}
          >
            + New Product
          </button>
        </div>
      </header>

      {statusBanner ? (
        <div className="success-banner" role="status">
          <span>{statusBanner}</span>
          <button
            type="button"
            className="inbox-banner-dismiss"
            aria-label="Dismiss notification"
            onClick={() => setStatusBanner(null)}
          >
            ×
          </button>
        </div>
      ) : null}

      {productsQuery.isError && productsQuery.data ? (
        <div className="offline-banner" role="status">
          <span>
            Unable to refresh products from dispatch-server. Showing last loaded
            data.
          </span>
          <button
            type="button"
            className="btn btn-sm"
            onClick={() => void productsQuery.refetch()}
          >
            Retry
          </button>
        </div>
      ) : null}

      {productsQuery.isLoading && !productsQuery.data ? (
        <section className="inbox-empty-card">
          <p className="inbox-empty-sub">Loading products...</p>
        </section>
      ) : productsQuery.isError && !productsQuery.data ? (
        <div className="offline-banner" role="status">
          <span>
            {productsQuery.error instanceof ApiError &&
            productsQuery.error.status === 401
              ? "Owner sign-in is required to view and manage products."
              : "Unable to load products from dispatch-server."}
          </span>
          <button
            type="button"
            className="btn btn-sm"
            onClick={() => void productsQuery.refetch()}
          >
            Retry
          </button>
        </div>
      ) : products.length === 0 ? (
        <section className="inbox-empty-card">
          <h2 className="inbox-empty-title">No Products Yet</h2>
          <p className="inbox-empty-sub">
            Create your first product to organize projects, tickets, routines,
            and attached repository safety policies.
          </p>
          <button
            type="button"
            className="dash-action-btn dash-action-primary"
            onClick={openNewProductModal}
          >
            + New Product
          </button>
        </section>
      ) : (
        <div className="prod-stack">
          {products.map((product) => (
            <ProductOverviewCard
              key={product.product_id}
              product={product}
              chatCount={activeChatCountByProduct.get(product.product_id) ?? 0}
              onOpenChats={(target) => setChatProductId(target.product_id)}
              onEditProduct={openEditModal}
              onOpenPolicy={(target) => setPolicyProductId(target.product_id)}
            />
          ))}
        </div>
      )}

      {/* + New Product Modal */}
      {newProductOpen ? <CreateProductModal form={createModal} /> : null}

      {/* Edit Product Identity Modal */}
      {editTarget ? <EditProductModal form={editModal} /> : null}

      {/* Secondary Policy & Safety Drawer */}
      {policyProduct ? (
        <ProductPolicyDrawer
          key={policyProduct.product_id}
          product={policyProduct}
          onClose={() => setPolicyProductId(null)}
        />
      ) : null}

      {/* Product-Scoped Interactive Agent Chat Drawer */}
      {chatProduct ? (
        <AgentChatPanel
          key={chatProduct.product_id}
          variant="drawer"
          orgId={productsQuery.data?.org_id}
          scopeKind="product"
          productId={chatProduct.product_id}
          productName={resolveProductName(
            chatProduct.product_id,
            chatProduct.name,
          )}
          defaultPinned
          isScopeArchived={chatProduct.status === "archived"}
          onNavigateAgentSettings={(agentId) =>
            void navigate({ to: "/agents", search: { configure: agentId } })
          }
          onNavigateHosts={() =>
            void navigate({ to: "/settings", search: { tab: "hosts" } })
          }
          onOpenCommsRoom={(roomId) => {
            setChatProductId(null);
            void navigate({ to: "/comms", search: { room: roomId } });
          }}
          onClose={() => setChatProductId(null)}
        />
      ) : null}
    </div>
  );
}
