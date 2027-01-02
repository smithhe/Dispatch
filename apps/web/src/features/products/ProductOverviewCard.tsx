import { useNavigate } from "@tanstack/react-router";
import {
  formatProductStatusLabel,
  productStatusPillClass,
  resolveProductName,
  summarizeAgentScope,
} from "../../lib/format";
import type { OwnerProductDetail } from "../../types";

export function ProductOverviewCard({
  product,
  chatCount,
  onOpenChats,
  onEditProduct,
  onOpenPolicy,
}: {
  product: OwnerProductDetail;
  chatCount: number;
  onOpenChats: (product: OwnerProductDetail) => void;
  onEditProduct: (product: OwnerProductDetail) => void;
  onOpenPolicy: (product: OwnerProductDetail) => void;
}) {
  const navigate = useNavigate();
  const displayName = resolveProductName(product.product_id, product.name);
  const autoMergeSet = new Set(product.auto_merge_repositories);

  return (
    <article
      className={`prod-card${product.status === "archived" ? " is-archived" : ""}`}
      aria-label={`Product ${displayName}`}
    >
      <header className="prod-card-head">
        <div className="prod-identity">
          <span className="prod-icon" aria-hidden="true">
            <svg width="16" height="16" viewBox="0 0 16 16" fill="none">
              <path
                d="M8 1.8l5.5 3.1v6.2L8 14.2l-5.5-3.1V4.9L8 1.8z"
                stroke="currentColor"
                strokeWidth="1.35"
                strokeLinejoin="round"
              />
              <path
                d="M8 8v6.2M8 8l5.5-3.1M8 8L2.5 4.9"
                stroke="currentColor"
                strokeWidth="1.15"
                strokeLinejoin="round"
                opacity="0.55"
              />
            </svg>
          </span>

          <div className="prod-identity-copy">
            <div className="prod-title-line">
              <h2
                className="prod-card-title"
                title={`Slug: ${product.slug} · ID: ${product.product_id}`}
              >
                {displayName}
              </h2>
              <span className={productStatusPillClass(product.status)}>
                {formatProductStatusLabel(product.status)}
              </span>
              {product.slug ? (
                <span className="prod-slug-tag">/{product.slug}</span>
              ) : null}
            </div>
            <p
              className={`prod-card-desc${product.description.trim() ? "" : " is-empty"}`}
            >
              {product.description.trim() || "No product description yet."}
            </p>
          </div>
        </div>

        <div className="prod-head-actions">
          <button
            type="button"
            className="inbox-btn roster-btn-sm prod-chats-btn"
            onClick={() => onOpenChats(product)}
          >
            <span>Chats</span>
            {chatCount > 0 ? (
              <span
                className="prod-chat-count-badge"
                aria-label={`${chatCount} active ${chatCount === 1 ? "chat" : "chats"}`}
              >
                {chatCount}
              </span>
            ) : null}
          </button>
          <button
            type="button"
            className="inbox-btn roster-btn-sm"
            onClick={() => onEditProduct(product)}
          >
            Edit Product
          </button>
          <button
            type="button"
            className="inbox-btn roster-btn-sm"
            onClick={() => onOpenPolicy(product)}
          >
            Policy &amp; Safety
          </button>
        </div>
      </header>

      {/* Linked repositories */}
      <div className="prod-repo-strip" aria-label="Linked repositories">
        {product.allowed_repositories.length === 0 ? (
          <span className="prod-drawer-sub">No repositories linked yet</span>
        ) : (
          product.allowed_repositories.map((repo) => (
            <span key={repo} className="prod-repo-chip">
              <span>{repo}</span>
              {autoMergeSet.has(repo) ? (
                <span className="prod-repo-automerge-badge">auto-merge</span>
              ) : null}
            </span>
          ))
        )}
      </div>

      {/* Compact work rollups */}
      <div className="prod-rollup-grid">
        <div className="prod-rollup-cell">
          <span className="prod-rollup-label">Active Projects</span>
          <div className="prod-rollup-value-row">
            <span className="prod-rollup-value">
              {product.active_project_count}
            </span>
            <span className="prod-rollup-sub">
              of {product.project_count}{" "}
              {product.project_count === 1 ? "project" : "projects"}
            </span>
          </div>
        </div>

        <div className="prod-rollup-cell">
          <span className="prod-rollup-label">Tickets</span>
          <div className="prod-rollup-value-row">
            <span className="prod-rollup-value">{product.ticket_count}</span>
            {product.blocked_tickets > 0 ? (
              <span className="prod-blocked-highlight">
                {product.blocked_tickets} blocked
              </span>
            ) : null}
            <span className="prod-rollup-sub">
              {product.in_progress_tickets} in progress · {product.done_tickets}{" "}
              done
            </span>
          </div>
        </div>

        <div className="prod-rollup-cell">
          <span className="prod-rollup-label">Routines</span>
          <div className="prod-rollup-value-row">
            <span className="prod-rollup-value">{product.routine_count}</span>
            <span className="prod-rollup-sub">scheduled</span>
          </div>
        </div>
      </div>

      {/* Footer: secondary scope summary + direct navigation */}
      <footer className="prod-card-foot">
        <span className="prod-policy-hint">
          {summarizeAgentScope({
            repositories: product.allowed_repositories,
            environments: product.allowed_environments,
            actions: product.allowed_actions,
            autoMergeRepositories: product.auto_merge_repositories,
          })}
        </span>
        <div className="prod-nav-links">
          <button
            type="button"
            className="dash-text-link"
            onClick={() =>
              void navigate({
                to: "/projects",
                search: { productId: product.product_id },
              })
            }
          >
            Projects →
          </button>
          <button
            type="button"
            className="dash-text-link"
            onClick={() =>
              void navigate({
                to: "/board",
                search: { productId: product.product_id },
              })
            }
          >
            Board →
          </button>
        </div>
      </footer>
    </article>
  );
}
