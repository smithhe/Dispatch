import type { useNavigate } from "@tanstack/react-router";
import {
  formatProductStatusLabel,
  productStatusPillClass,
  resolveProductName,
} from "../../lib/format";
import type { OwnerProductSummary } from "../../types";

export function ProductsSection({
  products,
  navigate,
}: {
  products: OwnerProductSummary[];
  navigate: ReturnType<typeof useNavigate>;
}) {
  return (
    <section className="dash-surface" aria-label="Workspace products">
      <div className="dash-surface-head">
        <div className="dash-surface-title-group">
          <h2 className="dash-surface-title">Products</h2>
          <span className="dash-inline-meta">
            {products.length}{" "}
            {products.length === 1 ? "product" : "products"}
          </span>
        </div>
        <button
          type="button"
          className="dash-text-link"
          onClick={() => void navigate({ to: "/products" })}
        >
          All Products →
        </button>
      </div>
      <div className="dash-products-strip">
        {products.map((prod) => (
          <button
            key={prod.product_id}
            type="button"
            className="dash-product-tile"
            onClick={() =>
              void navigate({
                to: "/board",
                search: { productId: prod.product_id },
              })
            }
          >
            <div className="dash-product-tile-head">
              <span className="dash-product-tile-name">
                {resolveProductName(prod.product_id, prod.name)}
              </span>
              <span className={productStatusPillClass(prod.status)}>
                {formatProductStatusLabel(prod.status)}
              </span>
            </div>
            <span className="dash-product-tile-meta">
              {prod.project_count}{" "}
              {prod.project_count === 1 ? "project" : "projects"} ·{" "}
              {prod.ticket_count}{" "}
              {prod.ticket_count === 1 ? "ticket" : "tickets"}
            </span>
          </button>
        ))}
      </div>
    </section>
  );
}
