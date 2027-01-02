import type { RefObject } from "react";
import { ActionIcon } from "../../../components/ActionIcon";
import type { ChatHubBucket } from "../../../lib/chatRuntime";
import type {
  OwnerAgentDetail,
  OwnerProductDetail,
  OwnerProjectDetail,
  OwnerTicketSummary,
} from "../../../types";
import { BUCKET_OPTIONS } from "./chatHubModel";

export interface ChatHubToolbarProps {
  filterPopoverContainerRef: RefObject<HTMLDivElement | null>;
  filterToggleRef: RefObject<HTMLButtonElement | null>;
  newChatTriggerRef: RefObject<HTMLButtonElement | null>;
  searchQuery: string;
  onSearchChange: (value: string) => void;
  filtersOpen: boolean;
  onToggleFilters: () => void;
  activeFilterCount: number;
  hasAnyActiveFilter: boolean;
  onClearFilters: () => void;
  selectableAgentsCount: number;
  onOpenNewChat: () => void;
  bucket: ChatHubBucket;
  bucketCounts: Record<ChatHubBucket, number>;
  onBucketChange: (nextBucket: ChatHubBucket) => void;
  agentFilter: string;
  onAgentFilterChange: (value: string) => void;
  productFilter: string;
  onProductFilterChange: (value: string) => void;
  projectFilter: string;
  onProjectFilterChange: (value: string) => void;
  ticketFilter: string;
  onTicketFilterChange: (value: string) => void;
  agents: readonly OwnerAgentDetail[];
  products: readonly OwnerProductDetail[];
  projects: readonly OwnerProjectDetail[];
  tickets: readonly OwnerTicketSummary[];
}

export function ChatHubToolbar({
  filterPopoverContainerRef,
  filterToggleRef,
  newChatTriggerRef,
  searchQuery,
  onSearchChange,
  filtersOpen,
  onToggleFilters,
  activeFilterCount,
  hasAnyActiveFilter,
  onClearFilters,
  selectableAgentsCount,
  onOpenNewChat,
  bucket,
  bucketCounts,
  onBucketChange,
  agentFilter,
  onAgentFilterChange,
  productFilter,
  onProductFilterChange,
  projectFilter,
  onProjectFilterChange,
  ticketFilter,
  onTicketFilterChange,
  agents,
  products,
  projects,
  tickets,
}: ChatHubToolbarProps) {
  return (
    <div className="chat-hub-toolbar-wrap" ref={filterPopoverContainerRef}>
      <div className="chat-hub-toolbar">
        <input
          type="search"
          className="field-input inbox-field-control chat-hub-search-input"
          aria-label="Search threads"
          placeholder="Search threads..."
          value={searchQuery}
          onChange={(e) => onSearchChange(e.target.value)}
        />
        <button
          ref={filterToggleRef}
          type="button"
          className={`chat-hub-icon-btn${filtersOpen || activeFilterCount > 0 ? " is-active" : ""}`}
          aria-label="Filter threads"
          title="Filter threads"
          aria-expanded={filtersOpen}
          aria-haspopup="dialog"
          onClick={onToggleFilters}
        >
          <svg
            width="14"
            height="14"
            viewBox="0 0 16 16"
            fill="none"
            aria-hidden="true"
          >
            <path
              d="M2.5 3.5h11l-4.2 5v4l-2.6-1.3V8.5l-4.2-5Z"
              stroke="currentColor"
              strokeWidth="1.35"
              strokeLinejoin="round"
            />
          </svg>
          {activeFilterCount > 0 ? (
            <span
              className="chat-hub-filter-badge"
              aria-label={`${activeFilterCount} active ${activeFilterCount === 1 ? "filter" : "filters"}`}
            >
              {activeFilterCount}
            </span>
          ) : null}
        </button>
        <button
          ref={newChatTriggerRef}
          type="button"
          className="header-action is-primary"
          aria-label="New Chat"
          title="New Chat"
          disabled={selectableAgentsCount === 0}
          onClick={onOpenNewChat}
        >
          <ActionIcon name="plus" />
          <span>New Chat</span>
        </button>
      </div>

      {filtersOpen ? (
        <div
          className="chat-hub-filter-popover"
          role="dialog"
          aria-label="Thread filters"
        >
          <div className="chat-hub-filter-popover-head">
            <span className="chat-hub-filter-popover-title">Filters</span>
            {hasAnyActiveFilter ? (
              <button
                type="button"
                className="roster-inline-link chat-hub-clear-filters"
                onClick={onClearFilters}
              >
                Clear filters
              </button>
            ) : null}
          </div>

          {/* Bucket Filter Pills */}
          <div
            className="chat-hub-buckets"
            role="tablist"
            aria-label="Thread buckets"
          >
            {BUCKET_OPTIONS.map((opt) => {
              const active = bucket === opt.id;
              const count = bucketCounts[opt.id];
              return (
                <button
                  key={opt.id}
                  type="button"
                  role="tab"
                  aria-selected={active}
                  className={`chat-hub-bucket-btn${active ? " is-active" : ""}`}
                  onClick={() => onBucketChange(opt.id)}
                >
                  <span>{opt.label}</span>
                  <span className="chat-hub-bucket-count">{count}</span>
                </button>
              );
            })}
          </div>

          {/* Entity Filters */}
          <div
            className="chat-hub-filters"
            role="group"
            aria-label="Filter threads"
          >
            <select
              aria-label="Filter by Agent"
              className="field-select inbox-field-control chat-hub-filter-select"
              value={agentFilter}
              onChange={(e) => onAgentFilterChange(e.target.value)}
            >
              <option value="">All Agents</option>
              {agents.map((a) => (
                <option key={a.id} value={a.id}>
                  {a.name}
                </option>
              ))}
            </select>

            <select
              aria-label="Filter by Product"
              className="field-select inbox-field-control chat-hub-filter-select"
              value={productFilter}
              onChange={(e) => onProductFilterChange(e.target.value)}
            >
              <option value="">All Products</option>
              {products.map((p) => (
                <option key={p.product_id} value={p.product_id}>
                  {p.name}
                </option>
              ))}
            </select>

            <select
              aria-label="Filter by Project"
              className="field-select inbox-field-control chat-hub-filter-select"
              value={projectFilter}
              onChange={(e) => onProjectFilterChange(e.target.value)}
            >
              <option value="">All Projects</option>
              {projects.map((p) => (
                <option key={p.id} value={p.id}>
                  {p.title}
                </option>
              ))}
            </select>

            <select
              aria-label="Filter by Ticket"
              className="field-select inbox-field-control chat-hub-filter-select"
              value={ticketFilter}
              onChange={(e) => onTicketFilterChange(e.target.value)}
            >
              <option value="">All Tickets</option>
              {tickets.map((t) => (
                <option key={t.id} value={t.id}>
                  {t.title}
                </option>
              ))}
            </select>
          </div>
        </div>
      ) : null}
    </div>
  );
}
