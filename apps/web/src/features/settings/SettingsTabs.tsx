import type { OwnerSettingsResponse } from "../../types";

export type SettingsTab = "general" | "hosts" | "models" | "linear" | "system";

export function SettingsTabs({
  activeTab,
  selectTab,
  onlineHostsCount,
  totalHostsCount,
  data,
}: {
  activeTab: SettingsTab;
  selectTab: (tab: SettingsTab) => void;
  onlineHostsCount: number;
  totalHostsCount: number;
  data: OwnerSettingsResponse | undefined;
}) {
  return (
    <nav
      className="settings-tabs"
      role="tablist"
      aria-label="Settings sections"
    >
      <button
        type="button"
        role="tab"
        aria-selected={activeTab === "general"}
        className={`settings-tab-btn${activeTab === "general" ? " active" : ""}`}
        onClick={() => selectTab("general")}
      >
        <svg
          width="13"
          height="13"
          viewBox="0 0 16 16"
          fill="none"
          aria-hidden="true"
        >
          <circle
            cx="8"
            cy="8"
            r="2.4"
            stroke="currentColor"
            strokeWidth="1.35"
          />
          <path
            d="M8 2v1.6M8 12.4V14M2 8h1.6M12.4 8H14M3.75 3.75l1.15 1.15M11.1 11.1l1.15 1.15M12.25 3.75L11.1 4.9M4.9 11.1l-1.15 1.15"
            stroke="currentColor"
            strokeWidth="1.3"
            strokeLinecap="round"
          />
        </svg>
        <span>General</span>
      </button>

      <button
        type="button"
        role="tab"
        aria-selected={activeTab === "hosts"}
        className={`settings-tab-btn${activeTab === "hosts" ? " active" : ""}`}
        onClick={() => selectTab("hosts")}
      >
        <svg
          width="13"
          height="13"
          viewBox="0 0 16 16"
          fill="none"
          aria-hidden="true"
        >
          <rect
            x="2.25"
            y="2.75"
            width="11.5"
            height="4.25"
            rx="1.1"
            stroke="currentColor"
            strokeWidth="1.35"
          />
          <rect
            x="2.25"
            y="9"
            width="11.5"
            height="4.25"
            rx="1.1"
            stroke="currentColor"
            strokeWidth="1.35"
          />
          <circle cx="4.75" cy="4.85" r="0.7" fill="currentColor" />
          <circle cx="4.75" cy="11.15" r="0.7" fill="currentColor" />
        </svg>
        <span>Hosts</span>
        {totalHostsCount > 0 ? (
          <span className="settings-tab-count">
            {onlineHostsCount}/{totalHostsCount}
          </span>
        ) : null}
      </button>

      <button
        type="button"
        role="tab"
        aria-selected={activeTab === "models"}
        className={`settings-tab-btn${activeTab === "models" ? " active" : ""}`}
        onClick={() => selectTab("models")}
      >
        <svg
          width="16"
          height="16"
          viewBox="0 0 16 16"
          fill="none"
          aria-hidden="true"
        >
          <path
            d="m8 2 6 3-6 3-6-3 6-3ZM2 8l6 3 6-3M2 11l6 3 6-3"
            stroke="currentColor"
            strokeWidth="1.35"
            strokeLinejoin="round"
          />
        </svg>
        Models
      </button>

      <button
        type="button"
        role="tab"
        aria-selected={activeTab === "linear"}
        className={`settings-tab-btn${activeTab === "linear" ? " active" : ""}`}
        onClick={() => selectTab("linear")}
      >
        <svg
          width="13"
          height="13"
          viewBox="0 0 16 16"
          fill="none"
          aria-hidden="true"
        >
          <path
            d="M3 5h10M3 8h6M3 11h8"
            stroke="currentColor"
            strokeWidth="1.4"
            strokeLinecap="round"
          />
        </svg>
        <span>Linear Sync</span>
        {data ? (
          <span className="settings-tab-count">
            {data.linear_team_mappings.length}
          </span>
        ) : null}
      </button>

      <button
        type="button"
        role="tab"
        aria-selected={activeTab === "system"}
        className={`settings-tab-btn${activeTab === "system" ? " active" : ""}`}
        onClick={() => selectTab("system")}
      >
        <svg
          width="13"
          height="13"
          viewBox="0 0 16 16"
          fill="none"
          aria-hidden="true"
        >
          <path
            d="M8 2.2l5 2.2v3.7c0 3-2.1 5.1-5 6-2.9-.9-5-3-5-6V4.4l5-2.2z"
            stroke="currentColor"
            strokeWidth="1.35"
            strokeLinejoin="round"
          />
        </svg>
        <span>System &amp; Auth</span>
      </button>
    </nav>
  );
}
