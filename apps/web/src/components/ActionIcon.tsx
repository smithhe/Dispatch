const PATHS = {
  plus: "M8 3.25v9.5M3.25 8h9.5",
  pause: "M5.5 3.5v9M10.5 3.5v9",
  play: "M5 3.4v9.2L12.4 8 5 3.4Z",
  close: "M4 4l8 8M12 4l-8 8",
  rename: "M3 13l.7-2.9 7-7a1.3 1.3 0 0 1 1.9 0l.3.3a1.3 1.3 0 0 1 0 1.9l-7 7L3 13ZM9.6 4.2l2.2 2.2",
  pin: "M5.75 2.5h4.5M6.5 2.5v4L4.25 9.25h7.5L9.5 6.5v-4M8 9.25v4.25",
  snooze: "M8 2.5a5.5 5.5 0 1 0 0 11 5.5 5.5 0 0 0 0-11ZM8 5v3.2l2.1 1.3",
  archive: "M2.5 3.25h11v2.5h-11v-2.5ZM3.5 5.75v7h9v-7M6.5 8.5h3",
  restore: "M3 8a5 5 0 1 0 1.6-3.7L3 5.8M3 2.75v3.05h3.05",
  room: "M2.5 3.75A1.75 1.75 0 0 1 4.25 2h7.5A1.75 1.75 0 0 1 13.5 3.75v5.5A1.75 1.75 0 0 1 11.75 11H6.2l-2.8 2.4c-.36.3-.9.05-.9-.42V3.75Z",
  check: "M3.5 8.5l3 3 6-6.5",
  chevron: "M6 3.75L10.25 8 6 12.25",
  back: "M13 8H3.5M7.25 4L3.25 8l4 4",
} as const;

export type ActionIconName = keyof typeof PATHS;

/** Decorative stroke icon for buttons that already carry a text label. */
export function ActionIcon({
  name,
  size = 15,
}: {
  name: ActionIconName;
  size?: number;
}) {
  return (
    <svg
      className="action-icon"
      width={size}
      height={size}
      viewBox="0 0 16 16"
      fill="none"
      aria-hidden="true"
    >
      <path
        d={PATHS[name]}
        stroke="currentColor"
        strokeWidth="1.5"
        strokeLinecap="round"
        strokeLinejoin="round"
      />
    </svg>
  );
}
