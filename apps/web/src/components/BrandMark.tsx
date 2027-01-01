export function BrandMark({ size = 30 }: { size?: number }) {
  return (
    <span className="brand-mark" aria-hidden="true">
      <svg width={size} height={size} viewBox="0 0 32 32" fill="none">
        <path
          d="M4.2 6.8 L6.8 4.2 H16.0 L20.0 6.2 L17.4 7.7 L15.2 6.8 H7.6 L7.1 7.3 V24.5 L7.6 25.0 H15.4 L22.8 20.8 V15.6 L25.8 11.8 V22.4 L16.2 27.8 H6.8 L4.2 25.2 Z"
          fill="#8DA4BE"
        />
        <path d="M28.2 4.6 L14.4 16.2 L13.7 20.3 L16.6 17.7 Z" fill="#3B72D9" />
        <path d="M28.2 4.6 L9.6 14.4 L14.4 16.2 Z" fill="#6EA8FE" />
        <path d="M28.2 4.6 L16.1 17.2 L18.4 21.3 Z" fill="#EEF5FF" />
      </svg>
    </span>
  );
}
