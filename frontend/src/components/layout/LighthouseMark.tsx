export function LighthouseMark({ className = "h-5 w-5" }: { className?: string }) {
  return (
    <svg
      viewBox="0 0 24 24"
      fill="none"
      aria-hidden="true"
      className={className}
    >
      <rect width="24" height="24" rx="5" fill="#0B1423" />
      <path d="M9.5 19L10.4 9.5H13.6L14.5 19H9.5Z" fill="#E2E8F0" />
      <rect x="9.5" y="6.5" width="5" height="3" rx="0.75" fill="#94A3B8" />
      <circle cx="12" cy="8" r="1.4" fill="var(--accent-brand-beacon)" />
      <path d="M10.5 6.5L12 4.5L13.5 6.5H10.5Z" fill="#E2E8F0" />
      <path d="M7 19H17" stroke="#94A3B8" strokeWidth="1.5" strokeLinecap="round" />
    </svg>
  );
}
