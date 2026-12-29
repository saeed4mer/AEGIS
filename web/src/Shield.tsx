type ShieldPathsProps = {
  className?: string;
};

export function ShieldPaths({ className }: ShieldPathsProps) {
  return (
    <g className={className} aria-hidden="true">
      <path
        className="shield-rim"
        fill="none"
        stroke="currentColor"
        strokeWidth="4.6"
        d="M9 5h46l4 4v24c0 12-8.8 22.4-27 34C13.8 55.4 5 45 5 33V9z"
      />
      <path
        className="shield-left"
        fill="currentColor"
        d="M26.9 14.3h2.9v8.1l-5.1 14h5.1v4.8h-6.9l-4.7 12.4-4.5-3.4z"
      />
      <path
        className="shield-right"
        fill="currentColor"
        d="M37.1 14.3h-2.9v8.1l5.1 14h-5.1v4.8h6.9l4.7 12.4 4.5-3.4z"
      />
    </g>
  );
}

export function Shield({ className }: ShieldPathsProps) {
  return (
    <svg className={className} viewBox="0 0 64 72" aria-hidden="true">
      <ShieldPaths />
    </svg>
  );
}
