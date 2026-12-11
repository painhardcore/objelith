export function Mark({ className }: { className?: string }) {
  return (
    <svg viewBox="0 0 32 32" aria-hidden="true" className={className}>
      <rect x="5" y="4" width="6" height="24" rx="1" className="fill-current" />
      <rect x="13" y="4" width="6" height="24" rx="1" className="fill-current" />
      <rect x="21" y="4" width="6" height="24" rx="1" className="fill-parity" />
    </svg>
  )
}
