import type { Severity } from "../api/types.ts";
import { humanise } from "../lib/format.ts";

// Shape as well as colour, so severity is readable without colour vision.
const MARKS: Record<Severity, { fill: string; path: string }> = {
  HIGH: { fill: "fill-high", path: "M6 0 12 11H0Z" },
  MEDIUM: { fill: "fill-medium", path: "M6 0 12 6 6 12 0 6Z" },
  LOW: { fill: "fill-low", path: "M6 1a5 5 0 1 0 0 10A5 5 0 1 0 6 1Z" },
};

export function SeverityBadge({ severity }: { severity: Severity }) {
  const mark = MARKS[severity];
  return (
    <span className="inline-flex items-center gap-1.5">
      <svg viewBox="0 0 12 12" className={`size-3 ${mark.fill}`} aria-hidden="true">
        <path d={mark.path} />
      </svg>
      {humanise(severity)}
    </span>
  );
}
