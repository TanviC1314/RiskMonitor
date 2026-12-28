import type { ScoreComponent } from "../api/types.ts";
import { humanise, share } from "../lib/format.ts";

/** One meter per component: points earned against the most that component can give. */
export function ScoreBreakdown({ components }: { components: ScoreComponent[] }) {
  return (
    <ul className="space-y-3">
      {components.map((component) => (
        <li key={component.name}>
          <div className="flex justify-between gap-4 text-sm">
            <span>{humanise(component.name)}</span>
            <span className="tabular-nums">
              {component.points} <span className="text-ink-2">of {component.maximum}</span>
            </span>
          </div>
          <div className="my-1 h-2 rounded-r bg-track" aria-hidden="true">
            <div
              className="h-2 rounded-r bg-accent"
              style={{ width: `${share(component.points, component.maximum) * 100}%` }}
            />
          </div>
          <p className="text-xs text-ink-2">{component.explanation}</p>
        </li>
      ))}
    </ul>
  );
}
