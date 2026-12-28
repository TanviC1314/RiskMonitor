// Times are shown in UTC and labelled as such, so analysts in different places read the same value.

export function formatTime(iso: string, milliseconds = false): string {
  const date = new Date(iso);
  if (Number.isNaN(date.getTime())) return iso;
  const text = date.toISOString();
  return `${text.slice(0, 10)} ${text.slice(11, milliseconds ? 23 : 19)}`;
}

/** "opposite_activity" or "OPPOSITE_EXECUTION" to "Opposite activity" / "Opposite execution". */
export function humanise(name: string): string {
  const words = name.replaceAll("_", " ").toLowerCase();
  return words.charAt(0).toUpperCase() + words.slice(1);
}

/** A value from an event payload, which may lack the field. */
export function cell(value: unknown): string {
  return value === undefined || value === null || value === "" ? "—" : String(value);
}

export function share(points: number, maximum: number): number {
  return maximum > 0 ? Math.min(1, Math.max(0, points / maximum)) : 0;
}
