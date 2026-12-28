import { type FormEvent, useState } from "react";

import { type AlertFilters, alertsUrl, fetchAlerts, NO_FILTERS } from "../api/client.ts";
import type { Severity } from "../api/types.ts";
import { ErrorNotice } from "../components/ErrorNotice.tsx";
import { SeverityBadge } from "../components/SeverityBadge.tsx";
import { formatTime, humanise } from "../lib/format.ts";
import { alertHref } from "../lib/route.ts";
import { useLoad } from "../lib/useLoad.ts";

const PAGE_SIZE = 25;
const REFRESH_MS = 10_000;
// The API's rule for identifiers, so the browser can explain a mistake before it is sent.
const IDENTIFIER = {
  pattern: "[A-Za-z0-9_\\-]+",
  maxLength: 64,
  title: "Letters, digits, hyphens and underscores only",
};

export interface QueueState {
  filters: AlertFilters;
  /** Cursors of the pages before this one, then this one's. Empty on the first page. */
  cursors: string[];
}

export function AlertQueuePage({
  state,
  onChange,
}: {
  state: QueueState;
  onChange: (state: QueueState) => void;
}) {
  const cursor = state.cursors.at(-1) ?? null;
  const { data, error, loading, reload } = useLoad(
    alertsUrl(state.filters, PAGE_SIZE, cursor),
    (signal) => fetchAlerts(state.filters, PAGE_SIZE, cursor, signal),
    REFRESH_MS,
  );
  const filtered = Object.values(state.filters).some(Boolean);

  return (
    <section aria-labelledby="queue-title">
      <h1 id="queue-title" className="mb-3 text-xl font-semibold">
        Alert queue
      </h1>
      <Filters
        key={JSON.stringify(state.filters)}
        initial={state.filters}
        onApply={(filters) => onChange({ filters, cursors: [] })}
      />
      {error && <ErrorNotice error={error} onRetry={reload} />}

      {data && data.items.length > 0 && (
        <div className="panel overflow-x-auto">
          <table className="data-table">
            <thead>
              <tr>
                <th>Severity</th>
                <th>Score</th>
                <th>Indicator</th>
                <th>Account</th>
                <th>Instrument</th>
                <th>Activity began</th>
                <th>Raised</th>
                <th>
                  <span className="sr-only">Open</span>
                </th>
              </tr>
            </thead>
            <tbody>
              {data.items.map((alert) => (
                <tr key={alert.alert_id}>
                  <td>
                    <SeverityBadge severity={alert.severity} />
                  </td>
                  <td>{alert.risk_score.toFixed(1)}</td>
                  <td>{humanise(alert.category)}</td>
                  <td>{alert.account_id}</td>
                  <td>{alert.instrument_id}</td>
                  <td>{formatTime(alert.event_from)}</td>
                  <td>{formatTime(alert.detected_at)}</td>
                  <td>
                    <a
                      className="text-link underline"
                      href={alertHref(alert.alert_id)}
                      aria-label={`Review alert for ${alert.account_id} on ${alert.instrument_id}`}
                    >
                      Review
                    </a>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}

      {loading && <p className="text-sm text-ink-2">Loading alerts…</p>}
      {data && data.items.length === 0 && (
        <p className="panel px-3 py-6 text-center text-sm text-ink-2">
          {filtered ? "No alerts match these filters." : "No alerts have been raised yet."}
        </p>
      )}

      <nav aria-label="Pages" className="mt-3 flex items-center gap-2">
        <button
          type="button"
          className="button"
          disabled={state.cursors.length === 0}
          onClick={() => onChange({ ...state, cursors: state.cursors.slice(0, -1) })}
        >
          Newer
        </button>
        <button
          type="button"
          className="button"
          disabled={!data?.next_cursor}
          onClick={() => onChange({ ...state, cursors: [...state.cursors, data!.next_cursor!] })}
        >
          Older
        </button>
        <span className="text-xs text-ink-2">
          Page {state.cursors.length + 1}. Refreshes every {REFRESH_MS / 1000} seconds.
        </span>
      </nav>
    </section>
  );
}

function Filters({
  initial,
  onApply,
}: {
  initial: AlertFilters;
  onApply: (filters: AlertFilters) => void;
}) {
  const [draft, setDraft] = useState(initial);
  const set = (change: Partial<AlertFilters>) => setDraft({ ...draft, ...change });
  const submit = (event: FormEvent) => {
    event.preventDefault();
    onApply(draft);
  };

  return (
    <form onSubmit={submit} className="mb-3 flex flex-wrap items-end gap-3">
      <label className="text-xs text-ink-2">
        Severity
        <select
          className="control mt-1 block"
          value={draft.severity}
          onChange={(e) => set({ severity: e.target.value as Severity | "" })}
        >
          <option value="">All</option>
          <option value="HIGH">High</option>
          <option value="MEDIUM">Medium</option>
          <option value="LOW">Low</option>
        </select>
      </label>
      <label className="text-xs text-ink-2">
        Account
        <input
          className="control mt-1 block w-36"
          placeholder="ACC-000005"
          {...IDENTIFIER}
          value={draft.account_id}
          onChange={(e) => set({ account_id: e.target.value })}
        />
      </label>
      <label className="text-xs text-ink-2">
        Instrument
        <input
          className="control mt-1 block w-32"
          placeholder="INS-008"
          {...IDENTIFIER}
          value={draft.instrument_id}
          onChange={(e) => set({ instrument_id: e.target.value })}
        />
      </label>
      <label className="text-xs text-ink-2">
        Minimum score
        <input
          className="control mt-1 block w-28"
          type="number"
          min={0}
          max={100}
          step="any"
          value={draft.min_score}
          onChange={(e) => set({ min_score: e.target.value })}
        />
      </label>
      <button type="submit" className="button">
        Apply
      </button>
      <button type="button" className="button" onClick={() => onApply(NO_FILTERS)}>
        Clear
      </button>
    </form>
  );
}
