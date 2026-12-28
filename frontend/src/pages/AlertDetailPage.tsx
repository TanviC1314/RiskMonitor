import type { ReactNode } from "react";

import { fetchAlert } from "../api/client.ts";
import type { AlertDetail } from "../api/types.ts";
import { ErrorNotice } from "../components/ErrorNotice.tsx";
import { EvidenceTable } from "../components/EvidenceTable.tsx";
import { ScoreBreakdown } from "../components/ScoreBreakdown.tsx";
import { SeverityBadge } from "../components/SeverityBadge.tsx";
import { formatTime, humanise } from "../lib/format.ts";
import { useLoad } from "../lib/useLoad.ts";

export function AlertDetailPage({ alertId }: { alertId: string }) {
  const { data, error, loading, reload } = useLoad(alertId, (signal) =>
    fetchAlert(alertId, signal),
  );

  return (
    <>
      <a href="#/" className="mb-3 inline-block text-sm text-link underline">
        Back to the queue
      </a>
      {error && <ErrorNotice error={error} onRetry={reload} />}
      {loading && <p className="text-sm text-ink-2">Loading alert…</p>}
      {data && <Alert alert={data} />}
    </>
  );
}

function Alert({ alert }: { alert: AlertDetail }) {
  return (
    <article className="space-y-4">
      <div className="flex flex-wrap items-baseline gap-x-4 gap-y-1">
        <h1 className="text-xl font-semibold">{humanise(alert.category)} indicator</h1>
        <SeverityBadge severity={alert.severity} />
        <p>
          <span className="text-2xl font-semibold">{alert.risk_score.toFixed(1)}</span>
          <span className="text-ink-2"> of 100, for review priority. Not a probability.</span>
        </p>
      </div>

      <dl className="panel grid grid-cols-1 gap-3 p-4 sm:grid-cols-2 lg:grid-cols-3">
        <Fact label="Account">{alert.account_id}</Fact>
        <Fact label="Instrument">{alert.instrument_id}</Fact>
        <Fact label="Raised">{formatTime(alert.detected_at)}</Fact>
        <Fact label="Activity">
          {formatTime(alert.event_from)} to {formatTime(alert.event_to).slice(11)}
        </Fact>
        <Fact label="Alert ID">
          <span className="font-mono text-xs">{alert.alert_id}</span>
        </Fact>
        <Fact label="Trade IDs">{alert.transaction_ids.join(", ")}</Fact>
      </dl>

      <p className="panel p-4">{alert.explanation}</p>

      <div className="grid gap-4 lg:grid-cols-2">
        <section className="panel p-4">
          <h2 className="mb-3 font-semibold">How the score is made up</h2>
          <ScoreBreakdown components={alert.score_breakdown} />
        </section>
        <section className="panel p-4">
          <h2 className="mb-3 font-semibold">Rules that fired</h2>
          {alert.triggered_rules.map((rule) => (
            <div key={rule.rule_id}>
              <p className="mb-2 text-sm">
                {humanise(rule.rule_id)}, version {rule.version}
              </p>
              <dl className="grid grid-cols-[1fr_auto] gap-x-4 text-sm">
                {Object.entries(rule.parameters).map(([name, value]) => (
                  <div key={name} className="contents">
                    <dt className="text-ink-2">{humanise(name)}</dt>
                    <dd className="text-right tabular-nums">{value}</dd>
                  </div>
                ))}
              </dl>
            </div>
          ))}
        </section>
      </div>

      <section>
        <h2 className="mb-2 font-semibold">Evidence</h2>
        <EvidenceTable evidence={alert.evidence} />
      </section>
    </article>
  );
}

function Fact({ label, children }: { label: string; children: ReactNode }) {
  return (
    <div>
      <dt className="text-xs text-ink-2">{label}</dt>
      <dd className="text-sm break-words">{children}</dd>
    </div>
  );
}
