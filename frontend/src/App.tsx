import { useEffect, useState } from "react";

import { NO_FILTERS } from "./api/client.ts";
import { parseRoute } from "./lib/route.ts";
import { AlertDetailPage } from "./pages/AlertDetailPage.tsx";
import { AlertQueuePage, type QueueState } from "./pages/AlertQueuePage.tsx";

export function App() {
  const [route, setRoute] = useState(() => parseRoute(window.location.hash));
  // Held here so filters and page position survive a visit to an alert.
  const [queue, setQueue] = useState<QueueState>({ filters: NO_FILTERS, cursors: [] });

  useEffect(() => {
    const follow = () => {
      setRoute(parseRoute(window.location.hash));
      window.scrollTo(0, 0);
    };
    window.addEventListener("hashchange", follow);
    return () => window.removeEventListener("hashchange", follow);
  }, []);

  return (
    <div className="mx-auto max-w-6xl px-4 py-6">
      <header className="mb-4">
        <a href="#/" className="text-lg font-semibold">
          SentinelTrade
        </a>
        <p className="text-sm text-ink-2">
          Synthetic data. An alert is a reason to review activity, not a finding of misconduct.
        </p>
      </header>
      <main>
        {route.page === "alert" ? (
          <AlertDetailPage key={route.alertId} alertId={route.alertId} />
        ) : (
          <AlertQueuePage state={queue} onChange={setQueue} />
        )}
      </main>
      <footer className="mt-8 border-t border-line pt-3 text-xs text-ink-2">
        Independent portfolio project, not affiliated with any financial institution. Times are UTC.
      </footer>
    </div>
  );
}
