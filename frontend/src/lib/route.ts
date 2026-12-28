export type Route = { page: "queue" } | { page: "alert"; alertId: string };

const ALERT = /^#\/alerts\/([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})$/i;

export function parseRoute(hash: string): Route {
  const alertId = ALERT.exec(hash)?.[1];
  return alertId ? { page: "alert", alertId } : { page: "queue" };
}

export const alertHref = (alertId: string): string => `#/alerts/${alertId}`;
