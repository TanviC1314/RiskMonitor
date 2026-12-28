import type { AlertDetail, AlertSummary, Page, Severity } from "./types.ts";

export interface AlertFilters {
  severity: Severity | "";
  account_id: string;
  instrument_id: string;
  min_score: string;
}

export const NO_FILTERS: AlertFilters = {
  severity: "",
  account_id: "",
  instrument_id: "",
  min_score: "",
};

export class ApiError extends Error {
  readonly code: string;

  constructor(code: string, message: string) {
    super(message);
    this.name = "ApiError";
    this.code = code;
  }
}

const UNREACHABLE = "The API did not respond. Check that it is running on 127.0.0.1:8000.";

export type Fetcher = (url: string, init?: RequestInit) => Promise<Response>;

interface ErrorBody {
  error?: { code?: string; message?: string; details?: { field: string; message: string }[] };
}

async function request<T>(url: string, signal?: AbortSignal, fetcher: Fetcher = fetch): Promise<T> {
  let response: Response;
  try {
    response = await fetcher(url, { signal, headers: { Accept: "application/json" } });
  } catch (error) {
    if (signal?.aborted) throw error;
    throw new ApiError("UNREACHABLE", UNREACHABLE);
  }
  if (response.ok) return (await response.json()) as T;

  // The API always answers with this shape; anything else came from the proxy in front of it.
  const body = (await response.json().catch(() => ({}))) as ErrorBody;
  if (!body.error?.code) throw new ApiError("UNREACHABLE", UNREACHABLE);
  const details = body.error.details?.map((d) => `${d.field}: ${d.message}`).join("; ");
  throw new ApiError(body.error.code, details || body.error.message || "request failed");
}

export function alertsUrl(filters: AlertFilters, limit: number, cursor: string | null): string {
  const query = new URLSearchParams({ limit: String(limit) });
  for (const [name, value] of Object.entries(filters)) {
    if (value.trim()) query.set(name, value.trim());
  }
  if (cursor) query.set("cursor", cursor);
  return `/api/v1/alerts?${query}`;
}

export function fetchAlerts(
  filters: AlertFilters,
  limit: number,
  cursor: string | null,
  signal?: AbortSignal,
  fetcher?: Fetcher,
): Promise<Page<AlertSummary>> {
  return request(alertsUrl(filters, limit, cursor), signal, fetcher);
}

export function fetchAlert(
  alertId: string,
  signal?: AbortSignal,
  fetcher?: Fetcher,
): Promise<AlertDetail> {
  return request(`/api/v1/alerts/${encodeURIComponent(alertId)}`, signal, fetcher);
}
