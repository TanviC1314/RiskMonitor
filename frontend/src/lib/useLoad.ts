import { useCallback, useEffect, useState } from "react";

export interface Loaded<T> {
  data: T | null;
  error: Error | null;
  loading: boolean;
  reload: () => void;
}

/**
 * Loads data when `key` changes, and again every `refreshMs` if given. A refresh that fails keeps
 * what was already shown; a request that has been superseded is cancelled.
 */
export function useLoad<T>(
  key: string,
  load: (signal: AbortSignal) => Promise<T>,
  refreshMs?: number,
): Loaded<T> {
  const [result, setResult] = useState<{ key: string; data: T | null; error: Error | null }>();
  const [attempt, setAttempt] = useState(0);
  const reload = useCallback(() => setAttempt((n) => n + 1), []);

  useEffect(() => {
    const controller = new AbortController();
    let timer: number | undefined;

    const run = async () => {
      try {
        const data = await load(controller.signal);
        if (!controller.signal.aborted) setResult({ key, data, error: null });
      } catch (error) {
        if (controller.signal.aborted) return;
        setResult((old) => ({
          key,
          data: old?.key === key ? old.data : null,
          error: error as Error,
        }));
      }
      // Scheduled after the response, so slow requests never pile up.
      if (refreshMs && !controller.signal.aborted) timer = window.setTimeout(run, refreshMs);
    };
    run();

    return () => {
      controller.abort();
      window.clearTimeout(timer);
    };
    // `load` is a new function on each render; `key` says when its inputs have changed.
  }, [key, attempt, refreshMs]);

  const current = result?.key === key ? result : undefined;
  return {
    data: current?.data ?? null,
    error: current?.error ?? null,
    loading: !current,
    reload,
  };
}
