export function ErrorNotice({ error, onRetry }: { error: Error; onRetry: () => void }) {
  return (
    <div role="alert" className="panel mb-3 flex items-center gap-3 border-high px-3 py-2 text-sm">
      <span className="grow">{error.message}</span>
      <button type="button" className="button" onClick={onRetry}>
        Try again
      </button>
    </div>
  );
}
