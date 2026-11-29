export function formatTime(value?: string | null): string {
  if (!value) return "-";
  const date = new Date(value);
  return isNaN(date.getTime()) ? "-" : date.toLocaleString();
}

export function formatDuration(start?: string | null, end?: string | null) {
  if (!start) return "-";
  const startMs = new Date(start).getTime();
  const endMs = end ? new Date(end).getTime() : Date.now();
  if (isNaN(startMs) || isNaN(endMs) || endMs < startMs) return "-";

  const totalSeconds = Math.floor((endMs - startMs) / 1000);
  const h = Math.floor(totalSeconds / 3600);
  const m = Math.floor((totalSeconds % 3600) / 60);
  const s = totalSeconds % 60;
  if (h) return `${h}h ${m}m`;
  if (m) return `${m}m ${s}s`;
  return `${s}s`;
}

// statusUrlTemplates may be configured without a scheme (e.g. "logs.domain.com/...").
export function toHref(url?: string): string | undefined {
  if (!url) return undefined;
  return /^[a-z][a-z0-9+.-]*:\/\//i.test(url) ? url : `https://${url}`;
}
