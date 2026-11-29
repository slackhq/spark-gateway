const BASE_URL = "/api/v1";

export async function apiGet<T>(
  path: string,
  params?: Record<string, string | undefined>,
): Promise<T> {
  const search = new URLSearchParams();
  for (const [key, value] of Object.entries(params ?? {})) {
    if (value) search.set(key, value);
  }
  const query = search.size ? `?${search.toString()}` : "";

  const resp = await fetch(`${BASE_URL}/${path}${query}`, {
    credentials: "same-origin",
  });
  if (!resp.ok) {
    let message = `${resp.status} ${resp.statusText}`;
    try {
      const payload = await resp.json();
      if (payload?.error) message = payload.error;
    } catch {
      // non-JSON error body, keep the status text
    }
    throw new Error(message);
  }
  return (await resp.json()) as T;
}
