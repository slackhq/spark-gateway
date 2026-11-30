import { useQuery } from "@tanstack/react-query";

import { apiGet } from "@/lib/api";

import type { Application } from "./models";

const TERMINAL_STATES = new Set(["COMPLETED", "FAILED", "SUBMISSION_FAILED"]);

export function isTerminal(app?: Application) {
  return TERMINAL_STATES.has(
    app?.sparkApplication.status.applicationState?.state ?? "",
  );
}

// Polls while the application is still in flight, stops once it is terminal.
export function useGetApplication(gatewayId: string, refetchMs = 10_000) {
  return useQuery({
    queryKey: ["application", gatewayId],
    queryFn: () =>
      apiGet<Application>(`applications/${encodeURIComponent(gatewayId)}`),
    refetchInterval: (query) =>
      query.state.error || isTerminal(query.state.data) ? false : refetchMs,
  });
}

export function useGetApplicationLogs(
  gatewayId: string,
  lines: number,
  enabled: boolean,
) {
  return useQuery({
    queryKey: ["application", gatewayId, "logs", lines],
    queryFn: () =>
      apiGet<string>(`applications/${encodeURIComponent(gatewayId)}/logs`, {
        lines: String(lines),
      }),
    enabled,
  });
}
