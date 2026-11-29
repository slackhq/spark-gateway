import { keepPreviousData, useQuery } from "@tanstack/react-query";

import { apiGet } from "@/lib/api";

import type { ApplicationSummary } from "./models";

export function useGetApplications(
  cluster?: string,
  namespace?: string,
  refetchInterval?: number,
) {
  return useQuery({
    queryKey: ["applications", cluster, namespace],
    queryFn: () =>
      apiGet<ApplicationSummary[]>("applications", { cluster, namespace }),
    enabled: !!cluster,
    refetchInterval,
    placeholderData: keepPreviousData,
  });
}
