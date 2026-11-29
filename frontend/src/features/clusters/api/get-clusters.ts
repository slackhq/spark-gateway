import { useQuery } from "@tanstack/react-query";

import { apiGet } from "@/lib/api";

import type { Cluster } from "./models";

export function useGetClusters() {
  return useQuery({
    queryKey: ["clusters"],
    queryFn: () => apiGet<Cluster[]>("clusters"),
    // Cluster config is static for the lifetime of a gateway process.
    staleTime: Infinity,
  });
}
