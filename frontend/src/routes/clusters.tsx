import { createFileRoute } from "@tanstack/react-router";

import ClustersTable from "@/features/clusters/components/ClustersTable";

export const Route = createFileRoute("/clusters")({
  component: ClustersTable,
});
