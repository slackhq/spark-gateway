import { createFileRoute } from "@tanstack/react-router";

import ApplicationsTable from "@/features/applications/components/ApplicationsTable";

export interface ApplicationsSearch {
  cluster?: string;
  namespace?: string;
  state?: string;
  q?: string;
  page?: number;
}

const str = (v: unknown) => (typeof v === "string" && v ? v : undefined);

export const Route = createFileRoute("/")({
  validateSearch: (search: Record<string, unknown>): ApplicationsSearch => {
    const page = Number(search.page);
    return {
      cluster: str(search.cluster),
      namespace: str(search.namespace),
      state: str(search.state),
      q: str(search.q),
      page: Number.isInteger(page) && page > 1 ? page : undefined,
    };
  },
  component: RouteComponent,
});

function RouteComponent() {
  return <ApplicationsTable search={Route.useSearch()} />;
}
