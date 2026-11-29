import { createFileRoute } from "@tanstack/react-router";

import ApplicationDetails from "@/features/applications/components/ApplicationDetails";

export const Route = createFileRoute("/applications/$gatewayId")({
  component: RouteComponent,
});

function RouteComponent() {
  const { gatewayId } = Route.useParams();
  return <ApplicationDetails gatewayId={gatewayId} />;
}
