import { Badge } from "@mantine/core";

import type { AppState } from "../api/models";

const colors: Partial<Record<AppState, { color: string; variant?: string }>> = {
  COMPLETED: { color: "green" },
  SUCCEEDING: { color: "green", variant: "light" },
  RUNNING: { color: "blue" },
  SUBMITTED: { color: "blue", variant: "light" },
  PENDING_RERUN: { color: "yellow", variant: "light" },
  INVALIDATING: { color: "yellow", variant: "light" },
  FAILING: { color: "red", variant: "light" },
  FAILED: { color: "red" },
  SUBMISSION_FAILED: { color: "red" },
};

export function stateLabel(state?: AppState) {
  return state || "NEW";
}

export default function StateBadge({ state }: { state?: AppState }) {
  const style = (state && colors[state]) || { color: "gray", variant: "light" };
  return (
    <Badge color={style.color} variant={style.variant ?? "filled"}>
      {stateLabel(state)}
    </Badge>
  );
}
