import { Alert } from "@mantine/core";
import { IconAlertTriangle } from "@tabler/icons-react";

interface Props {
  title?: string;
  error: unknown;
}

export default function ErrorAlert({ title = "Request failed", error }: Props) {
  const message = error instanceof Error ? error.message : String(error);
  return (
    <Alert
      color="red"
      variant="light"
      title={title}
      icon={<IconAlertTriangle />}
      my="md"
    >
      {message}
    </Alert>
  );
}
