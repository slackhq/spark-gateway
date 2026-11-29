import { Center, Stack, Text, Title } from "@mantine/core";
import { createRootRoute, Outlet } from "@tanstack/react-router";

import AppLayout from "@/components/layouts/AppLayout";
import { Anchor } from "@/components/ui/Links";

export const Route = createRootRoute({
  component: RootComponent,
  notFoundComponent: NotFound,
});

function RootComponent() {
  return (
    <AppLayout>
      <Outlet />
    </AppLayout>
  );
}

function NotFound() {
  return (
    <Center mt="xl">
      <Stack align="center" gap="xs">
        <Title order={3}>Page not found</Title>
        <Text c="dimmed">
          Back to <Anchor to="/">applications</Anchor>
        </Text>
      </Stack>
    </Center>
  );
}
