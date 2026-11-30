import {
  AppShell,
  Group,
  Text,
  UnstyledButton,
  useComputedColorScheme,
  useMantineColorScheme,
} from "@mantine/core";
import { IconBolt, IconMoon, IconSun, IconSunMoon } from "@tabler/icons-react";
import type { PropsWithChildren } from "react";

import { Anchor } from "@/components/ui/Links";

import classes from "./AppLayout.module.css";

const nextScheme = { auto: "light", light: "dark", dark: "auto" } as const;
const schemeIcons = { auto: IconSun, light: IconMoon, dark: IconSunMoon };

export default function AppLayout({ children }: PropsWithChildren) {
  const computed = useComputedColorScheme();
  const { colorScheme, setColorScheme } = useMantineColorScheme();
  const SchemeIcon = schemeIcons[colorScheme];
  const light = computed === "light";

  return (
    <AppShell padding="md" header={{ height: 56 }}>
      <AppShell.Header>
        <Group
          h="100%"
          px="md"
          justify="space-between"
          c={light ? "white" : undefined}
          bg={light ? "blue" : undefined}
        >
          <Group gap="lg">
            <Group gap={6}>
              <IconBolt size={28} />
              <Text fw={700}>Spark Gateway</Text>
            </Group>
            <Anchor
              to="/"
              className={classes.link}
              activeOptions={{ exact: true, includeSearch: false }}
            >
              Applications
            </Anchor>
            <Anchor to="/clusters" className={classes.link}>
              Clusters
            </Anchor>
          </Group>
          <UnstyledButton
            aria-label="Toggle color scheme"
            title={`Color scheme: ${colorScheme}`}
            onClick={() => setColorScheme(nextScheme[colorScheme])}
          >
            <SchemeIcon size={22} stroke={1.5} />
          </UnstyledButton>
        </Group>
      </AppShell.Header>
      <AppShell.Main>{children}</AppShell.Main>
    </AppShell>
  );
}
