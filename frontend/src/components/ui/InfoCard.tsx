import { Card, Text } from "@mantine/core";
import type { PropsWithChildren } from "react";

interface Props extends PropsWithChildren {
  title: string;
}

export default function InfoCard({ title, children }: Props) {
  return (
    <Card withBorder>
      <Card.Section p="md">
        <Text fz="xs" fw="bold" tt="uppercase">
          {title}
        </Text>
        {children}
      </Card.Section>
    </Card>
  );
}
