import {
  Alert,
  Button,
  Code,
  CopyButton,
  Group,
  ScrollArea,
  Select,
  SimpleGrid,
  Skeleton,
  Stack,
  Table,
  Tabs,
  Text,
  Title,
} from "@mantine/core";
import {
  IconArrowLeft,
  IconExternalLink,
  IconRefresh,
} from "@tabler/icons-react";
import { useState } from "react";

import ErrorAlert from "@/components/ui/ErrorAlert";
import InfoCard from "@/components/ui/InfoCard";
import { Anchor } from "@/components/ui/Links";
import { formatDuration, formatTime, toHref } from "@/lib/format";

import {
  useGetApplication,
  useGetApplicationLogs,
} from "../api/get-application";
import StateBadge from "./StateBadge";

const LOG_LINE_OPTIONS = ["100", "500", "1000", "5000"];

export default function ApplicationDetails({
  gatewayId,
}: {
  gatewayId: string;
}) {
  const [tab, setTab] = useState<string | null>("logs");
  const { data, isLoading, error } = useGetApplication(gatewayId);

  const app = data?.sparkApplication;
  const status = app?.status;
  const links = [
    { label: "Spark UI", url: data?.sparkLogURLs.sparkUI },
    { label: "Spark History", url: data?.sparkLogURLs.sparkHistoryUI },
    { label: "Logs", url: data?.sparkLogURLs.logsUI },
  ];

  return (
    <Stack gap="md">
      <Anchor to="/" size="sm">
        <Group gap={4}>
          <IconArrowLeft size={14} /> Applications
        </Group>
      </Anchor>

      <Group justify="space-between">
        <Group gap="sm">
          <Title order={2} size="h3" ff="monospace">
            {gatewayId}
          </Title>
          {status && <StateBadge state={status.applicationState?.state} />}
        </Group>
        <Group gap="xs">
          {links.map(({ label, url }) => (
            <Button
              key={label}
              component="a"
              href={toHref(url)}
              target="_blank"
              rel="noreferrer"
              variant="light"
              size="xs"
              disabled={!url}
              rightSection={<IconExternalLink size={14} />}
            >
              {label}
            </Button>
          ))}
        </Group>
      </Group>

      {error && <ErrorAlert title="Failed to load application" error={error} />}

      {status?.applicationState?.errorMessage && (
        <Alert color="red" variant="light" title="Error">
          <Text size="sm" ff="monospace" style={{ whiteSpace: "pre-wrap" }}>
            {status.applicationState.errorMessage}
          </Text>
        </Alert>
      )}

      <Skeleton visible={isLoading}>
        <SimpleGrid cols={{ base: 2, sm: 3, lg: 5 }}>
          <Field label="Cluster" value={data?.cluster} />
          <Field label="Namespace" value={app?.metadata.namespace} />
          <Field label="User" value={data?.user} />
          <Field label="Spark app ID" value={status?.sparkApplicationId} mono />
          <Field label="Driver pod" value={status?.driverInfo?.podName} mono />
          <Field
            label="Submitted"
            value={formatTime(status?.lastSubmissionAttemptTime)}
          />
          <Field
            label="Terminated"
            value={formatTime(status?.terminationTime)}
          />
          <Field
            label="Duration"
            value={formatDuration(
              status?.lastSubmissionAttemptTime,
              status?.terminationTime,
            )}
          />
          <Field
            label="Submission attempts"
            value={String(status?.submissionAttempts ?? 0)}
          />
          <Field
            label="Execution attempts"
            value={String(status?.executionAttempts ?? 0)}
          />
        </SimpleGrid>
      </Skeleton>

      <Tabs value={tab} onChange={setTab} keepMounted={false}>
        <Tabs.List>
          <Tabs.Tab value="logs">Driver logs</Tabs.Tab>
          <Tabs.Tab value="spec">Spec</Tabs.Tab>
          <Tabs.Tab value="status">Status</Tabs.Tab>
          <Tabs.Tab value="metadata">Labels &amp; annotations</Tabs.Tab>
        </Tabs.List>

        <Tabs.Panel value="logs" pt="md">
          <DriverLogs gatewayId={gatewayId} />
        </Tabs.Panel>
        <Tabs.Panel value="spec" pt="md">
          <JsonBlock value={app?.spec} />
        </Tabs.Panel>
        <Tabs.Panel value="status" pt="md">
          <JsonBlock value={status} />
        </Tabs.Panel>
        <Tabs.Panel value="metadata" pt="md">
          <SimpleGrid cols={{ base: 1, md: 2 }}>
            <KeyValueTable title="Labels" values={app?.metadata.labels} />
            <KeyValueTable
              title="Annotations"
              values={app?.metadata.annotations}
            />
          </SimpleGrid>
        </Tabs.Panel>
      </Tabs>
    </Stack>
  );
}

function Field({
  label,
  value,
  mono,
}: {
  label: string;
  value?: string;
  mono?: boolean;
}) {
  return (
    <InfoCard title={label}>
      <Text size="sm" ff={mono ? "monospace" : undefined} truncate="end">
        {value || "-"}
      </Text>
    </InfoCard>
  );
}

function DriverLogs({ gatewayId }: { gatewayId: string }) {
  const [lines, setLines] = useState("500");
  const { data, isFetching, error, refetch } = useGetApplicationLogs(
    gatewayId,
    Number(lines),
    true,
  );

  return (
    <Stack gap="sm">
      <Group gap="sm">
        <Select
          size="xs"
          w={140}
          data={LOG_LINE_OPTIONS.map((v) => ({ value: v, label: `Last ${v}` }))}
          value={lines}
          allowDeselect={false}
          onChange={(v) => v && setLines(v)}
        />
        <Button
          size="xs"
          variant="default"
          leftSection={<IconRefresh size={14} />}
          loading={isFetching}
          onClick={() => refetch()}
        >
          Refresh
        </Button>
        {data && <CopyAction value={data} />}
      </Group>
      {error ? (
        <ErrorAlert title="Failed to load logs" error={error} />
      ) : (
        <Pre>{data ?? (isFetching ? "Loading…" : "No logs")}</Pre>
      )}
    </Stack>
  );
}

function JsonBlock({ value }: { value: unknown }) {
  const text = value === undefined ? "" : JSON.stringify(value, null, 2);
  return (
    <Stack gap="sm">
      <Group>
        <CopyAction value={text} />
      </Group>
      <Pre>{text}</Pre>
    </Stack>
  );
}

function Pre({ children }: { children: string }) {
  return (
    <ScrollArea.Autosize mah="60vh" type="auto">
      <Code block style={{ whiteSpace: "pre" }}>
        {children}
      </Code>
    </ScrollArea.Autosize>
  );
}

function CopyAction({ value }: { value: string }) {
  return (
    <CopyButton value={value}>
      {({ copied, copy }) => (
        <Button size="xs" variant="default" onClick={copy}>
          {copied ? "Copied" : "Copy"}
        </Button>
      )}
    </CopyButton>
  );
}

function KeyValueTable({
  title,
  values,
}: {
  title: string;
  values?: Record<string, string>;
}) {
  const entries = Object.entries(values ?? {}).sort(([a], [b]) =>
    a.localeCompare(b),
  );
  return (
    <InfoCard title={title}>
      {entries.length === 0 ? (
        <Text size="sm" c="dimmed">
          None
        </Text>
      ) : (
        <Table mt="xs" fz="xs">
          <Table.Tbody>
            {entries.map(([k, v]) => (
              <Table.Tr key={k}>
                <Table.Td ff="monospace">{k}</Table.Td>
                <Table.Td ff="monospace" style={{ wordBreak: "break-all" }}>
                  {v}
                </Table.Td>
              </Table.Tr>
            ))}
          </Table.Tbody>
        </Table>
      )}
    </InfoCard>
  );
}
