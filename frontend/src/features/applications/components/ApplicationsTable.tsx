import {
  Card,
  Group,
  Pagination,
  Select,
  SimpleGrid,
  Skeleton,
  Switch,
  Table,
  Text,
  TextInput,
  Title,
  UnstyledButton,
} from "@mantine/core";
import { IconSearch } from "@tabler/icons-react";
import { useNavigate } from "@tanstack/react-router";
import { useEffect, useMemo, useState } from "react";

import ErrorAlert from "@/components/ui/ErrorAlert";
import { Anchor } from "@/components/ui/Links";
import { useGetClusters } from "@/features/clusters/api/get-clusters";
import { formatDuration, formatTime } from "@/lib/format";
import type { ApplicationsSearch } from "@/routes/index";

import { useGetApplications } from "../api/get-applications";
import type { ApplicationSummary } from "../api/models";
import StateBadge, { stateLabel } from "./StateBadge";

const PAGE_SIZE = 50;
const REFRESH_MS = 10_000;

// Summary tiles; anything not listed is still filterable via the state dropdown.
const SUMMARY_STATES = [
  { state: "SUBMITTED", color: "blue" },
  { state: "RUNNING", color: "blue" },
  { state: "COMPLETED", color: "green" },
  { state: "FAILED", color: "red" },
] as const;

const submittedAt = (a: ApplicationSummary) =>
  a.status.lastSubmissionAttemptTime
    ? new Date(a.status.lastSubmissionAttemptTime).getTime()
    : 0;

export default function ApplicationsTable({
  search,
}: {
  search: ApplicationsSearch;
}) {
  const navigate = useNavigate({ from: "/" });
  const [autoRefresh, setAutoRefresh] = useState(true);
  const [query, setQuery] = useState(search.q ?? "");

  const clusters = useGetClusters();
  const cluster = search.cluster ?? clusters.data?.[0]?.name;
  const namespaces =
    clusters.data?.find((c) => c.name === cluster)?.namespaces ?? [];

  const apps = useGetApplications(
    cluster,
    search.namespace,
    autoRefresh ? REFRESH_MS : undefined,
  );

  const setSearch = (patch: Partial<ApplicationsSearch>) =>
    navigate({
      search: (prev) => ({ ...prev, page: undefined, ...patch }),
      replace: true,
    });

  // Debounce the free-text filter into the URL.
  useEffect(() => {
    const id = setTimeout(() => {
      if ((search.q ?? "") !== query) setSearch({ q: query || undefined });
    }, 250);
    return () => clearTimeout(id);
  }, [query]);

  const all = useMemo(
    () =>
      [...(apps.data ?? [])].sort((a, b) => submittedAt(b) - submittedAt(a)),
    [apps.data],
  );

  const counts = useMemo(() => {
    const c: Record<string, number> = {};
    for (const a of all) {
      const s = stateLabel(a.status.applicationState?.state);
      c[s] = (c[s] ?? 0) + 1;
    }
    return c;
  }, [all]);

  const filtered = useMemo(() => {
    const q = (search.q ?? "").toLowerCase();
    return all.filter((a) => {
      if (
        search.state &&
        stateLabel(a.status.applicationState?.state) !== search.state
      )
        return false;
      if (!q) return true;
      return [
        a.gatewayId,
        a.user,
        a.metadata.namespace,
        a.status.sparkApplicationId,
      ]
        .filter(Boolean)
        .some((v) => v!.toLowerCase().includes(q));
    });
  }, [all, search.state, search.q]);

  const page = search.page ?? 1;
  const pageCount = Math.max(1, Math.ceil(filtered.length / PAGE_SIZE));
  const rows = filtered.slice((page - 1) * PAGE_SIZE, page * PAGE_SIZE);

  return (
    <>
      <Group justify="space-between" mb="md">
        <Title order={2} size="h3">
          Applications
        </Title>
        <Switch
          label={`Auto-refresh (${REFRESH_MS / 1000}s)`}
          checked={autoRefresh}
          onChange={(e) => setAutoRefresh(e.currentTarget.checked)}
        />
      </Group>

      {clusters.error && (
        <ErrorAlert title="Failed to load clusters" error={clusters.error} />
      )}

      <Group mb="md" align="end" gap="sm">
        <Select
          label="Cluster"
          w={220}
          data={clusters.data?.map((c) => c.name) ?? []}
          value={cluster ?? null}
          allowDeselect={false}
          onChange={(v) =>
            setSearch({ cluster: v ?? undefined, namespace: undefined })
          }
          searchable
        />
        <Select
          label="Namespace"
          w={220}
          placeholder="All namespaces"
          data={namespaces.map((n) => n.name)}
          value={search.namespace ?? null}
          onChange={(v) => setSearch({ namespace: v ?? undefined })}
          clearable
          searchable
        />
        <Select
          label="State"
          w={200}
          placeholder="All states"
          data={Object.keys(counts).sort()}
          value={search.state ?? null}
          onChange={(v) => setSearch({ state: v ?? undefined })}
          clearable
        />
        <TextInput
          label="Search"
          w={280}
          placeholder="Gateway ID, user, Spark app ID"
          value={query}
          onChange={(e) => setQuery(e.currentTarget.value)}
          rightSection={<IconSearch size={16} />}
        />
      </Group>

      <SimpleGrid cols={{ base: 2, sm: 5 }} mb="md">
        <SummaryTile
          label="Total"
          value={all.length}
          active={!search.state}
          onClick={() => setSearch({ state: undefined })}
        />
        {SUMMARY_STATES.map(({ state, color }) => (
          <SummaryTile
            key={state}
            label={state}
            color={color}
            value={counts[state] ?? 0}
            active={search.state === state}
            onClick={() =>
              setSearch({ state: search.state === state ? undefined : state })
            }
          />
        ))}
      </SimpleGrid>

      {apps.error && (
        <ErrorAlert title="Failed to load applications" error={apps.error} />
      )}

      <Skeleton visible={apps.isLoading}>
        <Table.ScrollContainer minWidth={1100}>
          <Table striped highlightOnHover stickyHeader>
            <Table.Thead>
              <Table.Tr>
                <Table.Th>Gateway ID</Table.Th>
                <Table.Th>Namespace</Table.Th>
                <Table.Th>User</Table.Th>
                <Table.Th>State</Table.Th>
                <Table.Th>Submitted</Table.Th>
                <Table.Th>Duration</Table.Th>
                <Table.Th>Spark app ID</Table.Th>
                <Table.Th>Attempts</Table.Th>
              </Table.Tr>
            </Table.Thead>
            <Table.Tbody>
              {rows.map((app) => (
                <Table.Tr key={app.gatewayId}>
                  <Table.Td>
                    <Anchor
                      to="/applications/$gatewayId"
                      params={{ gatewayId: app.gatewayId }}
                      ff="monospace"
                      size="sm"
                    >
                      {app.gatewayId}
                    </Anchor>
                  </Table.Td>
                  <Table.Td>{app.metadata.namespace}</Table.Td>
                  <Table.Td>{app.user || "-"}</Table.Td>
                  <Table.Td>
                    <StateBadge state={app.status.applicationState?.state} />
                  </Table.Td>
                  <Table.Td>
                    {formatTime(app.status.lastSubmissionAttemptTime)}
                  </Table.Td>
                  <Table.Td>
                    {formatDuration(
                      app.status.lastSubmissionAttemptTime,
                      app.status.terminationTime,
                    )}
                  </Table.Td>
                  <Table.Td>
                    <Text size="sm" ff="monospace">
                      {app.status.sparkApplicationId || "-"}
                    </Text>
                  </Table.Td>
                  <Table.Td>{app.status.submissionAttempts ?? 0}</Table.Td>
                </Table.Tr>
              ))}
            </Table.Tbody>
          </Table>
        </Table.ScrollContainer>
        {!apps.isLoading && cluster && rows.length === 0 && (
          <Text c="dimmed" ta="center" py="xl">
            No applications found
          </Text>
        )}
      </Skeleton>

      <Group justify="space-between" mt="md">
        <Text size="sm" c="dimmed">
          {filtered.length} of {all.length} applications
        </Text>
        {pageCount > 1 && (
          <Pagination
            total={pageCount}
            value={page}
            onChange={(p) =>
              navigate({ search: (prev) => ({ ...prev, page: p }) })
            }
          />
        )}
      </Group>
    </>
  );
}

interface TileProps {
  label: string;
  value: number;
  color?: string;
  active: boolean;
  onClick: () => void;
}

function SummaryTile({ label, value, color, active, onClick }: TileProps) {
  return (
    <UnstyledButton onClick={onClick}>
      <Card
        withBorder
        padding="sm"
        style={{
          borderColor: active ? "var(--mantine-color-blue-filled)" : undefined,
        }}
      >
        <Text size="xs" tt="uppercase" fw={700} c="dimmed">
          {label}
        </Text>
        <Text size="xl" fw={700} c={color}>
          {value}
        </Text>
      </Card>
    </UnstyledButton>
  );
}
