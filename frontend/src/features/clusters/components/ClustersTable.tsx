import {
  Badge,
  Code,
  Group,
  Skeleton,
  Table,
  Text,
  Title,
} from "@mantine/core";

import ErrorAlert from "@/components/ui/ErrorAlert";
import { Anchor } from "@/components/ui/Links";

import { useGetClusters } from "../api/get-clusters";

export default function ClustersTable() {
  const { data, isLoading, error } = useGetClusters();

  return (
    <>
      <Group justify="space-between" mb="lg">
        <Title order={2} size="h3">
          Clusters
        </Title>
        <Text c="dimmed" size="sm">
          {data ? `${data.length} configured` : ""}
        </Text>
      </Group>
      {error && <ErrorAlert error={error} />}
      <Skeleton visible={isLoading}>
        <Table.ScrollContainer minWidth={700}>
          <Table striped highlightOnHover verticalSpacing="sm">
            <Table.Thead>
              <Table.Tr>
                <Table.Th>Name</Table.Th>
                <Table.Th>ID</Table.Th>
                <Table.Th>Master URL</Table.Th>
                <Table.Th>Routing weight</Table.Th>
                <Table.Th>Namespaces (weight)</Table.Th>
              </Table.Tr>
            </Table.Thead>
            <Table.Tbody>
              {data?.map((cluster) => (
                <Table.Tr key={cluster.id}>
                  <Table.Td>
                    <Anchor
                      to="/"
                      search={{ cluster: cluster.name }}
                      fw={500}
                      title="Show applications"
                    >
                      {cluster.name}
                    </Anchor>
                  </Table.Td>
                  <Table.Td>
                    <Code>{cluster.id}</Code>
                  </Table.Td>
                  <Table.Td>
                    <Text size="sm" ff="monospace">
                      {cluster.masterURL}
                    </Text>
                  </Table.Td>
                  <Table.Td>{cluster.routingWeight}</Table.Td>
                  <Table.Td>
                    <Group gap={6}>
                      {cluster.namespaces.map((ns) => (
                        <Anchor
                          key={ns.id}
                          to="/"
                          search={{ cluster: cluster.name, namespace: ns.name }}
                          underline="never"
                        >
                          <Badge variant="light" style={{ cursor: "pointer" }}>
                            {ns.name} ({ns.routingWeight})
                          </Badge>
                        </Anchor>
                      ))}
                    </Group>
                  </Table.Td>
                </Table.Tr>
              ))}
            </Table.Tbody>
          </Table>
        </Table.ScrollContainer>
      </Skeleton>
    </>
  );
}
