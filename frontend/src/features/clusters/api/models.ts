export interface Namespace {
  name: string;
  id: string;
  routingWeight: number;
}

export interface Cluster {
  name: string;
  id: string;
  masterURL: string;
  routingWeight: number;
  namespaces: Namespace[];
}
