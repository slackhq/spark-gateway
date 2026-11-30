// Mirrors domain.GatewayApplicationSummary / domain.GatewayApplication and the
// kubeflow spark-operator v1beta2 SparkApplicationStatus JSON.

export type AppState =
  | ""
  | "SUBMITTED"
  | "RUNNING"
  | "COMPLETED"
  | "FAILED"
  | "SUBMISSION_FAILED"
  | "PENDING_RERUN"
  | "INVALIDATING"
  | "SUCCEEDING"
  | "FAILING"
  | "UNKNOWN";

export interface ApplicationMeta {
  name: string;
  namespace: string;
  labels: Record<string, string>;
  annotations: Record<string, string>;
}

export interface DriverInfo {
  webUIServiceName?: string;
  webUIAddress?: string;
  webUIPort?: number;
  webUIIngressName?: string;
  webUIIngressAddress?: string;
  podName?: string;
}

export interface ApplicationStatus {
  sparkApplicationId?: string;
  submissionID?: string;
  lastSubmissionAttemptTime?: string | null;
  terminationTime?: string | null;
  driverInfo?: DriverInfo;
  applicationState?: { state: AppState; errorMessage?: string };
  executionAttempts?: number;
  submissionAttempts?: number;
}

export interface ApplicationSummary {
  metadata: ApplicationMeta;
  status: ApplicationStatus;
  gatewayId: string;
  cluster: string;
  user: string;
}

export interface Application {
  sparkApplication: {
    kind?: string;
    apiVersion?: string;
    metadata: ApplicationMeta;
    spec: Record<string, unknown>;
    status: ApplicationStatus;
  };
  gatewayId: string;
  cluster: string;
  user: string;
  sparkLogURLs: {
    sparkUI: string;
    sparkHistoryUI: string;
    logsUI: string;
  };
}
