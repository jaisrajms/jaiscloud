import { api } from '../client'

const BASE = '/api/ui/v1/gcp/alloydb'

/** An AlloyDB cluster, flattened for the console list and detail views. */
export interface AlloyDBCluster {
  name: string
  clusterId?: string
  project?: string
  location?: string
  displayName?: string
  state?: string
  clusterType?: string
  databaseVersion?: string
  uid?: string
  etag?: string
  labels?: Record<string, string>
  annotations?: Record<string, string>
  networkConfig?: Record<string, unknown>
  encryptionConfig?: Record<string, unknown>
  encryptionInfo?: Record<string, unknown>
  continuousBackupConfig?: Record<string, unknown>
  continuousBackupInfo?: Record<string, unknown>
  automatedBackupPolicy?: Record<string, unknown>
  pscConfig?: Record<string, unknown>
  createTime?: string
  updateTime?: string
}

export interface ListClustersResponse {
  clusters: AlloyDBCluster[]
  total: number
}

export interface ClusterWriteInput {
  clusterId?: string
  location?: string
  displayName?: string
  clusterType?: string
  databaseVersion?: string
  network?: string
  initialUser?: { user?: string; password?: string }
  labels?: Record<string, string>
  annotations?: Record<string, string>
  updateMask?: string
}

/** An AlloyDB instance inside a cluster. */
export interface AlloyDBInstance {
  name: string
  instanceId?: string
  clusterId?: string
  project?: string
  location?: string
  displayName?: string
  state?: string
  instanceType?: string
  availabilityType?: string
  activationPolicy?: string
  machineConfig?: Record<string, unknown>
  networkConfig?: Record<string, unknown>
  pscInstanceConfig?: Record<string, unknown>
  readPoolConfig?: Record<string, unknown>
  databaseFlags?: Record<string, unknown>[]
  queryInsightsConfig?: Record<string, unknown>
  observabilityConfig?: Record<string, unknown>
  clientConnectionConfig?: Record<string, unknown>
  ipAddress?: string
  publicIpAddress?: string
  outboundPublicIpAddresses?: string[]
  uid?: string
  etag?: string
  createTime?: string
  updateTime?: string
}

export interface ListInstancesResponse {
  instances: AlloyDBInstance[]
  total: number
}

export interface InstanceWriteInput {
  instanceId?: string
  displayName?: string
  instanceType?: string
  availabilityType?: string
  activationPolicy?: string
  machineConfig?: Record<string, unknown>
  networkConfig?: Record<string, unknown>
  pscInstanceConfig?: Record<string, unknown>
  readPoolConfig?: Record<string, unknown>
  databaseFlags?: Record<string, unknown>[]
  clientConnectionConfig?: Record<string, unknown>
  updateMask?: string
}

/** An AlloyDB cluster user. Passwords are write-only and never returned. */
export interface AlloyDBUser {
  name: string
  userId?: string
  clusterId?: string
  project?: string
  location?: string
  userType?: string
  databaseRoles?: string[]
}

export interface ListUsersResponse {
  users: AlloyDBUser[]
  total: number
}

export interface UserWriteInput {
  userId?: string
  userType?: string
  databaseRoles?: string[]
  password?: string
  updateMask?: string
}

/** An AlloyDB long-running operation. */
export interface AlloyDBOperation {
  name: string
  project?: string
  location?: string
  verb?: string
  target?: string
  done: boolean
  createTime?: string
  endTime?: string
  error?: Record<string, unknown>
}

export interface ListOperationsResponse {
  operations: AlloyDBOperation[]
  total: number
}

export interface AlloyDBLocation {
  name?: string
  locationId: string
  displayName?: string
}

export interface ListLocationsResponse {
  locations: AlloyDBLocation[]
  total: number
}

const clusterPath = (location: string, cluster: string) =>
  `${BASE}/clusters/${encodeURIComponent(location)}/${encodeURIComponent(cluster)}`

// ─── Clusters ────────────────────────────────────────────────────────────────

export const listClusters = (location?: string) =>
  api.get<ListClustersResponse>(
    location ? `${BASE}/clusters?location=${encodeURIComponent(location)}` : `${BASE}/clusters`,
  )

export const getCluster = (location: string, cluster: string) =>
  api.get<AlloyDBCluster>(clusterPath(location, cluster))

export const createCluster = (input: ClusterWriteInput) =>
  api.post<AlloyDBCluster>(`${BASE}/clusters`, input)

export const updateCluster = (location: string, cluster: string, input: ClusterWriteInput) =>
  api.patch<AlloyDBCluster>(clusterPath(location, cluster), input)

export const deleteCluster = (location: string, cluster: string) =>
  api.delete<void>(clusterPath(location, cluster))

// ─── Instances ───────────────────────────────────────────────────────────────

export const listInstances = (location: string, cluster: string) =>
  api.get<ListInstancesResponse>(`${clusterPath(location, cluster)}/instances`)

export const createInstance = (location: string, cluster: string, input: InstanceWriteInput) =>
  api.post<AlloyDBInstance>(`${clusterPath(location, cluster)}/instances`, input)

export const updateInstance = (
  location: string,
  cluster: string,
  instance: string,
  input: InstanceWriteInput,
) =>
  api.patch<AlloyDBInstance>(
    `${clusterPath(location, cluster)}/instances/${encodeURIComponent(instance)}`,
    input,
  )

export const deleteInstance = (location: string, cluster: string, instance: string) =>
  api.delete<void>(`${clusterPath(location, cluster)}/instances/${encodeURIComponent(instance)}`)

// ─── Users ───────────────────────────────────────────────────────────────────

export const listUsers = (location: string, cluster: string) =>
  api.get<ListUsersResponse>(`${clusterPath(location, cluster)}/users`)

export const createUser = (location: string, cluster: string, input: UserWriteInput) =>
  api.post<AlloyDBUser>(`${clusterPath(location, cluster)}/users`, input)

export const updateUser = (
  location: string,
  cluster: string,
  user: string,
  input: UserWriteInput,
) =>
  api.patch<AlloyDBUser>(
    `${clusterPath(location, cluster)}/users/${encodeURIComponent(user)}`,
    input,
  )

export const deleteUser = (location: string, cluster: string, user: string) =>
  api.delete<void>(`${clusterPath(location, cluster)}/users/${encodeURIComponent(user)}`)

// ─── Operations / locations ──────────────────────────────────────────────────

export const listOperations = (location?: string) =>
  api.get<ListOperationsResponse>(
    location ? `${BASE}/operations?location=${encodeURIComponent(location)}` : `${BASE}/operations`,
  )

export const listLocations = () => api.get<ListLocationsResponse>(`${BASE}/locations`)

/** AlloyDB SQL data-plane mode/connection info (metadata-only `off` by default). */
export interface AlloyDBDataPlaneInfo {
  mode: string
  runtime?: string
  postgresVersion?: number
  host?: string
  port?: number
  connectionHost?: string
  connectionPort?: number
  adminUser?: string
  adminPassword?: string
  database?: string
  dsn?: string
  persistent?: boolean
}

export const getDataPlane = () => api.get<AlloyDBDataPlaneInfo>(`${BASE}/dataplane`)
