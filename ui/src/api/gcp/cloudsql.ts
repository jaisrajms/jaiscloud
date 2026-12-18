import { api } from '../client'

const BASE = '/api/ui/v1/gcp/cloudsql'

export interface IPAddress {
  type?: string
  ipAddress?: string
}

/** A Cloud SQL instance, flattened for the console list and detail views. */
export interface CloudSQLInstance {
  name: string
  project?: string
  region?: string
  databaseVersion?: string
  state?: string
  instanceType?: string
  backendType?: string
  tier?: string
  dataDiskSizeGb?: string
  availabilityType?: string
  connectionName?: string
  serviceAccountEmailAddress?: string
  createTime?: string
  gceZone?: string
  selfLink?: string
  etag?: string
  databaseInstalledVersion?: string
  ipAddresses?: IPAddress[]
  settings?: Record<string, unknown>
  serverCaCert?: Record<string, unknown>
}

export interface ListInstancesResponse {
  instances: CloudSQLInstance[]
  total: number
}

/** The create body is the Cloud SQL-shaped instance body the provider stores. */
export interface InstanceWriteInput {
  name?: string
  region?: string
  databaseVersion?: string
  rootPassword?: string
  settings?: Record<string, unknown>
}

export interface CloudSQLDatabase {
  name: string
  instance?: string
  project?: string
  charset?: string
  collation?: string
  selfLink?: string
}

export interface ListDatabasesResponse {
  databases: CloudSQLDatabase[]
  total: number
}

export interface DatabaseWriteInput {
  name?: string
  charset?: string
  collation?: string
}

export interface CloudSQLUser {
  name: string
  host?: string
  type?: string
  instance?: string
  project?: string
  dualPasswordType?: string
  passwordPolicy?: Record<string, unknown>
  sqlserverUserDetails?: Record<string, unknown>
}

export interface ListUsersResponse {
  users: CloudSQLUser[]
  total: number
}

export interface UserWriteInput {
  name?: string
  host?: string
  password?: string
  type?: string
  passwordPolicy?: Record<string, unknown>
}

export interface SslCert {
  commonName?: string
  cert?: string
  certSerialNumber?: string
  sha1Fingerprint?: string
  createTime?: string
  expirationTime?: string
  selfLink?: string
}

export interface ListSslCertsResponse {
  certs: SslCert[]
  total: number
}

export interface SslCertInsertResponse {
  operation?: Record<string, unknown>
  serverCaCert?: Record<string, unknown>
  clientCert: {
    certInfo: SslCert
    certPrivateKey: string
  }
}

export interface CloudSQLOperation {
  name?: string
  kind?: string
  operationType?: string
  status?: string
  targetId?: string
  targetLink?: string
  targetProject?: string
  selfLink?: string
  insertTime?: string
  startTime?: string
  endTime?: string
  user?: string
}

export interface ListOperationsResponse {
  operations: CloudSQLOperation[]
  total: number
}

export interface CloudSQLTier {
  tier: string
  region?: string
  ram?: string
  diskQuota?: string
}

export interface ListTiersResponse {
  tiers: CloudSQLTier[]
  total: number
}

const instancePath = (instance: string) => `${BASE}/instances/${encodeURIComponent(instance)}`

export const listInstances = () => api.get<ListInstancesResponse>(`${BASE}/instances`)

export const getInstance = (instance: string) =>
  api.get<CloudSQLInstance>(instancePath(instance))

export const createInstance = (input: InstanceWriteInput) =>
  api.post<CloudSQLInstance>(`${BASE}/instances`, input)

export const patchInstance = (instance: string, input: InstanceWriteInput) =>
  api.patch<CloudSQLInstance>(instancePath(instance), input)

export const deleteInstance = (instance: string) =>
  api.delete<void>(instancePath(instance))

export const restartInstance = (instance: string) =>
  api.post<Record<string, unknown>>(`${instancePath(instance)}/restart`, {})

// ─── Databases ───────────────────────────────────────────────────────────────

export const listDatabases = (instance: string) =>
  api.get<ListDatabasesResponse>(`${instancePath(instance)}/databases`)

export const createDatabase = (instance: string, input: DatabaseWriteInput) =>
  api.post<CloudSQLDatabase>(`${instancePath(instance)}/databases`, input)

export const updateDatabase = (
  instance: string,
  database: string,
  input: DatabaseWriteInput,
) =>
  api.patch<Record<string, unknown>>(
    `${instancePath(instance)}/databases/${encodeURIComponent(database)}`,
    input,
  )

export const deleteDatabase = (instance: string, database: string) =>
  api.delete<void>(`${instancePath(instance)}/databases/${encodeURIComponent(database)}`)

// ─── Users ───────────────────────────────────────────────────────────────────

export const listUsers = (instance: string) =>
  api.get<ListUsersResponse>(`${instancePath(instance)}/users`)

export const createUser = (instance: string, input: UserWriteInput) =>
  api.post<CloudSQLUser>(`${instancePath(instance)}/users`, input)

export const updateUser = (instance: string, user: string, input: UserWriteInput) =>
  api.put<Record<string, unknown>>(
    `${instancePath(instance)}/users/${encodeURIComponent(user)}`,
    input,
  )

export const deleteUser = (instance: string, user: string, host?: string) =>
  api.delete<void>(`${instancePath(instance)}/users/${encodeURIComponent(user)}`, host ? { host } : undefined)

// ─── SSL certificates ────────────────────────────────────────────────────────

export const listSslCerts = (instance: string) =>
  api.get<ListSslCertsResponse>(`${instancePath(instance)}/sslCerts`)

export const createSslCert = (instance: string, commonName: string) =>
  api.post<SslCertInsertResponse>(`${instancePath(instance)}/sslCerts`, { commonName })

export const deleteSslCert = (instance: string, fingerprint: string) =>
  api.delete<void>(`${instancePath(instance)}/sslCerts/${encodeURIComponent(fingerprint)}`)

// ─── Operations / tiers ──────────────────────────────────────────────────────

export const listOperations = () => api.get<ListOperationsResponse>(`${BASE}/operations`)

export const listTiers = () => api.get<ListTiersResponse>(`${BASE}/tiers`)
