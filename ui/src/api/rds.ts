import { api } from './client'

const BASE = '/api/ui/v1/rds'

export interface DBInstance {
  id: string
  status: string
  engine: string
  engineVersion?: string
  class: string
  endpoint: string
  port: number
  arn?: string
  allocatedStorage?: number
  multiAZ?: boolean
  publiclyAccessible?: boolean
  availabilityZone?: string
  dbName?: string
  masterUsername?: string
  storageType?: string
  storageEncrypted?: boolean
  deletionProtection?: boolean
  subnetGroup?: string
  parameterGroup?: string
  optionGroup?: string
}
export interface ListDBInstancesResponse { items: DBInstance[]; total: number }

export interface CreateDBInstanceRequest {
  id: string
  engine: string
  engineVersion?: string
  class?: string
  username?: string
  password?: string
  dbName?: string
  allocatedStorage?: number
  port?: number
  multiAZ?: boolean
  publiclyAccessible?: boolean
  storageType?: string
  availabilityZone?: string
  storageEncrypted?: boolean
  deletionProtection?: boolean
  subnetGroup?: string
  parameterGroup?: string
  optionGroup?: string
}

export const listInstances = () => api.get<ListDBInstancesResponse>(`${BASE}/instances`)

export const createInstance = (req: CreateDBInstanceRequest) =>
  api.post<unknown>(`${BASE}/instances`, req)

export const deleteInstance = (id: string) =>
  api.delete<void>(`${BASE}/instances/${encodeURIComponent(id)}`)

export const startInstance = (id: string) =>
  api.post<void>(`${BASE}/instances/${encodeURIComponent(id)}/start`)

export const stopInstance = (id: string) =>
  api.post<void>(`${BASE}/instances/${encodeURIComponent(id)}/stop`)
