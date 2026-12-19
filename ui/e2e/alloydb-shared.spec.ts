import { expect, test, type APIRequestContext } from '@playwright/test'

/**
 * AlloyDB shared SQL data-plane console: the banner must describe the shared
 * server without leaking credentials, and creating a cluster through the
 * default (POSTGRES_18) dialog must start and materialise the managed server.
 */
const UI_BASE = process.env.UIA_ALLOYDB_UI_BASE ?? `http://localhost:${process.env.UIA_ALLOYDB_UI_PORT ?? 4577}`
const WIRE_BASE = process.env.UIA_ALLOYDB_WIRE ?? `http://localhost:${process.env.UIA_ALLOYDB_WIRE_PORT ?? 18080}`

const run = Date.now().toString(36).slice(-6)
const cluster = `qa-alloydb-shared-${run}`
let project = 'jaiscloud-project'
let wire: APIRequestContext

test.beforeAll(async ({ playwright }) => {
  wire = await playwright.request.newContext({ baseURL: WIRE_BASE })
  const meta = await wire.get(`${UI_BASE}/api/ui/v1/meta`)
  expect(meta.ok()).toBeTruthy()
  project = (await meta.json()).accountId
})

test.afterAll(async () => {
  await wire.delete(`/v1/projects/${project}/locations/us-central1/clusters/${cluster}`).catch(() => undefined)
  // Reset removes the shared data-plane container while the test server runs.
  await wire.post(`${WIRE_BASE}/_jaiscloud/reset`).catch(() => undefined)
  await wire.dispose()
})

test('shared data-plane banner and cluster creation with default POSTGRES_18', async ({ page }) => {
  await page.goto('/ui/gcp/alloydb/clusters')
  const banner = page.getByRole('alert').filter({ hasText: 'SQL data plane: shared' })
  await expect(banner).toBeVisible()
  await expect(banner).toContainText('docker')
  await expect(banner).toContainText('PostgreSQL 18')
  await expect(banner).toContainText('admin postgres')
  await expect(banner).not.toContainText('/postgres')
  await expect(banner).not.toContainText('postgres://')

  const dp = await page.evaluate(async () => {
    const res = await fetch('/api/ui/v1/gcp/alloydb/dataplane', { credentials: 'include' })
    return { status: res.status, body: await res.json() }
  })
  expect(dp.status).toBe(200)
  const info = dp.body as Record<string, unknown>
  expect(info.mode).toBe('shared')
  expect(info.runtime).toBe('docker')
  expect(info.postgresVersion).toBe(18)
  expect(info).not.toHaveProperty('adminPassword')
  expect(info).not.toHaveProperty('dsn')

  await page.getByRole('button', { name: 'Create cluster' }).click()
  const createDialog = page.getByRole('dialog')
  await expect(createDialog).toContainText('Shared SQL data plane')
  await createDialog.getByLabel('Cluster ID').fill(cluster)
  const dbVersion = createDialog.getByRole('combobox', { name: 'Database version' })
  await expect(dbVersion).toContainText('POSTGRES_18')
  await expect(dbVersion).toHaveAttribute('aria-disabled', 'true')
  await createDialog.getByLabel('Initial user (optional)').fill('shareduser')
  await createDialog.getByLabel('Initial password (optional)').fill('sharedpass')
  await createDialog.getByRole('button', { name: 'Create', exact: true }).click()
  await expect(page.getByRole('link', { name: cluster })).toBeVisible()

  const clusterRead = await wire.get(`/v1/projects/${project}/locations/us-central1/clusters/${cluster}`)
  expect(clusterRead.status(), await clusterRead.text()).toBe(200)
  const clusterBody = await clusterRead.json()
  expect(clusterBody.databaseVersion).toBe('POSTGRES_18')

  // Delete through the wire at teardown; the shared server keeps running.
  const deleted = await wire.delete(`/v1/projects/${project}/locations/us-central1/clusters/${cluster}`)
  expect(deleted.status(), await deleted.text()).toBeLessThan(400)
})
