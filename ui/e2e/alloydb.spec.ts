import { expect, test, type APIRequestContext } from '@playwright/test'

/**
 * AlloyDB console coverage: the wire API and the MUI console must agree on
 * clusters, instances, users and operations.
 */
const UI_BASE = process.env.UIA_UI_BASE ?? `http://localhost:${process.env.UIA_UI_PORT ?? 4567}`
const WIRE_BASE = process.env.UIA_WIRE ?? `http://localhost:${process.env.UIA_WIRE_PORT ?? 8080}`

const run = Date.now().toString(36).slice(-6)
const seedCluster = `qa-alloydb-seed-${run}`
const uiCluster = `qa-alloydb-ui-${run}`

let project = 'jaiscloud-project'
let wire: APIRequestContext

const clusterPath = (cluster: string, location = 'us-central1') =>
  `/v1/projects/${project}/locations/${location}/clusters/${cluster}`

test.beforeAll(async ({ playwright }) => {
  wire = await playwright.request.newContext({ baseURL: WIRE_BASE })
  const meta = await wire.get(`${UI_BASE}/api/ui/v1/meta`)
  expect(meta.ok()).toBeTruthy()
  project = (await meta.json()).accountId

  const created = await wire.post(
    `/v1/projects/${project}/locations/us-central1/clusters?clusterId=${seedCluster}`,
    {
      data: {
        clusterType: 'PRIMARY',
        databaseVersion: 'POSTGRES_15',
        initialUser: { user: 'postgres', password: 'secret' },
        labels: { env: 'qa' },
      },
    },
  )
  expect(created.status(), await created.text()).toBeLessThan(400)
  const inst = await wire.post(`${clusterPath(seedCluster)}/instances?instanceId=primary`, {
    data: { instanceType: 'PRIMARY', machineConfig: { cpuCount: 2 } },
  })
  expect(inst.status(), await inst.text()).toBeLessThan(400)
})

test.afterAll(async () => {
  for (const cluster of [seedCluster, uiCluster]) {
    await wire.delete(clusterPath(cluster)).catch(() => undefined)
  }
  await wire.dispose()
})

test('lists the seeded cluster and opens its detail page', async ({ page }) => {
  await page.goto('/ui/gcp/alloydb/clusters')
  const link = page.getByRole('link', { name: seedCluster })
  await expect(link).toBeVisible()
  await link.click()

  await expect(page).toHaveURL(new RegExp(`/ui/gcp/alloydb/clusters/us-central1/${seedCluster}$`))
  await expect(page.getByText(seedCluster).first()).toBeVisible()
  await expect(page.getByText('POSTGRES_15').first()).toBeVisible()
  await expect(page.getByText('READY').first()).toBeVisible()
  await expect(page.getByText('primary').first()).toBeVisible()
})

test('creates a cluster in the console and manages its instances, users and operations', async ({
  page,
}) => {
  await page.goto('/ui/gcp/alloydb/clusters')
  await page.getByRole('button', { name: 'Create cluster' }).click()
  const createDialog = page.getByRole('dialog')
  await createDialog.getByLabel('Cluster ID').fill(uiCluster)
  await createDialog.getByLabel('Labels').fill('env=qa, tier=test')
  await createDialog.getByRole('button', { name: 'Create', exact: true }).click()
  await expect(page.getByRole('link', { name: uiCluster })).toBeVisible()

  // The cluster is readable on the wire at the id the console asked for.
  const wireRead = await wire.get(clusterPath(uiCluster))
  expect(wireRead.status(), await wireRead.text()).toBe(200)
  const wireBody = await wireRead.json()
  expect(wireBody.name).toContain(`/clusters/${uiCluster}`)
  expect(wireBody.labels).toEqual({ env: 'qa', tier: 'test' })

  await page.getByRole('link', { name: uiCluster }).click()
  await expect(page.getByRole('heading', { name: uiCluster })).toBeVisible()
  await expect(page.getByText('us-central1').first()).toBeVisible()

  // Instances tab
  await page.getByRole('tab', { name: 'Instances' }).click()
  await page.getByRole('button', { name: 'Create instance' }).click()
  const instanceDialog = page.getByRole('dialog')
  await instanceDialog.getByLabel('Instance ID').fill('ui-primary')
  await instanceDialog.getByRole('button', { name: 'Create', exact: true }).click()
  await expect(page.getByText('ui-primary').first()).toBeVisible()
  const wireInst = await wire.get(`${clusterPath(uiCluster)}/instances/ui-primary`)
  expect(wireInst.status(), await wireInst.text()).toBe(200)
  await page.getByRole('button', { name: 'Delete ui-primary' }).click()
  await expect(page.getByText('ui-primary')).toHaveCount(0)

  // Users tab
  await page.getByRole('tab', { name: 'Users' }).click()
  await expect(page.getByText('postgres').first()).toBeVisible()
  await page.getByRole('button', { name: 'Create user' }).click()
  const userDialog = page.getByRole('dialog')
  await userDialog.getByLabel('User ID').fill(`qa-user-${run}`)
  await userDialog.getByLabel('Database roles').fill('alloydbsuperuser')
  await userDialog.getByRole('button', { name: 'Create', exact: true }).click()
  await expect(page.getByText(`qa-user-${run}`).first()).toBeVisible()
  await page.getByRole('button', { name: `Delete qa-user-${run}` }).click()
  await expect(page.getByText(`qa-user-${run}`)).toHaveCount(0)

  // Operations tab is filtered to this cluster.
  await page.getByRole('tab', { name: 'Operations' }).click()
  await expect(page.getByText('create').first()).toBeVisible()

  // Delete from the detail page.
  await page.getByRole('button', { name: 'Delete' }).click()
  const deleteDialog = page.getByRole('dialog')
  await deleteDialog.getByRole('button', { name: 'Delete' }).click()
  await expect(page).toHaveURL(/\/ui\/gcp\/alloydb\/clusters$/)
  await expect(page.getByRole('link', { name: uiCluster })).toHaveCount(0)
})

test('operations page renders the project operations', async ({ page }) => {
  await page.goto('/ui/gcp/alloydb/operations')
  await expect(page.getByRole('heading', { name: 'AlloyDB' })).toBeVisible()
  await expect(page.getByText(seedCluster).first()).toBeVisible()
})

test('keeps the list and create dialog within the mobile viewport', async ({ page }) => {
  await page.setViewportSize({ width: 390, height: 844 })
  await page.goto('/ui/gcp/alloydb/clusters')
  await expect(page.getByRole('heading', { name: 'AlloyDB' })).toBeVisible()
  await expect(page.getByRole('link', { name: seedCluster })).toBeVisible()
  const overflow = await page.evaluate(() => ({
    scrollWidth: document.documentElement.scrollWidth,
    innerWidth: window.innerWidth,
  }))
  expect(overflow.scrollWidth).toBeLessThanOrEqual(overflow.innerWidth + 1)

  await page.getByRole('button', { name: 'Create cluster' }).click()
  await expect(page.getByRole('dialog')).toBeVisible()
  const dialogBox = await page.getByRole('dialog').boundingBox()
  expect(dialogBox).not.toBeNull()
  expect(dialogBox!.width).toBeLessThanOrEqual(390)
})
