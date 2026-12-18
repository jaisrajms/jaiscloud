import { expect, test, type APIRequestContext } from '@playwright/test'

/**
 * Cloud SQL console coverage: the wire API and the MUI console must agree on
 * instances, databases, users, client certificates and operations.
 */
const UI_BASE = process.env.UIA_UI_BASE ?? `http://localhost:${process.env.UIA_UI_PORT ?? 4567}`
const WIRE_BASE = process.env.UIA_WIRE ?? `http://localhost:${process.env.UIA_WIRE_PORT ?? 8080}`

const run = Date.now().toString(36).slice(-6)
const seedInstance = `qa-cloudsql-seed-${run}`
const uiInstance = `qa-cloudsql-ui-${run}`

let project = 'jaiscloud-project'
let wire: APIRequestContext

const sqlPath = (suffix = '') => `/sql/v1beta4/projects/${project}${suffix}`

test.beforeAll(async ({ playwright }) => {
  wire = await playwright.request.newContext({ baseURL: WIRE_BASE })
  const meta = await wire.get(`${UI_BASE}/api/ui/v1/meta`)
  expect(meta.ok()).toBeTruthy()
  project = (await meta.json()).accountId

  const created = await wire.post(sqlPath('/instances'), {
    data: {
      name: seedInstance,
      region: 'us-central1',
      databaseVersion: 'POSTGRES_15',
      settings: { tier: 'db-f1-micro' },
    },
  })
  expect(created.status(), await created.text()).toBeLessThan(400)
})

test.afterAll(async () => {
  for (const name of [seedInstance, uiInstance]) {
    await wire.delete(sqlPath(`/instances/${name}`)).catch(() => undefined)
  }
  await wire.dispose()
})

test('lists the seeded instance and opens its detail page', async ({ page }) => {
  await page.goto('/ui/gcp/cloudsql/instances')
  const link = page.getByRole('link', { name: seedInstance })
  await expect(link).toBeVisible()
  await link.click()

  await expect(page).toHaveURL(new RegExp(`/ui/gcp/cloudsql/instances/${seedInstance}$`))
  await expect(page.getByText(seedInstance).first()).toBeVisible()
  await expect(page.getByText(`${project}:us-central1:${seedInstance}`)).toBeVisible()
  await expect(page.getByText('RUNNABLE').first()).toBeVisible()
  await expect(page.getByText('POSTGRES_15').first()).toBeVisible()
})

test('creates an instance in the console and manages its databases, users, certificates and operations', async ({
  page,
}) => {
  await page.goto('/ui/gcp/cloudsql/instances')
  await page.getByRole('button', { name: 'Create instance' }).click()
  const createDialog = page.getByRole('dialog')
  await createDialog.getByLabel('Instance ID').fill(uiInstance)
  await createDialog.getByRole('button', { name: 'Create', exact: true }).click()
  await expect(page.getByRole('link', { name: uiInstance })).toBeVisible()

  // The instance is readable on the wire at the id the console asked for.
  const wireRead = await wire.get(sqlPath(`/instances/${uiInstance}`))
  expect(wireRead.status()).toBe(200)
  expect((await wireRead.json()).name).toBe(uiInstance)

  await page.getByRole('link', { name: uiInstance }).click()
  await expect(page.getByText(`${project}:us-central1:${uiInstance}`)).toBeVisible()

  // Databases tab
  await page.getByRole('tab', { name: 'Databases' }).click()
  await page.getByRole('button', { name: 'Create database' }).click()
  const dbDialog = page.getByRole('dialog')
  await dbDialog.getByLabel('Database name').fill('appdb')
  await dbDialog.getByLabel('Character set (optional)').fill('UTF8')
  await dbDialog.getByRole('button', { name: 'Create', exact: true }).click()
  await expect(page.getByText('appdb').first()).toBeVisible()
  await page.getByRole('button', { name: 'Delete appdb' }).click()
  await expect(page.getByText('appdb')).toHaveCount(0)

  // Users tab
  await page.getByRole('tab', { name: 'Users' }).click()
  await page.getByRole('button', { name: 'Create user' }).click()
  const userDialog = page.getByRole('dialog')
  await userDialog.getByLabel('User name').fill(`qa-user-${run}`)
  await userDialog.getByRole('button', { name: 'Create', exact: true }).click()
  await expect(page.getByText(`qa-user-${run}`).first()).toBeVisible()
  await page.getByRole('button', { name: `Delete qa-user-${run}` }).click()
  await expect(page.getByText(`qa-user-${run}`)).toHaveCount(0)

  // SSL certificates tab: private key is shown once, then the cert is listed.
  await page.getByRole('tab', { name: 'SSL certificates' }).click()
  await page.getByRole('button', { name: 'Create client certificate' }).click()
  const certDialog = page.getByRole('dialog')
  const certName = `qa-cert-${run.replace(/[^a-zA-Z]/g, '') || 'x'}`
  await certDialog.getByLabel('Common name').fill(certName)
  await certDialog.getByRole('button', { name: 'Create', exact: true }).click()
  const createdDialog = page.getByRole('dialog', { name: 'Client certificate created' })
  await expect(createdDialog).toBeVisible()
  await expect(createdDialog.getByText('BEGIN PRIVATE KEY')).toBeVisible()
  await createdDialog.getByRole('button', { name: 'Done' }).click()
  await expect(page.getByText(certName).first()).toBeVisible()
  await page.getByRole('button', { name: `Delete ${certName}` }).click()
  await expect(page.getByText(certName)).toHaveCount(0)

  // Operations tab is filtered to this instance.
  await page.getByRole('tab', { name: 'Operations' }).click()
  await expect(page.getByText('CREATE').first()).toBeVisible()

  // Restart and delete from the detail page.
  await page.getByRole('button', { name: 'Restart' }).click()
  await page.getByRole('button', { name: 'Delete' }).click()
  const deleteDialog = page.getByRole('dialog')
  await deleteDialog.getByRole('button', { name: 'Delete' }).click()
  await expect(page).toHaveURL(/\/ui\/gcp\/cloudsql\/instances$/)
  await expect(page.getByRole('link', { name: uiInstance })).toHaveCount(0)
})

test('operations page renders the project operations', async ({ page }) => {
  await page.goto('/ui/gcp/cloudsql/operations')
  await expect(page.getByRole('heading', { name: 'Cloud SQL' })).toBeVisible()
  await expect(page.getByText(seedInstance).first()).toBeVisible()
})

test('keeps the list and create dialog within the mobile viewport', async ({ page }) => {
  await page.setViewportSize({ width: 390, height: 844 })
  await page.goto('/ui/gcp/cloudsql/instances')
  await expect(page.getByRole('heading', { name: 'Cloud SQL' })).toBeVisible()
  await expect(page.getByRole('link', { name: seedInstance })).toBeVisible()
  const overflow = await page.evaluate(() => ({
    scrollWidth: document.documentElement.scrollWidth,
    innerWidth: window.innerWidth,
  }))
  expect(overflow.scrollWidth).toBeLessThanOrEqual(overflow.innerWidth + 1)

  await page.getByRole('button', { name: 'Create instance' }).click()
  await expect(page.getByRole('dialog')).toBeVisible()
  const dialogBox = await page.getByRole('dialog').boundingBox()
  expect(dialogBox).not.toBeNull()
  expect(dialogBox!.width).toBeLessThanOrEqual(390)
})
