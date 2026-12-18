import { expect, test, type APIRequestContext } from '@playwright/test'

/**
 * RDS console coverage against the real wire: an instance created through the
 * AWS Query API must show the provider's endpoint port (not 0), and an instance
 * created in the console must be readable on the wire.
 */
const UI_BASE = process.env.UIA_AWS_UI_BASE ?? `http://localhost:${process.env.UIA_AWS_UI_PORT ?? 4577}`
const WIRE_BASE = process.env.UIA_AWS_WIRE ?? `http://localhost:${process.env.UIA_AWS_WIRE_PORT ?? 8090}`

const run = Date.now().toString(36).slice(-6)
const seedId = `qa-rds-seed-${run}`
const uiId = `qa-rds-ui-${run}`

let wire: APIRequestContext

async function rds(action: string, params: Record<string, string> = {}) {
  // RDS is a SigV4-scoped Query service; the emulator uses the credential
  // scope for service/region detection even with signature validation off.
  return wire.post('/', {
    headers: {
      authorization:
        'AWS4-HMAC-SHA256 Credential=test/20260101/us-east-1/rds/aws4_request, SignedHeaders=host;x-amz-date, Signature=deadbeef',
      'x-amz-date': '20260101T000000Z',
    },
    form: {
      Action: action,
      Version: '2014-10-31',
      ...params,
    },
  })
}

test.beforeAll(async ({ playwright }) => {
  wire = await playwright.request.newContext({ baseURL: WIRE_BASE })
  const uiMeta = await wire.get(`${UI_BASE}/api/ui/v1/meta`)
  expect(uiMeta.ok()).toBeTruthy()

  const created = await rds('CreateDBInstance', {
    DBInstanceIdentifier: seedId,
    DBInstanceClass: 'db.t3.micro',
    Engine: 'postgres',
    AllocatedStorage: '20',
    MasterUsername: 'admin',
    MasterUserPassword: 'secret',
  })
  expect(created.status(), await created.text()).toBeLessThan(400)
})

test.afterAll(async () => {
  for (const id of [seedId, uiId]) {
    await rds('DeleteDBInstance', { DBInstanceIdentifier: id, SkipFinalSnapshot: 'true' }).catch(
      () => undefined,
    )
  }
  await wire.dispose()
})

test('lists the seeded instance with the real endpoint port', async ({ page }) => {
  await page.goto('/ui/aws/rds/instances')
  await expect(page.getByText(seedId).first()).toBeVisible()
  await expect(page.getByText(/qa-rds-seed-[a-z0-9]+\.us-east-1\.rds\.localhost:5432/)).toBeVisible()
  await expect(page.getByText(':0')).toHaveCount(0)
})

test('creates a database in the console and reads it back on the wire', async ({ page }) => {
  await page.goto('/ui/aws/rds/instances')
  await page.getByRole('button', { name: 'Create database' }).click()
  const dialog = page.getByRole('dialog')
  await dialog.getByLabel('DB identifier').fill(uiId)
  await dialog.getByLabel('Master password').fill('secret')
  await dialog.getByRole('button', { name: 'Create database' }).click()

  await expect(page.getByText(uiId).first()).toBeVisible()

  const described = await rds('DescribeDBInstances', { DBInstanceIdentifier: uiId })
  expect(described.status()).toBeLessThan(400)
  expect(await described.text()).toContain(uiId)
})

test('shows the instance details modal', async ({ page }) => {
  await page.goto('/ui/aws/rds/instances')
  const row = page.getByRole('row').filter({ hasText: seedId })
  await row.getByRole('button', { name: 'View details' }).click()
  const dialog = page.getByRole('dialog')
  await expect(dialog.getByText('Engine version')).toBeVisible()
  await expect(dialog.getByText(/rds\.localhost:5432/).first()).toBeVisible()
})

test('keeps the RDS list actionable at the mobile viewport', async ({ page }) => {
  await page.setViewportSize({ width: 390, height: 844 })
  await page.goto('/ui/aws/rds/instances')
  await expect(page.getByText(seedId).first()).toBeVisible()
  await expect(page.getByRole('button', { name: 'Create database' })).toBeVisible()
  await expect(page.getByText(/rds\.localhost:5432/).first()).toBeVisible()
})
