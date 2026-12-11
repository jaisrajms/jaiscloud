import { expect, test, type APIRequestContext } from '@playwright/test'

/**
 * Seeded create/read flows: the console must show what the wire API created.
 *
 * These complement the route smoke, which cannot test detail pages (they need a
 * resource id) and cannot catch a mismatch between what the API stored and what
 * the console asks for. The scheduler case is the sharp one: jobs.create takes
 * its id from the required `jobId` query parameter, so a job created that way
 * must be reachable at that id.
 */
const UI_BASE = process.env.UIA_UI_BASE ?? `http://localhost:${process.env.UIA_UI_PORT ?? 4567}`
const WIRE_BASE = process.env.UIA_WIRE ?? `http://localhost:${process.env.UIA_WIRE_PORT ?? 8080}`
const LOCATION = 'us-central1'

const run = Date.now().toString(36).slice(-6)
const bucket = `qa-smoke-bucket-${run}`
const topic = `qa-smoke-topic-${run}`
const accountId = `qa-smoke-${run}`
const secret = `qa-smoke-secret-${run}`
const job = `qa-smoke-job-${run}`

let project = 'jaiscloud-project'
let wire: APIRequestContext
let accountEmail = ''

const seed = async (method: 'POST' | 'PUT', path: string, data?: unknown) => {
  const response = await wire.fetch(path, { method, data })
  expect(response.status(), `${method} ${path}: ${await response.text()}`).toBeLessThan(400)
}

test.beforeAll(async ({ playwright }) => {
  wire = await playwright.request.newContext({ baseURL: WIRE_BASE })
  const meta = await wire.get(`${UI_BASE}/api/ui/v1/meta`)
  expect(meta.ok()).toBeTruthy()
  project = (await meta.json()).accountId
  accountEmail = `${accountId}@${project}.iam.gserviceaccount.com`

  await seed('POST', `/storage/v1/b?project=${project}`, { name: bucket })
  await seed('PUT', `/v1/projects/${project}/topics/${topic}`, {})
  await seed('POST', `/v1/projects/${project}/serviceAccounts`, {
    accountId,
    serviceAccount: { displayName: 'Console smoke' },
  })
  await seed('POST', `/v1/projects/${project}/secrets?secretId=${secret}`, {
    replication: { automatic: {} },
  })
  // The id rides the required jobId query parameter, exactly as gcloud and
  // Terraform send it.
  await seed('POST', `/v1/projects/${project}/locations/${LOCATION}/jobs?jobId=${job}`, {
    schedule: '*/5 * * * *',
    timeZone: 'UTC',
    httpTarget: { uri: 'https://example.com/console-smoke', httpMethod: 'POST' },
  })
})

test.afterAll(async () => {
  const cleanup: Array<[string, string]> = [
    ['DELETE', `/storage/v1/b/${bucket}`],
    ['DELETE', `/v1/projects/${project}/topics/${topic}`],
    ['DELETE', `/v1/projects/${project}/serviceAccounts/${accountEmail}`],
    ['DELETE', `/v1/projects/${project}/secrets/${secret}`],
    ['DELETE', `/v1/projects/${project}/locations/${LOCATION}/jobs/${job}`],
  ]
  for (const [method, path] of cleanup) await wire.fetch(path, { method }).catch(() => {})
  await wire.dispose()
})

test('lists the seeded bucket and opens its detail page', async ({ page }) => {
  await page.goto('/ui/gcp/storage/buckets')
  await expect(page.getByRole('link', { name: bucket })).toBeVisible()
  await page.getByRole('link', { name: bucket }).click()
  await expect(page.getByText(bucket).first()).toBeVisible()
})

test('lists the seeded pubsub topic', async ({ page }) => {
  await page.goto('/ui/gcp/pubsub/topics')
  await expect(page.getByRole('link', { name: topic })).toBeVisible()
})

test('lists the seeded service account', async ({ page }) => {
  await page.goto('/ui/gcp/iam/service-accounts')
  await expect(page.getByText(accountEmail).first()).toBeVisible()
})

test('lists the seeded secret', async ({ page }) => {
  await page.goto('/ui/gcp/secretmanager/secrets')
  await expect(page.getByRole('link', { name: secret })).toBeVisible()
})

test('a scheduler job created with jobId is listed and reachable at that id', async ({
  page,
}) => {
  // The wire contract: the id the caller asked for is the id that exists.
  const direct = await wire.get(`/v1/projects/${project}/locations/${LOCATION}/jobs/${job}`)
  expect(direct.status()).toBe(200)
  expect((await direct.json()).name).toBe(
    `projects/${project}/locations/${LOCATION}/jobs/${job}`,
  )

  // The console contract: the list links to that id and the detail page loads.
  await page.goto('/ui/gcp/scheduler/jobs')
  await page.getByRole('link', { name: job }).click()
  await expect(page).toHaveURL(new RegExp(`/scheduler/jobs/${LOCATION}/${job}$`))
  await expect(page.getByText('Schedule').first()).toBeVisible()
})
