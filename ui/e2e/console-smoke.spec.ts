import { expect, test } from '@playwright/test'
import { readFileSync } from 'node:fs'
import { fileURLToPath } from 'node:url'

/**
 * Every static route in the GCP console must boot, render and finish its API
 * calls without a console error, an uncaught exception, or a 4xx/5xx on
 * /api/ui. Routes are read from the router itself, so a page added to the
 * console is covered the moment it is registered, and a page deleted from the
 * router cannot linger in a hand-maintained list.
 *
 * Detail routes (those with a `:param` segment) are covered by the seeded
 * create/read spec instead: they need a real resource id.
 */
const source = readFileSync(
  fileURLToPath(new URL('../src/gcp/GcpApp.tsx', import.meta.url)),
  'utf8',
)

const routes = [
  ...new Set([...source.matchAll(/path="(\/gcp[^"]*)"/g)].map((match) => match[1])),
]
  .filter((route) => !route.includes(':'))
  .sort()

// Guards the regexes above: a refactor that moves routes out of GcpApp.tsx
// must not silently leave this suite testing nothing.
test('the console router exposes static routes', () => {
  expect(routes.length).toBeGreaterThanOrEqual(25)
  expect(routes).toContain('/gcp')
  expect(routes).toContain('/gcp/storage/buckets')
})

/** Console noise that is not a page defect (the SPA's own favicon probe). */
const IGNORED_CONSOLE = [/favicon/i]

for (const route of routes) {
  test(`renders cleanly: ${route}`, async ({ page }) => {
    const consoleErrors: string[] = []
    const pageErrors: string[] = []
    const failedRequests: string[] = []

    page.on('console', (message) => {
      if (message.type() !== 'error') return
      const text = message.text()
      if (IGNORED_CONSOLE.some((pattern) => pattern.test(text))) return
      consoleErrors.push(text)
    })
    page.on('pageerror', (error) => pageErrors.push(String(error)))
    page.on('response', (response) => {
      if (!response.url().includes('/api/ui/')) return
      if (response.status() >= 400) {
        failedRequests.push(`${response.status()} ${new URL(response.url()).pathname}`)
      }
    })

    const response = await page.goto(`/ui${route}`, { waitUntil: 'domcontentloaded' })
    expect(response?.status(), `HTTP status for ${route}`).toBeLessThan(400)

    // The shell must paint. SSE keeps the network busy, so wait for the frame
    // rather than for networkidle (which never settles while the stream is up).
    await expect(page.getByText('JaisCloud').first()).toBeVisible()
    // One tick for the page's own queries to fire and settle into a transcript.
    await page.waitForTimeout(700)

    expect(pageErrors, `uncaught exceptions on ${route}`).toEqual([])
    expect(consoleErrors, `console errors on ${route}`).toEqual([])
    expect(failedRequests, `failed API calls on ${route}`).toEqual([])

    const text = await page.locator('body').innerText()
    expect(text.length, `rendered content on ${route}`).toBeGreaterThan(150)
    expect(text).not.toMatch(/Something went wrong|Failed to load|Internal Server Error/)
  })
}
