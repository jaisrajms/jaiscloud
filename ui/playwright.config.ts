import { defineConfig, devices } from '@playwright/test'
import path from 'node:path'
import { fileURLToPath } from 'node:url'

const repoRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..')
const uiPort = Number(process.env.UIA_UI_PORT ?? 4567)
const wirePort = Number(process.env.UIA_WIRE_PORT ?? 8080)

/**
 * Smoke suite for the emulator console.
 *
 * One emulator serves every test, so the suite runs single-worker against an
 * ephemeral instance (`make build-ui-gcp` produces the binary it starts). The
 * tests assert that each page boots, renders and talks to its API without
 * console errors — the class of breakage unit tests and code review cannot see.
 *
 * Requires the Playwright browser once per machine:
 *   pnpm --dir ui exec playwright install chromium
 */
export default defineConfig({
  testDir: './e2e',
  testIgnore: 'alloydb-shared.spec.ts',
  fullyParallel: false,
  // One shared emulator; parallel pages would race the seeded fixtures.
  workers: 1,
  // A console test that needs a retry is a bug worth seeing.
  retries: 0,
  forbidOnly: !!process.env.CI,
  timeout: 45_000,
  expect: { timeout: 10_000 },
  reporter: process.env.CI ? [['github'], ['list']] : 'list',
  outputDir: 'test-results',
  use: {
    baseURL: `http://localhost:${uiPort}`,
    trace: 'retain-on-failure',
    screenshot: 'only-on-failure',
    video: 'off',
  },
  webServer: {
    // warn-level: the emulator logs one line per request otherwise, which
    // buries the test output.
     command: `${process.env.UIA_BINARY ?? './jaiscloud-gcp'} start --ephemeral --ui --log-level warn --port ${wirePort} --ui-port ${uiPort}`,
    cwd: repoRoot,
    url: `http://localhost:${uiPort}/api/ui/v1/meta`,
    // A developer's `make server-ui-gcp` is reused instead of fought over.
    reuseExistingServer: !process.env.CI,
    timeout: 60_000,
  },
  projects: [
    {
      name: 'chromium',
      use: { ...devices['Desktop Chrome'] },
    },
  ],
})
