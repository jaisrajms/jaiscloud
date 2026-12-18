import { defineConfig, devices } from '@playwright/test'
import path from 'node:path'
import { fileURLToPath } from 'node:url'

const repoRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..')
const uiPort = Number(process.env.UIA_AWS_UI_PORT ?? 4577)
const wirePort = Number(process.env.UIA_AWS_WIRE_PORT ?? 8090)

/**
 * AWS console smoke/CRUD suite.
 *
 * The GCP suite (playwright.config.ts) starts its own ephemeral emulator; this
 * config does the same for the AWS binary so RDS console regressions (like the
 * endpoint port mapping) are caught by a real browser against the real wire.
 *
 * Requires the Playwright browser once per machine:
 *   pnpm --dir ui exec playwright install chromium
 */
export default defineConfig({
  testDir: './e2e-aws',
  fullyParallel: false,
  workers: 1,
  retries: 0,
  forbidOnly: !!process.env.CI,
  timeout: 45_000,
  expect: { timeout: 10_000 },
  reporter: process.env.CI ? [['github'], ['list']] : 'list',
  outputDir: 'test-results-aws',
  use: {
    baseURL: `http://localhost:${uiPort}`,
    trace: 'retain-on-failure',
    screenshot: 'only-on-failure',
    video: 'off',
  },
  webServer: {
    command: `${process.env.UIA_AWS_BINARY ?? './jaiscloud-aws'} start --ephemeral --ui --log-level warn --port ${wirePort} --ui-port ${uiPort}`,
    cwd: repoRoot,
    url: `http://localhost:${uiPort}/api/ui/v1/meta`,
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
