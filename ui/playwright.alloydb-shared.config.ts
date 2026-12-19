import { defineConfig, devices } from '@playwright/test'
import path from 'node:path'
import { fileURLToPath } from 'node:url'

const repoRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..')
const uiPort = Number(process.env.UIA_ALLOYDB_UI_PORT ?? 4577)
const wirePort = Number(process.env.UIA_ALLOYDB_WIRE_PORT ?? 18080)
const pgPort = Number(process.env.UIA_ALLOYDB_PG_PORT ?? 55436)

/**
 * AlloyDB shared SQL data-plane console coverage. Starts jaiscloud-gcp in
 * persistent mode with JAISCLOUD_SQL_DATA_PLANE=shared against Docker. The
 * binary must be built with `-tags ui` and the postgres image pulled.
 */
export default defineConfig({
  testDir: './e2e',
  testMatch: 'alloydb-shared.spec.ts',
  fullyParallel: false,
  workers: 1,
  retries: 0,
  forbidOnly: !!process.env.CI,
  timeout: 120_000,
  expect: { timeout: 20_000 },
  reporter: process.env.CI ? [['github'], ['list']] : 'list',
  outputDir: 'test-results-alloydb-shared',
  use: {
    baseURL: `http://localhost:${uiPort}`,
    trace: 'retain-on-failure',
    screenshot: 'only-on-failure',
    video: 'off',
  },
  webServer: {
    command: `JAISCLOUD_SQL_DATA_PLANE=shared JAISCLOUD_ALLOYDB_EXECUTOR_MODE=docker JAISCLOUD_DOCKER_SOCKET=${process.env.JAISCLOUD_ALLOYDB_DOCKER_SOCKET ?? '/var/run/docker.sock'} JAISCLOUD_ALLOYDB_PORT=${pgPort} JAISCLOUD_INSTANCE_ID=ui-shared-test JAISCLOUD_SQL_POSTGRES_VERSION=18 ./jaiscloud-gcp start --ui --log-level warn --port ${wirePort} --ui-port ${uiPort} --data-dir /tmp/jaiscloud-ui-alloydb-shared`,
    cwd: repoRoot,
    url: `http://localhost:${uiPort}/api/ui/v1/meta`,
    reuseExistingServer: false,
    timeout: 120_000,
  },
  projects: [
    {
      name: 'chromium',
      use: { ...devices['Desktop Chrome'] },
    },
  ],
})
