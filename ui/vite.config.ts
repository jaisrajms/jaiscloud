/// <reference types="vitest/config" />
import { defineConfig } from 'vite'
import react from '@vitejs/plugin-react'

export default defineConfig({
  plugins: [react()],
  base: '/ui/',
  test: {
    // The console smoke suite lives in e2e/ and runs under @playwright/test;
    // vitest's default include would also collect its .spec.ts files.
    include: ['src/**/*.test.ts', 'src/**/*.test.tsx'],
  },
  build: {
    // MUST output to internal/ui/dist/ — go:embed in internal/ui/assets_ui.go looks there.
    // go:embed cannot use '..' paths, so Vite must write INTO the Go package directory.
    outDir: '../internal/ui/dist',
    emptyOutDir: true,
    reportCompressedSize: true,
  },
  server: {
    port: 5173,
    proxy: {
      '/api/ui': { target: 'http://localhost:4567', changeOrigin: true },
      '/ui': { target: 'http://localhost:4567', changeOrigin: true },
    },
  },
})
