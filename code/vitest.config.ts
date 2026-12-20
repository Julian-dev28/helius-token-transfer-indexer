import { defineConfig } from 'vitest/config';

export default defineConfig({
  test: {
    environment: 'node',
    globals: false,
    include: ['tests/**/*.test.ts'],
    // PGlite-backed DB tests spin up a real (WASM) Postgres per test file;
    // keep them from stepping on each other / the default 5s hook timeout.
    testTimeout: 20_000,
    hookTimeout: 20_000,
    coverage: {
      provider: 'v8',
      reporter: ['text', 'html', 'json-summary'],
      include: ['src/**/*.ts'],
      exclude: ['src/types.ts'],
      // `main()` in streaming-consumer.ts and backfill-worker.ts, and the
      // `if (RUN_LIVE)` entrypoint guards, are marked with inline
      // `/* v8 ignore start/stop */` comments (see those files) rather than
      // excluded here: everything *except* that thin live-wiring adapter is
      // held to the thresholds below. types.ts is excluded wholesale because
      // it is interfaces/type-only and has nothing to execute.
      thresholds: {
        lines: 95,
        branches: 95,
        functions: 95,
        statements: 95,
      },
    },
  },
});
