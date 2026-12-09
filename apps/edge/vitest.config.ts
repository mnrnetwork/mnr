import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { defineConfig } from 'vitest/config';

const here = path.dirname(fileURLToPath(import.meta.url));

export default defineConfig({
  resolve: {
    alias: {
      // Let DO wrappers import from "cloudflare:workers" under plain Node
      // vitest (health module tests); workerd provides the real module.
      'cloudflare:workers': path.join(here, 'test/shims/cloudflare-workers.ts'),
    },
  },
  test: {
    environment: 'node',
    include: ['test/**/*.test.ts'],
  },
});