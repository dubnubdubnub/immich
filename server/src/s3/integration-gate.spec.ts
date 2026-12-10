// Fork-only (dubnubdubnub/immich s3): the Garage specs fail, not skip, when IMMICH_TEST_S3_REQUIRED says they must run.
import { execFile } from 'node:child_process';
import { dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';
import { isS3IntegrationRequired } from 'test/s3/integration.js';

const serverRoot = resolve(dirname(fileURLToPath(import.meta.url)), '../..');

describe('S3 integration gate', () => {
  it('reads IMMICH_TEST_S3_REQUIRED', () => {
    expect(isS3IntegrationRequired({ IMMICH_TEST_S3_REQUIRED: '1' })).toBe(true);
    expect(isS3IntegrationRequired({ IMMICH_TEST_S3_REQUIRED: 'true' })).toBe(true);
    expect(isS3IntegrationRequired({})).toBe(false);
    expect(isS3IntegrationRequired({ CI: 'true' })).toBe(false);
  });

  it('fails the Garage specs when they are required but no endpoint is set', { timeout: 120_000 }, async () => {
    const { IMMICH_TEST_S3_ENDPOINT: _endpoint, ...env } = process.env;
    const run = promisify(execFile)(
      process.execPath,
      [
        resolve(serverRoot, 'node_modules/vitest/vitest.mjs'),
        'run',
        '--config',
        'test/vitest.config.mjs',
        'src/s3/s3-storage.backend.integration.spec.ts',
      ],
      { cwd: serverRoot, env: { ...env, IMMICH_TEST_S3_REQUIRED: '1' } },
    );

    const error = await run.then(
      () => null,
      (error_) => error_,
    );
    expect(error).not.toBeNull();
    expect(`${error.stdout}${error.stderr}`).toContain(
      'IMMICH_TEST_S3_REQUIRED is set but IMMICH_TEST_S3_ENDPOINT is not',
    );
  });
});
