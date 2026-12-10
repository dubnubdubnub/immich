// Fork-only (dubnubdubnub/immich s3): gate for the specs that need a real S3 endpoint (server/test/s3/garage.sh).
// Without IMMICH_TEST_S3_ENDPOINT they are skipped, unless IMMICH_TEST_S3_REQUIRED=1 (set by the s3-image CI
// workflow): then the run fails, so a CI misconfiguration cannot pass by silently skipping the Garage half.
import { describe, it } from 'vitest';

export const s3TestEndpoint = process.env.IMMICH_TEST_S3_ENDPOINT || undefined;
export const isS3IntegrationRequired = (env: NodeJS.ProcessEnv = process.env) =>
  env.IMMICH_TEST_S3_REQUIRED === '1' || env.IMMICH_TEST_S3_REQUIRED === 'true';

/** `describe` when an S3 endpoint is configured; a failing test when one is required but missing; else skipped. */
export const describeS3Integration = (name: string, factory: () => void) => {
  if (s3TestEndpoint) {
    describe(name, factory);
  } else if (isS3IntegrationRequired()) {
    describe(name, () => {
      it('has an S3 endpoint to run against', () => {
        throw new Error(
          'IMMICH_TEST_S3_REQUIRED is set but IMMICH_TEST_S3_ENDPOINT is not: start one with `eval "$(test/s3/garage.sh start)"`',
        );
      });
    });
  } else {
    describe.skip(name, factory);
  }
};
