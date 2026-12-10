// Fork-only (dubnubdubnub/immich s3): sets up the storage backend registry. Ported from the backend setup in
// open-noodle/gallery (AGPL-3.0) server/src/services/storage.service.ts onBootstrap @ fe9175dd7.
import { LoggingRepository } from 'src/repositories/logging.repository.js';
import { StorageRepository } from 'src/repositories/storage.repository.js';
import { DiskStorageBackend } from 'src/s3/disk-storage.backend.js';
import { S3StorageBackend } from 'src/s3/s3-storage.backend.js';
import { S3StorageEnv } from 'src/s3/s3.config.js';
import { storageBackends } from 'src/s3/storage-backends.js';

/**
Configures `storageBackends` for this process. S3 is set up whenever a bucket is configured, so S3 keys already in
the database stay readable after IMMICH_STORAGE_BACKEND is switched back to disk; writes go to S3 only for the
folders in IMMICH_S3_FOLDERS when IMMICH_STORAGE_BACKEND=s3.
*/
export const initStorageBackends = (
  env: S3StorageEnv,
  mediaLocation: string,
  storageRepository: StorageRepository,
  logger: LoggingRepository,
) => {
  storageBackends.diskBackend = new DiskStorageBackend(mediaLocation, storageRepository);
  storageBackends.s3Backend = env.s3.bucket ? new S3StorageBackend(env.s3) : undefined;

  if (env.backend === 's3' && !storageBackends.s3Backend) {
    throw new Error('IMMICH_STORAGE_BACKEND is set to s3 but IMMICH_S3_BUCKET is not configured');
  }

  storageBackends.s3Folders = new Set(env.s3Folders);

  if (storageBackends.s3Backend) {
    logger.log(
      `S3 storage backend configured (bucket: ${env.s3.bucket}, endpoint: ${env.s3.endpoint ?? 'aws'}, serve mode: ${env.s3.serveMode})`,
    );
  }
  logger.log(
    `New files written to S3 for: ${env.s3Folders.length > 0 ? env.s3Folders.join(', ') : 'none (disk only)'}`,
  );
};
