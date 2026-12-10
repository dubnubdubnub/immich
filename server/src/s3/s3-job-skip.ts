// Ported from open-noodle/gallery (AGPL-3.0), server/src/gallery/utils/s3-job-skip.ts @ fe9175dd7.
// Changes: report deletion is skipped too, and the report delete endpoint is refused (assertIntegrityActionsAllowed).
import { BadRequestException } from '@nestjs/common';
import { QueueName } from 'src/enum.js';
import { LoggingRepository } from 'src/repositories/logging.repository.js';
import { storageBackends } from 'src/s3/storage-backends.js';
import type { JobItem } from 'src/types.js';

/**
Integrity checks read the filesystem directly (stat/walk/read streams) and are not S3-aware: on instances with an S3
storage backend they would report every S3-stored file as missing or corrupt. Acting on a report is not database-only
either: deleting a report trashes its asset (missing file, checksum mismatch), deletes its asset_file row, or unlinks
an untracked path. Reports written before S3 was configured, or before a storage migration moved their files, would
trash healthy S3 assets. So JobService.onJobRun skips every IntegrityCheck job, report deletion included, whenever an
S3 backend is configured (mixed disk+S3 setups mid-migration too). Tracked in open-noodle/gallery#685.
*/
export const isSkippedOnS3 = (queueName: QueueName, _job: JobItem, logger: LoggingRepository): boolean => {
  if (queueName !== QueueName.IntegrityCheck || !storageBackends.s3Backend) {
    return false;
  }

  logger.warn(
    'Skipping integrity job: an S3 storage backend is configured and integrity checks and report actions are not S3-aware (see FORK.md).',
  );
  return true;
};

/** IntegrityService.deleteIntegrityReport (the per-report action endpoint) is refused for the same reason. */
export const assertIntegrityActionsAllowed = () => {
  if (storageBackends.s3Backend) {
    throw new BadRequestException(
      'Integrity report actions are disabled while an S3 storage backend is configured: they could trash assets stored in S3',
    );
  }
};
