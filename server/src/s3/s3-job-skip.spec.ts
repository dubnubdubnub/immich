// Ported from open-noodle/gallery (AGPL-3.0), server/src/gallery/utils/s3-job-skip.spec.ts @ fe9175dd7.
import { BadRequestException } from '@nestjs/common';
import { JobName, JobStatus, QueueName } from 'src/enum.js';
import { S3StorageBackend } from 'src/s3/s3-storage.backend.js';
import { storageBackends } from 'src/s3/storage-backends.js';
import { IntegrityService } from 'src/services/integrity.service.js';
import { JobService } from 'src/services/job.service.js';
import type { JobItem } from 'src/types.js';
import { ServiceMocks, newTestService } from 'test/utils.js';

describe('integrity jobs on S3 (open-noodle/gallery#685)', () => {
  let sut: JobService;
  let mocks: ServiceMocks;

  beforeEach(() => {
    ({ sut, mocks } = newTestService(JobService));
    mocks.job.run.mockResolvedValue(JobStatus.Success);
  });

  afterEach(() => {
    storageBackends.s3Backend = undefined;
  });

  const scanJobs: JobItem[] = [
    { name: JobName.IntegrityUntrackedFilesQueueAll, data: {} },
    { name: JobName.IntegrityUntrackedFiles, data: { type: 'asset_file', paths: [] } as never },
    { name: JobName.IntegrityUntrackedFilesRefresh, data: { items: [] } },
    { name: JobName.IntegrityMissingFilesQueueAll, data: {} },
    { name: JobName.IntegrityMissingFiles, data: { items: [] } },
    { name: JobName.IntegrityMissingFilesRefresh, data: { items: [] } },
    { name: JobName.IntegrityChecksumFiles, data: {} },
    { name: JobName.IntegrityChecksumFilesRefresh, data: { items: [] } },
  ];

  it.each(scanJobs)('skips $name without running its handler when an S3 backend is configured', async (job) => {
    storageBackends.s3Backend = {} as S3StorageBackend;

    await sut.onJobRun(QueueName.IntegrityCheck, job);

    expect(mocks.job.run).not.toHaveBeenCalled();
    expect(mocks.event.emit).toHaveBeenCalledWith('JobSuccess', { job, response: JobStatus.Skipped });
  });

  it.each(scanJobs)('runs $name when no S3 backend is configured', async (job) => {
    storageBackends.s3Backend = void 0;

    await sut.onJobRun(QueueName.IntegrityCheck, job);

    expect(mocks.job.run).toHaveBeenCalledWith(job);
  });

  it.each<JobItem>([
    { name: JobName.IntegrityDeleteReportType, data: { type: 'missing_file' } as never },
    { name: JobName.IntegrityDeleteReports, data: { reports: [] } as never },
  ])('skips report deletion ($name), which trashes assets and unlinks paths, on S3', async (job) => {
    storageBackends.s3Backend = {} as S3StorageBackend;

    await sut.onJobRun(QueueName.IntegrityCheck, job);

    expect(mocks.job.run).not.toHaveBeenCalled();
    expect(mocks.event.emit).toHaveBeenCalledWith('JobSuccess', { job, response: JobStatus.Skipped });
  });

  it('refuses the per-report delete endpoint on S3 before reading the report', async () => {
    storageBackends.s3Backend = {} as S3StorageBackend;
    const { sut: integrity, mocks: integrityMocks } = newTestService(IntegrityService);

    await expect(integrity.deleteIntegrityReport('user-id', 'report-id')).rejects.toBeInstanceOf(BadRequestException);

    expect(integrityMocks.integrityReport.getById).not.toHaveBeenCalled();
    expect(integrityMocks.asset.updateAll).not.toHaveBeenCalled();
    expect(integrityMocks.storage.unlink).not.toHaveBeenCalled();
  });

  it('runs jobs on other queues on S3', async () => {
    storageBackends.s3Backend = {} as S3StorageBackend;
    const job: JobItem = { name: JobName.AssetGenerateThumbnails, data: { id: 'asset-id' } };

    await sut.onJobRun(QueueName.ThumbnailGeneration, job);

    expect(mocks.job.run).toHaveBeenCalledWith(job);
  });
});
