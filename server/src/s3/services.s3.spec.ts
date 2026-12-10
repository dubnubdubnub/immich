// Fork-only (dubnubdubnub/immich s3): upstream services with S3 originals, under the per-folder split
// (IMMICH_S3_FOLDERS=upload,library) and all-on-S3. Upstream's own specs cover the disk paths unchanged.
import { Stats } from 'node:fs';
import { Readable } from 'node:stream';
import { OutputInfo } from 'sharp';
import { AssetFileType, CacheControl, JobName, StorageFolder } from 'src/enum.js';
import { ImmichStreamResponse } from 'src/s3/media-response.js';
import { S3StorageBackend } from 'src/s3/s3-storage.backend.js';
import { storageBackends } from 'src/s3/storage-backends.js';
import { AssetMediaService } from 'src/services/asset-media.service.js';
import { MediaService } from 'src/services/media.service.js';
import { MetadataService } from 'src/services/metadata.service.js';
import { StorageService } from 'src/services/storage.service.js';
import { AssetFactory } from 'test/factories/asset.factory.js';
import { authStub } from 'test/fixtures/auth.stub.js';
import { getForGenerateThumbnail, getForMetadataExtraction } from 'test/mappers.js';
import { newTestService } from 'test/utils.js';

const makeS3 = () => {
  const cleanup = vi.fn().mockResolvedValue(void 0);
  return {
    cleanup,
    put: vi.fn().mockResolvedValue(void 0),
    delete: vi.fn().mockResolvedValue(void 0),
    exists: vi.fn().mockResolvedValue(false),
    downloadToTemp: vi.fn((key: string) =>
      Promise.resolve({ tempPath: `/tmp/staged-${key.split('/').pop()}`, cleanup }),
    ),
    getServeStrategy: vi.fn(),
  };
};

const setupMedia = () => {
  const { sut, mocks } = newTestService(MediaService);
  const rawInfo = { width: 100, height: 100, channels: 3 } as OutputInfo;
  mocks.person.getFaces.mockResolvedValue([]);
  mocks.ocr.getByAssetId.mockResolvedValue([]);
  mocks.media.decodeImage.mockResolvedValue({ data: Buffer.from('raw'), info: rawInfo });
  mocks.media.getImageMetadata.mockResolvedValue({ width: 100, height: 100, isTransparent: false });
  mocks.media.generateThumbhash.mockResolvedValue(Buffer.from('hash'));
  mocks.storage.createPlainReadStream.mockReturnValue(Readable.from([]) as any);
  return { sut, mocks };
};

describe('services with S3 originals', () => {
  let s3: ReturnType<typeof makeS3>;

  const useS3 = (...folders: StorageFolder[]) => {
    storageBackends.s3Backend = s3 as unknown as S3StorageBackend;
    storageBackends.s3Folders = new Set(folders);
  };

  beforeEach(() => {
    s3 = makeS3();
  });

  afterEach(() => {
    storageBackends.s3Backend = undefined;
    storageBackends.s3Folders = new Set();
  });

  describe(MediaService.name, () => {
    it('stages an S3 original and keeps thumbnails on disk when thumbs are not an S3 folder', async () => {
      useS3(StorageFolder.Upload, StorageFolder.Library);
      const { sut, mocks } = setupMedia();
      const asset = AssetFactory.from({ originalPath: 'upload/user/ab/cd/asset.jpg' }).exif().build();
      mocks.assetJob.getForGenerateThumbnailJob.mockResolvedValue(getForGenerateThumbnail(asset));

      await sut.handleGenerateThumbnails({ id: asset.id });

      expect(s3.downloadToTemp).toHaveBeenCalledWith('upload/user/ab/cd/asset.jpg');
      expect(mocks.media.decodeImage).toHaveBeenCalledWith('/tmp/staged-asset.jpg', expect.anything());
      expect(s3.put).not.toHaveBeenCalled();
      const upserted = mocks.asset.upsertFiles.mock.calls[0][0];
      expect(upserted.length).toBeGreaterThan(0);
      for (const file of upserted) {
        expect(file.path.startsWith('/')).toBe(true);
      }
      expect(s3.cleanup).toHaveBeenCalled();
    });

    it('uploads generated thumbnails and stores their keys when thumbs are an S3 folder', async () => {
      useS3(StorageFolder.Upload, StorageFolder.Library, StorageFolder.Thumbnails);
      const { sut, mocks } = setupMedia();
      const asset = AssetFactory.from({ originalPath: 'upload/user/ab/cd/asset.jpg' }).exif().build();
      mocks.assetJob.getForGenerateThumbnailJob.mockResolvedValue(getForGenerateThumbnail(asset));

      await sut.handleGenerateThumbnails({ id: asset.id });

      const upserted = mocks.asset.upsertFiles.mock.calls[0][0];
      expect(upserted.map(({ path }) => path)).toEqual(
        expect.arrayContaining([expect.stringMatching(/^thumbs\/.*_preview\.jpeg$/)]),
      );
      expect(s3.put).toHaveBeenCalledTimes(upserted.length);
    });
  });

  describe(MetadataService.name, () => {
    it('reads exif from a staged copy that carries the asset modification time', async () => {
      useS3(StorageFolder.Upload, StorageFolder.Library);
      const { sut, mocks } = newTestService(MetadataService);
      const asset = AssetFactory.from({ originalPath: 'upload/user/ab/cd/asset.jpg' }).build();
      mocks.assetJob.getForMetadataExtraction.mockResolvedValue(getForMetadataExtraction(asset));
      mocks.storage.stat.mockResolvedValue({
        size: 123,
        mtime: asset.fileModifiedAt,
        mtimeMs: asset.fileModifiedAt.getTime(),
        birthtimeMs: Date.now(),
      } as Stats);
      mocks.metadata.readTags.mockResolvedValue({});

      await sut.handleMetadataExtraction({ id: asset.id });

      expect(s3.downloadToTemp).toHaveBeenCalledWith('upload/user/ab/cd/asset.jpg');
      expect(mocks.storage.utimes).toHaveBeenCalledWith(
        '/tmp/staged-asset.jpg',
        asset.fileModifiedAt,
        asset.fileModifiedAt,
      );
      expect(mocks.metadata.readTags).toHaveBeenCalledWith('/tmp/staged-asset.jpg');
      expect(mocks.storage.stat).toHaveBeenCalledWith('/tmp/staged-asset.jpg');
      expect(s3.cleanup).toHaveBeenCalled();
    });

    it('checks sidecar candidates of an S3 original in the bucket', async () => {
      useS3(StorageFolder.Upload, StorageFolder.Library);
      const { sut, mocks } = newTestService(MetadataService);
      const asset = AssetFactory.from({ originalPath: 'upload/user/ab/cd/asset.jpg' }).build();
      mocks.assetJob.getForSidecarCheckJob.mockResolvedValue({ ...asset, files: [] } as any);
      s3.exists.mockImplementation((key: string) => Promise.resolve(key === 'upload/user/ab/cd/asset.jpg.xmp'));

      await sut.handleSidecarCheck({ id: asset.id });

      expect(mocks.storage.checkFileExists).not.toHaveBeenCalled();
      expect(mocks.asset.upsertFile).toHaveBeenCalledWith({
        assetId: asset.id,
        type: AssetFileType.Sidecar,
        path: 'upload/user/ab/cd/asset.jpg.xmp',
      });
    });
  });

  describe(AssetMediaService.name, () => {
    it('streams an S3 original through the server with the client range', async () => {
      useS3(StorageFolder.Upload, StorageFolder.Library);
      const { sut, mocks } = newTestService(AssetMediaService);
      const asset = AssetFactory.from({ originalPath: 'upload/user/ab/cd/asset.jpg' }).build();
      mocks.access.asset.checkOwnerAccess.mockResolvedValue(new Set([asset.id]));
      mocks.asset.getForOriginal.mockResolvedValue(asset);
      const stream = Readable.from([Buffer.from('ab')]);
      s3.getServeStrategy.mockResolvedValue({ type: 'stream', stream, length: 2, contentRange: 'bytes 0-1/9' });

      const response = await sut.downloadOriginal(authStub.admin, asset.id, {}, 'bytes=0-1');

      expect(s3.getServeStrategy).toHaveBeenCalledWith(
        'upload/user/ab/cd/asset.jpg',
        expect.objectContaining({ range: 'bytes=0-1', cacheControl: CacheControl.PrivateWithCache }),
      );
      expect(response).toBeInstanceOf(ImmichStreamResponse);
      expect(response).toMatchObject({ contentRange: 'bytes 0-1/9', acceptsRanges: true });
    });
  });

  describe(StorageService.name, () => {
    it('deletes S3 keys from the bucket and disk paths from the disk', async () => {
      useS3(StorageFolder.Upload);
      const { sut, mocks } = newTestService(StorageService);

      await sut.handleDeleteFiles({ files: ['upload/user/ab/cd/asset.jpg', '/data/thumbs/user/x.jpg'] });

      expect(s3.delete).toHaveBeenCalledWith('upload/user/ab/cd/asset.jpg');
      expect(mocks.storage.unlink).toHaveBeenCalledWith('/data/thumbs/user/x.jpg');
      expect(mocks.storage.unlink).not.toHaveBeenCalledWith('upload/user/ab/cd/asset.jpg');
    });
  });

  it('queues the deletion of a just-uploaded local file once it is in S3', async () => {
    useS3(StorageFolder.Upload, StorageFolder.Library);
    const { sut, mocks } = newTestService(AssetMediaService);
    const backendMedia = (sut as any).backendMedia;
    const { mkdtempSync, writeFileSync, rmSync } = await import('node:fs');
    const { join } = await import('node:path');
    const { tmpdir } = await import('node:os');
    const folder = mkdtempSync(join(tmpdir(), 'immich-upload-'));
    const local = join(folder, 'upload.jpg');
    writeFileSync(local, 'jpeg');
    s3.put.mockImplementation(async (_key: string, source: Readable) => {
      for await (const _chunk of source) {
        // drain
      }
    });

    try {
      const file = { originalPath: local } as any;
      await backendMedia.moveUploadToBackend({ id: 'abcd-asset', ownerId: 'user' }, file);

      expect(s3.put).toHaveBeenCalledWith('upload/user/ab/cd/abcd-asset.jpg', expect.anything(), {
        contentType: 'image/jpeg',
      });
      expect(mocks.asset.update).toHaveBeenCalledWith({
        id: 'abcd-asset',
        originalPath: 'upload/user/ab/cd/abcd-asset.jpg',
      });
      expect(mocks.job.queue).toHaveBeenCalledWith({ name: JobName.FileDelete, data: { files: [local] } });
      expect(file.originalPath).toBe('upload/user/ab/cd/abcd-asset.jpg');
    } finally {
      rmSync(folder, { recursive: true, force: true });
    }
  });
});
