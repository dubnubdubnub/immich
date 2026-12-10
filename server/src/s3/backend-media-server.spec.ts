// Ported from open-noodle/gallery (AGPL-3.0), server/src/gallery/utils/backend-media-server.spec.ts @ fe9175dd7,
// extended for per-folder write backends (IMMICH_S3_FOLDERS).
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Readable } from 'node:stream';
import { AssetFileType, CacheControl, JobName, StorageFolder } from 'src/enum.js';
import { BackendMediaServer } from 'src/s3/backend-media-server.js';
import { ImmichRedirectResponse, ImmichStreamResponse } from 'src/s3/media-response.js';
import { S3StorageBackend } from 'src/s3/s3-storage.backend.js';
import { storageBackends } from 'src/s3/storage-backends.js';
import { BaseService } from 'src/services/base.service.js';
import { ImmichFileResponse } from 'src/utils/file.js';
import { ServiceMocks, makeStream, newTestService } from 'test/utils.js';

const makeS3 = () => ({
  put: vi.fn().mockResolvedValue(void 0),
  get: vi.fn(),
  exists: vi.fn().mockResolvedValue(false),
  delete: vi.fn().mockResolvedValue(void 0),
  downloadToTemp: vi.fn(),
  getServeStrategy: vi.fn(),
});

describe(BackendMediaServer.name, () => {
  let sut: BackendMediaServer;
  let mocks: ServiceMocks;
  let s3: ReturnType<typeof makeS3>;

  const useS3 = (...folders: StorageFolder[]) => {
    storageBackends.s3Backend = s3 as unknown as S3StorageBackend;
    storageBackends.s3Folders = new Set(folders);
  };

  beforeEach(() => {
    let service: BaseService;
    ({ sut: service, mocks } = newTestService(BaseService));
    sut = (service as any).backendMedia;
    s3 = makeS3();
  });

  afterEach(() => {
    storageBackends.s3Backend = undefined;
    storageBackends.s3Folders = new Set();
  });

  describe('persistFile', () => {
    it('uploads to S3 and removes the local file when the folder is written to S3', async () => {
      useS3(StorageFolder.Thumbnails);
      const stream = makeStream([Buffer.from('data')]);
      mocks.storage.createPlainReadStream.mockReturnValue(stream as any);

      const result = await sut.persistFile(
        StorageFolder.Thumbnails,
        '/local/out.jpg',
        'thumbs/aa/bb/x.jpg',
        'image/jpeg',
      );

      expect(mocks.storage.createPlainReadStream).toHaveBeenCalledWith('/local/out.jpg');
      expect(s3.put).toHaveBeenCalledWith('thumbs/aa/bb/x.jpg', stream, { contentType: 'image/jpeg' });
      expect(mocks.storage.unlink).toHaveBeenCalledWith('/local/out.jpg');
      expect(result).toBe('thumbs/aa/bb/x.jpg');
    });

    it('keeps the local path when the folder stays on disk, even with S3 configured', async () => {
      useS3(StorageFolder.Upload, StorageFolder.Library);

      const result = await sut.persistFile(
        StorageFolder.Thumbnails,
        '/local/out.jpg',
        'thumbs/aa/bb/x.jpg',
        'image/jpeg',
      );

      expect(result).toBe('/local/out.jpg');
      expect(s3.put).not.toHaveBeenCalled();
      expect(mocks.storage.unlink).not.toHaveBeenCalled();
    });

    it('keeps the local path without S3', async () => {
      const result = await sut.persistFile(StorageFolder.Thumbnails, '/local/out.jpg', 'thumbs/x.jpg');

      expect(result).toBe('/local/out.jpg');
      expect(mocks.storage.createPlainReadStream).not.toHaveBeenCalled();
    });
  });

  describe('persistImageFiles', () => {
    it('rewrites every generated path to its key when thumbs are written to S3', async () => {
      useS3(StorageFolder.Thumbnails);
      mocks.storage.createPlainReadStream.mockReturnValue(makeStream() as any);
      const files = [
        { path: '/data/thumbs/user/as/se/asset_preview.jpeg', type: AssetFileType.Preview, isEdited: false },
        { path: '/data/thumbs/user/as/se/asset_thumbnail.webp', type: AssetFileType.Thumbnail, isEdited: true },
      ];

      await sut.persistImageFiles({ id: 'asset', ownerId: 'user' }, files);

      expect(files.map(({ path }) => path)).toEqual([
        'thumbs/user/as/se/asset_preview.jpeg',
        'thumbs/user/as/se/asset_thumbnail_edited.webp',
      ]);
    });
  });

  describe('moveUploadToBackend', () => {
    const asset = { id: 'asset-id', ownerId: 'user-id' };

    it('does nothing when uploads stay on disk', async () => {
      useS3(StorageFolder.Thumbnails);
      const file = { originalPath: '/data/upload/user-id/ab/cd/asset-id.jpg' } as any;

      await sut.moveUploadToBackend(asset, file);

      expect(s3.put).not.toHaveBeenCalled();
      expect(mocks.asset.update).not.toHaveBeenCalled();
      expect(file.originalPath).toBe('/data/upload/user-id/ab/cd/asset-id.jpg');
    });
  });

  describe('writeFileIfMissing', () => {
    const data = Buffer.from('video');

    it('creates the folder and writes a missing disk file', async () => {
      mocks.storage.checkFileExists.mockResolvedValue(false);

      await expect(sut.writeFileIfMissing('/data/encoded-video/u/ab/cd/x-MP.mp4', data, 'video/mp4')).resolves.toBe(
        true,
      );

      expect(mocks.storage.mkdirSync).toHaveBeenCalledWith('/data/encoded-video/u/ab/cd');
      expect(mocks.storage.createFile).toHaveBeenCalledWith('/data/encoded-video/u/ab/cd/x-MP.mp4', data);
    });

    it('leaves an existing disk file alone', async () => {
      mocks.storage.checkFileExists.mockResolvedValue(true);

      await expect(sut.writeFileIfMissing('/data/x-MP.mp4', data, 'video/mp4')).resolves.toBe(false);

      expect(mocks.storage.createFile).not.toHaveBeenCalled();
    });

    it('uploads a missing S3 object', async () => {
      useS3();

      await expect(sut.writeFileIfMissing('encoded-video/u/ab/cd/x-MP.mp4', data, 'video/mp4')).resolves.toBe(true);

      expect(s3.put).toHaveBeenCalledWith('encoded-video/u/ab/cd/x-MP.mp4', data, { contentType: 'video/mp4' });
      expect(mocks.storage.createFile).not.toHaveBeenCalled();
    });

    it('leaves an existing S3 object alone', async () => {
      useS3();
      s3.exists.mockResolvedValue(true);

      await expect(sut.writeFileIfMissing('encoded-video/u/ab/cd/x-MP.mp4', data, 'video/mp4')).resolves.toBe(false);

      expect(s3.put).not.toHaveBeenCalled();
    });
  });

  describe('serveFromBackend', () => {
    it('answers a disk path with upstream file response', async () => {
      await expect(
        sut.serveFromBackend('/data/thumbs/x.jpg', 'image/jpeg', CacheControl.PrivateWithCache, 'x.jpg'),
      ).resolves.toEqual(
        new ImmichFileResponse({
          path: '/data/thumbs/x.jpg',
          contentType: 'image/jpeg',
          cacheControl: CacheControl.PrivateWithCache,
          fileName: 'x.jpg',
        }),
      );
      expect(s3.getServeStrategy).not.toHaveBeenCalled();
    });

    it('streams an S3 key in proxy mode with the range it was given', async () => {
      useS3();
      const stream = Readable.from([Buffer.from('ab')]);
      s3.getServeStrategy.mockResolvedValue({ type: 'stream', stream, length: 2, contentRange: 'bytes 0-1/10' });

      const response = await sut.serveFromBackend(
        'upload/u/ab/cd/x.mp4',
        'video/mp4',
        CacheControl.PrivateWithCache,
        undefined,
        'inline',
        { range: 'bytes=0-1', acceptsRanges: true },
      );

      expect(s3.getServeStrategy).toHaveBeenCalledWith(
        'upload/u/ab/cd/x.mp4',
        expect.objectContaining({ range: 'bytes=0-1', contentType: 'video/mp4' }),
      );
      expect(response).toBeInstanceOf(ImmichStreamResponse);
      expect(response).toMatchObject({ length: 2, contentRange: 'bytes 0-1/10', acceptsRanges: true });
    });

    it('redirects an S3 key in redirect mode', async () => {
      useS3();
      s3.getServeStrategy.mockResolvedValue({ type: 'redirect', url: 'https://s3.example/x' });

      const response = await sut.serveFromBackend('upload/x.jpg', 'image/jpeg', CacheControl.PrivateWithCache);

      expect(response).toEqual(
        new ImmichRedirectResponse({ url: 'https://s3.example/x', cacheControl: CacheControl.PrivateWithoutCache }),
      );
    });
  });

  describe('ensureLocalFile', () => {
    it('returns a disk path as is, without touching it', async () => {
      const local = await sut.ensureLocalFile('/data/upload/x.jpg', { mtime: new Date(0) });

      expect(local.localPath).toBe('/data/upload/x.jpg');
      expect(mocks.storage.utimes).not.toHaveBeenCalled();
    });

    it('stages an S3 key and gives the copy the requested mtime', async () => {
      useS3();
      const cleanup = vi.fn().mockResolvedValue(void 0);
      s3.downloadToTemp.mockResolvedValue({ tempPath: '/tmp/immich-1.jpg', cleanup });
      const mtime = new Date('2020-01-01T00:00:00Z');

      {
        await using local = await sut.ensureLocalFile('upload/x.jpg', { mtime });
        expect(local.localPath).toBe('/tmp/immich-1.jpg');
        expect(mocks.storage.utimes).toHaveBeenCalledWith('/tmp/immich-1.jpg', mtime, mtime);
      }

      expect(cleanup).toHaveBeenCalled();
    });
  });

  describe('deleteFile / copyFile', () => {
    it('unlinks a disk path and deletes an S3 key', async () => {
      useS3();

      await sut.deleteFile('/data/upload/x.xmp');
      await sut.deleteFile('upload/x.xmp');

      expect(mocks.storage.unlink).toHaveBeenCalledWith('/data/upload/x.xmp');
      expect(s3.delete).toHaveBeenCalledWith('upload/x.xmp');
    });

    it('copies disk to disk with upstream copyFile, and streams into S3 otherwise', async () => {
      useS3();
      const stream = Readable.from([Buffer.from('<x/>')]);
      mocks.storage.createReadStream.mockResolvedValue({ stream } as any);

      await sut.copyFile('/data/a.xmp', '/data/b.xmp');
      expect(mocks.storage.copyFile).toHaveBeenCalledWith('/data/a.xmp', '/data/b.xmp');

      s3.get.mockResolvedValue({ stream });
      await sut.copyFile('upload/a.jpg.xmp', 'upload/b.jpg.xmp');
      expect(s3.put).toHaveBeenCalledWith('upload/b.jpg.xmp', stream, { contentType: 'application/xml' });
    });
  });

  it('queues the local profile image for deletion after uploading it', async () => {
    useS3(StorageFolder.Profile);

    const folder = mkdtempSync(join(tmpdir(), 'immich-profile-'));
    const local = join(folder, 'abcd.jpg');
    writeFileSync(local, 'jpeg');
    s3.put.mockImplementation(async (_key: string, stream: Readable) => {
      for await (const _chunk of stream) {
        // drain
      }
    });

    try {
      const key = await sut.persistProfileImage('user-id', local);

      expect(key).toBe('profile/user-id/ab/cd/abcd.jpg');
      expect(s3.put).toHaveBeenCalledWith('profile/user-id/ab/cd/abcd.jpg', expect.anything(), {
        contentType: 'image/jpeg',
      });
      expect(mocks.job.queue).toHaveBeenCalledWith({ name: JobName.FileDelete, data: { files: [local] } });
    } finally {
      rmSync(folder, { recursive: true, force: true });
    }
  });
});
