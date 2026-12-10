// Ported from open-noodle/gallery (AGPL-3.0), server/src/gallery/utils/backend-media-server.spec.ts @ fe9175dd7,
// extended for per-folder write backends (IMMICH_S3_FOLDERS).
import { CLS_REQ, ClsServiceManager } from 'nestjs-cls';
import { createHash } from 'node:crypto';
import { existsSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Readable } from 'node:stream';
import { buffer } from 'node:stream/consumers';
import { AssetFileType, CacheControl, JobName, StorageFolder } from 'src/enum.js';
import { BackendMediaServer } from 'src/s3/backend-media-server.js';
import {
  ImmichRangeNotSatisfiableResponse,
  ImmichRedirectResponse,
  ImmichStreamResponse,
} from 'src/s3/media-response.js';
import { S3StorageBackend } from 'src/s3/s3-storage.backend.js';
import { RangeNotSatisfiableError } from 'src/s3/storage-backend.interface.js';
import { storageBackends } from 'src/s3/storage-backends.js';
import { BaseService } from 'src/services/base.service.js';
import { ImmichFileResponse } from 'src/utils/file.js';
import { ServiceMocks, makeStream, newTestService } from 'test/utils.js';

const makeS3 = () => ({
  put: vi.fn().mockResolvedValue(void 0),
  stat: vi.fn(),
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

    describe('with uploads in S3', () => {
      let folder: string;
      let local: string;
      let sidecar: string;
      let stored: Map<string, Buffer>;
      const content = Buffer.from('jpeg bytes');
      const checksum = createHash('sha1').update(content).digest();

      const uploadFile = (overrides: Record<string, unknown> = {}) =>
        ({ originalPath: local, checksum, size: content.length, ...overrides }) as any;

      beforeEach(() => {
        useS3(StorageFolder.Upload, StorageFolder.Library);
        folder = mkdtempSync(join(tmpdir(), 'immich-upload-'));
        local = join(folder, 'upload.jpg');
        sidecar = join(folder, 'upload.xmp');
        writeFileSync(local, content);
        writeFileSync(sidecar, '<xmp/>');
        stored = new Map();
        s3.put.mockImplementation(async (key: string, source: Readable) => {
          stored.set(key, await buffer(source));
        });
        s3.stat.mockImplementation((key: string) => Promise.resolve({ size: stored.get(key)?.length ?? 0 }));
        mocks.storage.unlink.mockImplementation((path: string) => {
          rmSync(path);
          return Promise.resolve();
        });
      });

      afterEach(() => {
        rmSync(folder, { recursive: true, force: true });
      });

      it('points the row at the key only after a verified upload, and deletes the local file last', async () => {
        const file = uploadFile();
        const sidecarFile = { originalPath: sidecar } as any;

        await sut.moveUploadToBackend(asset, file, sidecarFile);

        expect(stored.get('upload/user-id/as/se/asset-id.jpg')).toEqual(content);
        expect(mocks.asset.update).toHaveBeenCalledWith({
          id: 'asset-id',
          originalPath: 'upload/user-id/as/se/asset-id.jpg',
        });
        expect(mocks.asset.upsertFile).toHaveBeenCalledWith({
          assetId: 'asset-id',
          path: 'upload/user-id/as/se/asset-id.xmp',
          type: AssetFileType.Sidecar,
        });
        expect(s3.put).toHaveBeenCalledWith('upload/user-id/as/se/asset-id.xmp', expect.anything(), {
          contentType: 'application/xml',
        });
        // upload -> verify -> repoint -> delete local, in that order
        const [putOrder] = s3.put.mock.invocationCallOrder;
        const [statOrder] = s3.stat.mock.invocationCallOrder;
        const [updateOrder] = mocks.asset.update.mock.invocationCallOrder;
        const [unlinkOrder] = mocks.storage.unlink.mock.invocationCallOrder;
        expect(putOrder).toBeLessThan(statOrder);
        expect(statOrder).toBeLessThan(updateOrder);
        expect(updateOrder).toBeLessThan(unlinkOrder);
        expect(mocks.storage.unlink).toHaveBeenCalledWith(local);
        expect(existsSync(local)).toBe(false);
        expect(mocks.job.queue).not.toHaveBeenCalled();
        expect(file.originalPath).toBe('upload/user-id/as/se/asset-id.jpg');
        expect(sidecarFile.originalPath).toBe('upload/user-id/as/se/asset-id.xmp');
      });

      it('keeps the asset on its local file when the upload fails, and removes the partial object', async () => {
        s3.put.mockRejectedValue(new Error('connection reset'));
        const file = uploadFile();
        const sidecarFile = { originalPath: sidecar } as any;

        await expect(sut.moveUploadToBackend(asset, file, sidecarFile)).resolves.toBeUndefined();

        expect(s3.delete).toHaveBeenCalledWith('upload/user-id/as/se/asset-id.jpg');
        expect(mocks.asset.update).not.toHaveBeenCalled();
        expect(mocks.asset.upsertFile).not.toHaveBeenCalled();
        expect(mocks.storage.unlink).not.toHaveBeenCalled();
        expect(existsSync(local)).toBe(true);
        expect(existsSync(sidecar)).toBe(true);
        expect(file.originalPath).toBe(local);
        expect(sidecarFile.originalPath).toBe(sidecar);
      });

      it('keeps the asset on its local file when what was sent does not match the upload checksum', async () => {
        const file = uploadFile({ checksum: createHash('sha1').update('something else').digest() });

        await sut.moveUploadToBackend(asset, file);

        expect(s3.delete).toHaveBeenCalledWith('upload/user-id/as/se/asset-id.jpg');
        expect(mocks.asset.update).not.toHaveBeenCalled();
        expect(existsSync(local)).toBe(true);
        expect(file.originalPath).toBe(local);
      });

      it('keeps the asset on its local file when the stored object is short', async () => {
        s3.stat.mockResolvedValue({ size: 3 });
        const file = uploadFile();

        await sut.moveUploadToBackend(asset, file);

        expect(s3.delete).toHaveBeenCalledWith('upload/user-id/as/se/asset-id.jpg');
        expect(mocks.asset.update).not.toHaveBeenCalled();
        expect(existsSync(local)).toBe(true);
      });

      it('keeps both copies when the row cannot be repointed', async () => {
        mocks.asset.update.mockRejectedValue(new Error('database down'));
        const file = uploadFile();

        await sut.moveUploadToBackend(asset, file);

        expect(stored.has('upload/user-id/as/se/asset-id.jpg')).toBe(true);
        expect(s3.delete).not.toHaveBeenCalled();
        expect(existsSync(local)).toBe(true);
        expect(file.originalPath).toBe(local);
      });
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

    it('answers an unsatisfiable range with a 416 response that names the object size', async () => {
      useS3();
      s3.getServeStrategy.mockRejectedValue(new RangeNotSatisfiableError('upload/x.mp4', 1234));

      const response = await sut.serveFromBackend(
        'upload/x.mp4',
        'video/mp4',
        CacheControl.PrivateWithCache,
        undefined,
        'inline',
        {
          range: 'bytes=9999-',
          acceptsRanges: true,
        },
      );

      expect(response).toEqual(new ImmichRangeNotSatisfiableResponse({ size: 1234 }));
    });

    it('asks the backend for headers only on a HEAD request, and relays ETag and Last-Modified', async () => {
      useS3();
      const lastModified = new Date('2026-01-01T00:00:00Z');
      s3.getServeStrategy.mockResolvedValue({
        type: 'stream',
        stream: Readable.from([]),
        length: 9,
        etag: '"e"',
        lastModified,
      });

      const cls = ClsServiceManager.getClsService();
      const response = await cls.run(() => {
        cls.set(CLS_REQ, { method: 'HEAD', headers: {} });
        return sut.serveFromBackend('upload/x.mp4', 'video/mp4', CacheControl.PrivateWithCache);
      });

      expect(s3.getServeStrategy).toHaveBeenCalledWith('upload/x.mp4', expect.objectContaining({ head: true }));
      expect(response).toMatchObject({ length: 9, etag: '"e"', lastModified });
    });

    it('refuses a relative path while no bucket is configured instead of serving it from the cwd', async () => {
      await expect(sut.serveFromBackend('upload/x.jpg', 'image/jpeg', CacheControl.PrivateWithCache)).rejects.toThrow(
        'no S3 bucket is configured',
      );
      await expect(sut.deleteFile('upload/x.jpg')).rejects.toThrow('no S3 bucket is configured');
      await expect(sut.copyFile('upload/x.jpg', '/data/x.jpg')).rejects.toThrow('no S3 bucket is configured');
      await expect(sut.exists('upload/x.jpg')).rejects.toThrow('cannot resolve relative key');
      expect(mocks.storage.unlink).not.toHaveBeenCalled();
      expect(mocks.storage.copyFile).not.toHaveBeenCalled();
      expect(mocks.storage.checkFileExists).not.toHaveBeenCalled();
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
