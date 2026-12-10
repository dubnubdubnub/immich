import { EnvSchema } from 'src/dtos/env.dto.js';
import { StorageFolder } from 'src/enum.js';
import { S3StorageBackend } from 'src/s3/s3-storage.backend.js';
import { getS3StorageEnv } from 'src/s3/s3.config.js';
import { isS3Key, storageBackends } from 'src/s3/storage-backends.js';

const parse = (env: Record<string, string>) => getS3StorageEnv(EnvSchema.parse(env));

describe('S3 storage env', () => {
  it('defaults to disk with nothing written to S3', () => {
    expect(parse({})).toEqual({
      backend: 'disk',
      s3Folders: [],
      s3: expect.objectContaining({ bucket: '', region: 'us-east-1', serveMode: 'proxy', presignedUrlExpiry: 3600 }),
    });
  });

  it('writes every S3-capable folder by default when the backend is s3 (all-on-S3)', () => {
    expect(parse({ IMMICH_STORAGE_BACKEND: 's3', IMMICH_S3_BUCKET: 'b' }).s3Folders.toSorted()).toEqual(
      [
        StorageFolder.EncodedVideo,
        StorageFolder.Library,
        StorageFolder.Profile,
        StorageFolder.Thumbnails,
        StorageFolder.Upload,
      ].toSorted(),
    );
  });

  it('keeps generated files on disk with IMMICH_S3_FOLDERS=upload,library', () => {
    const env = parse({
      IMMICH_STORAGE_BACKEND: 's3',
      IMMICH_S3_FOLDERS: 'upload, library',
      IMMICH_S3_BUCKET: 'immich',
      IMMICH_S3_ENDPOINT: 'https://garage.storage.svc:3900',
      IMMICH_S3_REGION: 'garage',
      IMMICH_S3_SERVE_MODE: 'proxy',
    });
    expect(env.s3Folders.toSorted()).toEqual([StorageFolder.Library, StorageFolder.Upload]);
    expect(env.s3).toMatchObject({ endpoint: 'https://garage.storage.svc:3900', region: 'garage', serveMode: 'proxy' });
  });

  it('treats upload and library as one kind', () => {
    expect(parse({ IMMICH_STORAGE_BACKEND: 's3', IMMICH_S3_FOLDERS: 'upload' }).s3Folders.toSorted()).toEqual([
      StorageFolder.Library,
      StorageFolder.Upload,
    ]);
  });

  it('rejects database backups and unknown folders', () => {
    expect(() => parse({ IMMICH_STORAGE_BACKEND: 's3', IMMICH_S3_FOLDERS: 'upload,backups' })).toThrow(
      /IMMICH_S3_FOLDERS: 'backups'/,
    );
    expect(() => parse({ IMMICH_STORAGE_BACKEND: 's3', IMMICH_S3_FOLDERS: 'originals' })).toThrow(/originals/);
  });

  it('refuses IMMICH_S3_FOLDERS without the s3 backend', () => {
    expect(() => parse({ IMMICH_S3_FOLDERS: 'upload' })).toThrow(/IMMICH_STORAGE_BACKEND is not s3/);
  });

  it('rejects an unknown serve mode', () => {
    expect(() => parse({ IMMICH_S3_SERVE_MODE: 'direct' })).toThrow();
  });
});

describe('storageBackends', () => {
  const s3 = {} as S3StorageBackend;
  const disk = { disk: true } as any;

  beforeEach(() => {
    storageBackends.diskBackend = disk;
  });

  afterEach(() => {
    storageBackends.s3Backend = undefined;
    storageBackends.s3Folders = new Set();
  });

  it('writes a folder to S3 only when S3 is configured and the folder is selected', () => {
    storageBackends.s3Folders = new Set([StorageFolder.Upload]);
    expect(storageBackends.getWriteBackend(StorageFolder.Upload)).toBe(disk);

    storageBackends.s3Backend = s3;
    expect(storageBackends.getWriteBackend(StorageFolder.Upload)).toBe(s3);
    expect(storageBackends.getWriteBackend(StorageFolder.Thumbnails)).toBe(disk);
  });

  it('reads by path shape, whatever the write folders are', () => {
    storageBackends.s3Backend = s3;
    expect(storageBackends.backendFor('/data/thumbs/x.jpg')).toBe(disk);
    expect(storageBackends.backendFor('thumbs/x.jpg')).toBe(s3);
    expect(isS3Key('thumbs/x.jpg')).toBe(true);
    expect(isS3Key('/data/thumbs/x.jpg')).toBe(false);
    expect(isS3Key('')).toBe(false);
  });

  it('never treats a path as an S3 key without S3', () => {
    expect(isS3Key('upload/x.jpg')).toBe(false);
  });
});
