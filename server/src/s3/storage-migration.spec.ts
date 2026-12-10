import { CompiledQuery, Driver, Kysely, PostgresAdapter, PostgresIntrospector, PostgresQueryCompiler } from 'kysely';
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { Readable } from 'node:stream';
import { buffer } from 'node:stream/consumers';
import { StorageFolder } from 'src/enum.js';
import { StorageRepository } from 'src/repositories/storage.repository.js';
import { DiskStorageBackend } from 'src/s3/disk-storage.backend.js';
import { S3StorageBackend } from 'src/s3/s3-storage.backend.js';
import { StorageBackend } from 'src/s3/storage-backend.interface.js';
import {
  KyselyStorageMigrationDatabase,
  MigrationDirection,
  PATH_COLUMNS,
  PathColumn,
  StorageMigration,
  StorageMigrationDatabase,
} from 'src/s3/storage-migration.js';
import { DB } from 'src/schema/index.js';

/** The four path columns as in-memory rows. */
class FakeDatabase implements StorageMigrationDatabase {
  rows: Array<{ table: string; column: string; path: string; isExternal?: boolean }> = [];

  getPaths({ table, column }: PathColumn, direction: MigrationDirection, mediaLocation: string) {
    return Promise.resolve(
      this.rows
        .filter((row) => row.table === table && row.column === column && !row.isExternal)
        .map(({ path }) => path)
        .filter((path) =>
          direction === 'toS3' ? path.startsWith(`${mediaLocation}/`) : path !== '' && !path.startsWith('/'),
        ),
    );
  }

  updatePath({ table, column }: PathColumn, oldPath: string, newPath: string) {
    let count = 0;
    for (const row of this.rows) {
      if (!(row.table === table && row.column === column && row.path === oldPath)) {
        continue;
      }

      row.path = newPath;
      count++;
    }
    return Promise.resolve(count);
  }

  pathsOf(table: string) {
    return this.rows.filter((row) => row.table === table).map(({ path }) => path);
  }
}

/** An in-memory S3 with the calls the migration makes. */
class FakeS3 implements Pick<StorageBackend, 'exists' | 'stat' | 'get' | 'put' | 'delete'> {
  objects = new Map<string, Buffer>();
  exists(key: string) {
    return Promise.resolve(this.objects.has(key));
  }
  stat(key: string) {
    const object = this.objects.get(key);
    return object ? Promise.resolve({ size: object.length }) : Promise.reject(new Error('NotFound'));
  }
  get(key: string) {
    return Promise.resolve({ stream: Readable.from([this.objects.get(key)!]) });
  }
  async put(key: string, source: Readable | Buffer) {
    this.objects.set(key, Buffer.isBuffer(source) ? source : await buffer(source));
  }
  delete(key: string) {
    this.objects.delete(key);
    return Promise.resolve();
  }
}

const logger = { log: () => {}, warn: () => {}, error: () => {} };

const runMigrationSuite = (
  name: string,
  makeS3: () => { s3: StorageBackend; read: (key: string) => Promise<Buffer> },
) =>
  describe(name, () => {
    let mediaLocation: string;
    let database: FakeDatabase;
    let s3: StorageBackend;
    let readS3: (key: string) => Promise<Buffer>;
    let sut: StorageMigration;
    const runId = Math.random().toString(36).slice(2, 10);

    const writeDisk = (relative: string, content: string) => {
      const path = join(mediaLocation, relative);
      mkdirSync(dirname(path), { recursive: true });
      writeFileSync(path, content);
      return path;
    };

    beforeEach(() => {
      mediaLocation = mkdtempSync(join(tmpdir(), 'immich-migrate-'));
      database = new FakeDatabase();
      ({ s3, read: readS3 } = makeS3());
      const disk = new DiskStorageBackend(mediaLocation, new StorageRepository({ setContext: () => {} } as any));
      sut = new StorageMigration(database, disk, s3, mediaLocation, logger);
    });

    afterEach(() => {
      rmSync(mediaLocation, { recursive: true, force: true });
    });

    it('moves only the selected folders to S3 and repoints their rows', async () => {
      const original = writeDisk(`upload/${runId}/ab/cd/asset.jpg`, 'original');
      const sidecar = writeDisk(`library/${runId}/2024/asset.jpg.xmp`, '<xmp/>');
      const thumb = writeDisk(`thumbs/${runId}/ab/cd/asset_preview.jpeg`, 'preview');
      database.rows.push(
        { table: 'asset', column: 'originalPath', path: original },
        { table: 'asset', column: 'originalPath', path: '/mnt/external/photo.jpg', isExternal: true },
        { table: 'asset_file', column: 'path', path: sidecar },
        { table: 'asset_file', column: 'path', path: thumb },
      );

      const folders = new Set([StorageFolder.Upload, StorageFolder.Library]);
      const rows = await sut.plan({ direction: 'toS3', folders });
      expect(rows.map(({ path }) => path).toSorted()).toEqual([original, sidecar].toSorted());

      const summary = await sut.run(rows, { direction: 'toS3', folders, deleteSource: false, concurrency: 2 });

      expect(summary).toMatchObject({ total: 2, migrated: 2, failed: 0 });
      expect(database.pathsOf('asset')).toEqual([`upload/${runId}/ab/cd/asset.jpg`, '/mnt/external/photo.jpg']);
      expect(database.pathsOf('asset_file')).toEqual([`library/${runId}/2024/asset.jpg.xmp`, thumb]);
      const copied = await readS3(`upload/${runId}/ab/cd/asset.jpg`);
      expect(copied.toString()).toBe('original');
      // the source stays without --delete-source
      expect(readFileSync(original, 'utf8')).toBe('original');
    });

    it('deletes the source with --delete-source and is idempotent on a re-run', async () => {
      const original = writeDisk(`upload/${runId}/ef/gh/asset2.jpg`, 'second');
      database.rows.push({ table: 'asset', column: 'originalPath', path: original });
      const folders = new Set([StorageFolder.Upload]);

      const options = { direction: 'toS3' as const, folders, deleteSource: true, concurrency: 1 };
      await sut.run(await sut.plan(options), options);
      expect(() => readFileSync(original)).toThrow();

      // nothing left to plan once every row is a key
      expect(await sut.plan(options)).toEqual([]);
    });

    it('reuses an equal-sized target and refuses a different one', async () => {
      const same = writeDisk(`upload/${runId}/aa/aa/same.jpg`, 'same');
      const differs = writeDisk(`upload/${runId}/bb/bb/differs.jpg`, 'local');
      await s3.put(`upload/${runId}/aa/aa/same.jpg`, Buffer.from('same'));
      await s3.put(`upload/${runId}/bb/bb/differs.jpg`, Buffer.from('another file'));
      database.rows.push(
        { table: 'asset', column: 'originalPath', path: same },
        { table: 'asset', column: 'originalPath', path: differs },
      );
      const options = {
        direction: 'toS3' as const,
        folders: new Set([StorageFolder.Upload]),
        deleteSource: true,
        concurrency: 1,
      };

      const summary = await sut.run(await sut.plan(options), options);

      expect(summary).toMatchObject({ reused: 1, failed: 1 });
      expect(database.pathsOf('asset')).toEqual([`upload/${runId}/aa/aa/same.jpg`, differs]);
      expect(readFileSync(differs, 'utf8')).toBe('local');
    });

    it('skips a row whose file is gone', async () => {
      database.rows.push({ table: 'user', column: 'profileImagePath', path: join(mediaLocation, 'profile/u/x.jpg') });
      const options = {
        direction: 'toS3' as const,
        folders: new Set([StorageFolder.Profile]),
        deleteSource: false,
        concurrency: 1,
      };

      expect(await sut.run(await sut.plan(options), options)).toMatchObject({ skipped: 1, migrated: 0 });
      expect(database.pathsOf('user')).toEqual([join(mediaLocation, 'profile/u/x.jpg')]);
    });

    it('moves S3 keys back to the media location (the rollback)', async () => {
      const key = `upload/${runId}/cc/cc/back.jpg`;
      await s3.put(key, Buffer.from('back'));
      database.rows.push({ table: 'asset', column: 'originalPath', path: key });
      const options = {
        direction: 'toDisk' as const,
        folders: new Set([StorageFolder.Upload]),
        deleteSource: true,
        concurrency: 1,
      };

      expect(await sut.run(await sut.plan(options), options)).toMatchObject({ migrated: 1 });
      expect(database.pathsOf('asset')).toEqual([join(mediaLocation, key)]);
      expect(readFileSync(join(mediaLocation, key), 'utf8')).toBe('back');
      expect(await s3.exists(key)).toBe(false);
    });
  });

describe('StorageMigration', () => {
  it('covers the same path columns as upstream change-media-location', () => {
    expect(PATH_COLUMNS.map(({ table, column }) => `${table}.${column}`)).toEqual([
      'asset.originalPath',
      'asset_file.path',
      'person.thumbnailPath',
      'user.profileImagePath',
    ]);
  });

  it('classifies paths by storage folder', () => {
    const sut = new StorageMigration(new FakeDatabase(), {} as any, {} as any, '/data', logger);
    expect(sut.folderOf('/data/upload/u/x.jpg')).toBe(StorageFolder.Upload);
    expect(sut.folderOf('encoded-video/u/x-MP.mp4')).toBe(StorageFolder.EncodedVideo);
    expect(sut.folderOf('/mnt/external/x.jpg')).toBeNull();
    expect(sut.targetPath('/data/library/admin/x.jpg', 'toS3')).toBe('library/admin/x.jpg');
    expect(sut.targetPath('library/admin/x.jpg', 'toDisk')).toBe('/data/library/admin/x.jpg');
  });
});

runMigrationSuite('StorageMigration (in-memory S3)', () => {
  const s3 = new FakeS3();
  return { s3: s3 as unknown as StorageBackend, read: (key) => Promise.resolve(s3.objects.get(key)!) };
});

const endpoint = process.env.IMMICH_TEST_S3_ENDPOINT;
describe.skipIf(!endpoint)('against a real S3 endpoint', () => {
  runMigrationSuite('StorageMigration (Garage)', () => {
    const s3 = new S3StorageBackend({
      endpoint,
      bucket: process.env.IMMICH_TEST_S3_BUCKET || 'immich-test',
      region: process.env.IMMICH_TEST_S3_REGION || 'garage',
      accessKeyId: process.env.IMMICH_TEST_S3_ACCESS_KEY_ID,
      secretAccessKey: process.env.IMMICH_TEST_S3_SECRET_ACCESS_KEY,
      presignedUrlExpiry: 60,
      serveMode: 'proxy',
    });
    return { s3, read: (key) => s3.readAll(key) };
  });
});

const capture = () => {
  const queries: Array<{ sql: string; parameters: readonly unknown[] }> = [];
  const db = new Kysely<DB>({
    dialect: {
      createAdapter: () => new PostgresAdapter(),
      createDriver: () =>
        ({
          init: () => Promise.resolve(),
          acquireConnection: () =>
            Promise.resolve({
              executeQuery: (query: CompiledQuery) => {
                queries.push({ sql: query.sql, parameters: query.parameters });
                return Promise.resolve({ rows: [{ path: 'x' }], numAffectedRows: 1n });
              },
              streamQuery: () => {
                throw new Error('not used');
              },
            }),
          beginTransaction: () => Promise.resolve(),
          commitTransaction: () => Promise.resolve(),
          rollbackTransaction: () => Promise.resolve(),
          releaseConnection: () => Promise.resolve(),
          destroy: () => Promise.resolve(),
        }) as Driver,
      createIntrospector: (db) => new PostgresIntrospector(db),
      createQueryCompiler: () => new PostgresQueryCompiler(),
    },
  });
  return { sut: new KyselyStorageMigrationDatabase(db), queries };
};

describe(KyselyStorageMigrationDatabase.name, () => {
  it('selects disk paths under the media location, excluding external assets', async () => {
    const { sut, queries } = capture();

    await expect(sut.getPaths(PATH_COLUMNS[0], 'toS3', '/data_%')).resolves.toEqual(['x']);

    expect(queries[0].sql.replaceAll(/\s+/g, ' ').trim()).toBe(
      'SELECT DISTINCT "originalPath" AS "path" FROM "asset" WHERE "originalPath" LIKE $1 AND "isExternal" = false',
    );
    expect(queries[0].parameters).toEqual([String.raw`/data\_\%/%`]);
  });

  it('selects keys for the way back', async () => {
    const { sut, queries } = capture();

    await sut.getPaths(PATH_COLUMNS[3], 'toDisk', '/data');

    expect(queries[0].sql.replaceAll(/\s+/g, ' ').trim()).toBe(
      `SELECT DISTINCT "profileImagePath" AS "path" FROM "user" WHERE "profileImagePath" <> '' AND "profileImagePath" NOT LIKE '/%'`,
    );
  });

  it('updates a path only where it still holds the old value', async () => {
    const { sut, queries } = capture();

    await expect(sut.updatePath(PATH_COLUMNS[1], '/data/thumbs/a.jpg', 'thumbs/a.jpg')).resolves.toBe(1);

    expect(queries[0].sql.replaceAll(/\s+/g, ' ').trim()).toBe('UPDATE "asset_file" SET "path" = $1 WHERE "path" = $2');
    expect(queries[0].parameters).toEqual(['thumbs/a.jpg', '/data/thumbs/a.jpg']);
  });
});
