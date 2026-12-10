// Fork-only (dubnubdubnub/immich s3): moves an existing library between the disk and S3, folder by folder. The
// per-file steps (skip a missing source, reuse an equal-sized target, refuse a different one, optimistic path update,
// optional source delete) follow open-noodle/gallery (AGPL-3.0) server/src/services/storage-migration.service.ts
// @ fe9175dd7; Gallery's job queue, admin API and storage_migration_log table are replaced by a one-shot
// immich-admin command, so this needs no schema change. Running it the other way (`--to disk`) is the rollback.
import { Kysely, sql } from 'kysely';
import { join } from 'node:path';
import { StorageFolder } from 'src/enum.js';
import { isDiskPath } from 'src/s3/disk-storage.backend.js';
import { toS3Key } from 'src/s3/s3-key.js';
import { StorageBackend } from 'src/s3/storage-backend.interface.js';
import { DB } from 'src/schema/index.js';

export type MigrationDirection = 'toS3' | 'toDisk';

/** The four columns that hold file paths, the same set upstream's change-media-location rewrites. */
export const PATH_COLUMNS = [
  { table: 'asset', column: 'originalPath' },
  { table: 'asset_file', column: 'path' },
  { table: 'person', column: 'thumbnailPath' },
  { table: 'user', column: 'profileImagePath' },
] as const;

export type PathColumn = (typeof PATH_COLUMNS)[number];
export type PathRow = PathColumn & { path: string };
export type MigrationResult = 'migrated' | 'reused' | 'skipped' | 'failed';

export type MigrationOptions = {
  direction: MigrationDirection;
  folders: ReadonlySet<StorageFolder>;
  deleteSource: boolean;
  concurrency: number;
};

export type MigrationSummary = Record<MigrationResult, number> & { total: number };

type Logger = { log: (message: string) => void; warn: (message: string) => void; error: (message: string) => void };

export interface StorageMigrationDatabase {
  /** Every stored path of `column` that is a candidate for `direction` (disk paths for toS3, keys for toDisk). */
  getPaths(column: PathColumn, direction: MigrationDirection, mediaLocation: string): Promise<string[]>;
  /** Points every row at `oldPath` to `newPath`; returns how many rows changed (0 when the path moved meanwhile). */
  updatePath(column: PathColumn, oldPath: string, newPath: string): Promise<number>;
}

export class KyselyStorageMigrationDatabase implements StorageMigrationDatabase {
  constructor(private db: Kysely<DB>) {}

  async getPaths({ table, column }: PathColumn, direction: MigrationDirection, mediaLocation: string) {
    const ref = sql.ref(column);
    // external library files live outside the media location and are never moved
    const notExternal = table === 'asset' ? sql`AND "isExternal" = false` : sql``;
    const where =
      direction === 'toS3'
        ? sql`${ref} LIKE ${`${mediaLocation.replaceAll(/[\\%_]/g, String.raw`\$&`)}/%`}`
        : sql`${ref} <> '' AND ${ref} NOT LIKE '/%'`;
    const { rows } = await sql<{ path: string }>`
      SELECT DISTINCT ${ref} AS "path" FROM ${sql.table(table)} WHERE ${where} ${notExternal}
    `.execute(this.db);
    return rows.map(({ path }) => path);
  }

  async updatePath({ table, column }: PathColumn, oldPath: string, newPath: string) {
    const result = await sql`
      UPDATE ${sql.table(table)} SET ${sql.ref(column)} = ${newPath} WHERE ${sql.ref(column)} = ${oldPath}
    `.execute(this.db);
    return Number(result.numAffectedRows ?? 0);
  }
}

export class StorageMigration {
  constructor(
    private database: StorageMigrationDatabase,
    private disk: StorageBackend,
    private s3: StorageBackend,
    private mediaLocation: string,
    private logger: Logger,
  ) {}

  /** The storage folder a stored path belongs to: the first segment of its key, or null outside the media location. */
  folderOf(path: string): StorageFolder | null {
    const key = toS3Key(path, this.mediaLocation);
    if (key === null) {
      return null;
    }
    const folder = key.split('/', 1)[0];
    return (Object.values(StorageFolder) as string[]).includes(folder) ? (folder as StorageFolder) : null;
  }

  targetPath(path: string, direction: MigrationDirection): string {
    if (direction === 'toS3') {
      const key = toS3Key(path, this.mediaLocation);
      if (key === null) {
        throw new Error(`${path} is outside the media location ${this.mediaLocation}`);
      }
      return key;
    }
    return join(this.mediaLocation, path);
  }

  /** Every path to move, grouped by column, for the selected folders. */
  async plan(options: Pick<MigrationOptions, 'direction' | 'folders'>): Promise<PathRow[]> {
    const rows: PathRow[] = [];
    for (const column of PATH_COLUMNS) {
      for (const path of await this.database.getPaths(column, options.direction, this.mediaLocation)) {
        if (options.direction === 'toS3' && !isDiskPath(path)) {
          continue;
        }
        const folder = this.folderOf(path);
        if (folder && options.folders.has(folder)) {
          rows.push({ ...column, path });
        }
      }
    }
    return rows;
  }

  async run(rows: PathRow[], options: MigrationOptions): Promise<MigrationSummary> {
    const summary: MigrationSummary = { total: rows.length, migrated: 0, reused: 0, skipped: 0, failed: 0 };
    let next = 0;
    const worker = async () => {
      while (next < rows.length) {
        const row = rows[next++];
        const result = await this.migrateOne(row, options);
        summary[result]++;
        const done = summary.migrated + summary.reused + summary.skipped + summary.failed;
        if (done % 100 === 0 || done === rows.length) {
          this.logger.log(`Progress ${done}/${rows.length} (failed: ${summary.failed})`);
        }
      }
    };
    await Promise.all(Array.from({ length: Math.max(1, options.concurrency) }, () => worker()));
    return summary;
  }

  async migrateOne(row: PathRow, { direction, deleteSource }: MigrationOptions): Promise<MigrationResult> {
    const source = direction === 'toS3' ? this.disk : this.s3;
    const target = direction === 'toS3' ? this.s3 : this.disk;
    const sourcePath = row.path;

    try {
      const targetPath = this.targetPath(sourcePath, direction);

      if (!(await source.exists(sourcePath))) {
        this.logger.warn(`Source file not found, skipping: ${sourcePath}`);
        return 'skipped';
      }

      const { size: sourceSize } = await source.stat(sourcePath);
      let result: MigrationResult = 'migrated';
      if (await target.exists(targetPath)) {
        // Usually this file's own copy from an interrupted run. Adopting a different file would point this row at
        // it and, with --delete-source, delete the only copy; overwriting it could destroy another row's file.
        const { size: targetSize } = await target.stat(targetPath);
        if (targetSize !== sourceSize) {
          this.logger.error(
            `Target already exists with a different size, not migrating: ${sourcePath} (${sourceSize} bytes) -> ${targetPath} (${targetSize} bytes)`,
          );
          return 'failed';
        }
        result = 'reused';
      } else {
        const { stream } = await source.get(sourcePath);
        await target.put(targetPath, stream);
        const { size: copiedSize } = await target.stat(targetPath);
        if (copiedSize !== sourceSize) {
          await target.delete(targetPath).catch(() => {});
          this.logger.error(`Copy size mismatch for ${sourcePath}: ${copiedSize} !== ${sourceSize}`);
          return 'failed';
        }
      }

      const updated = await this.database.updatePath(row, sourcePath, targetPath);
      if (updated === 0) {
        // the row moved on (deleted, regenerated or templated) while this ran: the copy belongs to nothing
        if (result === 'migrated') {
          await target.delete(targetPath).catch(() => {});
        }
        this.logger.warn(`Path changed while migrating, left as is: ${row.table}.${row.column} ${sourcePath}`);
        return 'skipped';
      }

      if (deleteSource) {
        try {
          await source.delete(sourcePath);
        } catch (error: any) {
          this.logger.warn(`Failed to delete source file after migration: ${sourcePath}: ${error.message}`);
        }
      }

      return result;
    } catch (error: any) {
      this.logger.error(`Failed to migrate ${sourcePath}: ${error.message}`);
      return 'failed';
    }
  }
}
