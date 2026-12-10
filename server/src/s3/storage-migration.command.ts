// Fork-only (dubnubdubnub/immich s3): `immich-admin migrate-storage`, see FORK.md and src/s3/storage-migration.ts.
import { Kysely, sql } from 'kysely';
import { Command, CommandRunner, Option } from 'nest-commander';
import { InjectKysely } from 'nestjs-kysely';
import { existsSync } from 'node:fs';
import { DatabaseLock, StorageFolder, SystemMetadataKey } from 'src/enum.js';
import { ConfigRepository } from 'src/repositories/config.repository.js';
import { LoggingRepository } from 'src/repositories/logging.repository.js';
import { StorageRepository } from 'src/repositories/storage.repository.js';
import { SystemMetadataRepository } from 'src/repositories/system-metadata.repository.js';
import { initStorageBackends } from 'src/s3/init.js';
import { S3StorageEnv, S3_CAPABLE_FOLDERS } from 'src/s3/s3.config.js';
import { storageBackends } from 'src/s3/storage-backends.js';
import {
  KyselyStorageMigrationDatabase,
  MigrationDirection,
  StorageMigration,
  normalizeMediaLocation,
} from 'src/s3/storage-migration.js';
import { DB } from 'src/schema/index.js';
import { detectMediaLocation } from 'src/utils/storage.js';

type Options = {
  to?: string;
  folders?: string;
  write?: boolean;
  deleteSource?: boolean;
  concurrency?: number;
  force?: boolean;
};

const banner = (lines: string[]) => ['', '!'.repeat(100), ...lines.map((line) => `!! ${line}`), '!'.repeat(100), ''];

/**
Warnings for a rollback (`--to disk`) while new files of the folders being moved back are still configured to be
written to S3: they would keep landing in the bucket, leaving the library split.
*/
export const getRollbackWarnings = (
  direction: MigrationDirection,
  env: Pick<S3StorageEnv, 'backend' | 's3Folders'>,
  folders: ReadonlySet<StorageFolder>,
): string[] => {
  if (direction !== 'toDisk' || env.backend !== 's3') {
    return [];
  }
  const stillS3 = env.s3Folders.filter((folder) => folders.has(folder));
  if (stillS3.length === 0) {
    return [];
  }
  return banner([
    `IMMICH_STORAGE_BACKEND=s3 still writes new files of ${stillS3.join(', ')} to S3.`,
    'Files moved back to disk now stay there, but every new upload/thumbnail of those folders will go to S3 again.',
    'For a rollback, set IMMICH_STORAGE_BACKEND=disk (keep IMMICH_S3_BUCKET so leftover keys stay readable) before',
    'starting the server again, and re-run this command afterwards to move what was written meanwhile.',
  ]);
};

/**
Refuses a writing run unless Immich is quiescent: in maintenance mode, where no API or job worker runs (and a server
that starts meanwhile boots into maintenance mode too). `--force` skips the check for an operator who has stopped
every server process some other way, with a loud warning.
*/
export const assertQuiescent = async (
  systemMetadataRepository: Pick<SystemMetadataRepository, 'get'>,
  force: boolean,
  warn: (message: string) => void,
) => {
  const state = await systemMetadataRepository.get(SystemMetadataKey.MaintenanceMode);
  if (state?.isMaintenanceMode) {
    return;
  }
  if (force) {
    for (const line of banner([
      '--force: Immich is NOT in maintenance mode. Migrating while a server runs can lose uploads, edits and',
      'generated files written during the run. Continue only if every server and microservices process is stopped.',
    ])) {
      warn(line);
    }
    return;
  }
  throw new Error(
    'Immich is not in maintenance mode. Stop the server (scale it to 0) and run `immich-admin enable-maintenance-mode` ' +
      'before migrating with --write, then `immich-admin disable-maintenance-mode` afterwards (see FORK.md). ' +
      '--force skips this check.',
  );
};

@Command({
  name: 'migrate-storage',
  description:
    'Copy files between the media location and S3 and repoint the database (dry run unless --write). --write needs maintenance mode.',
})
export class MigrateStorageCommand extends CommandRunner {
  constructor(
    @InjectKysely() private db: Kysely<DB>,
    private configRepository: ConfigRepository,
    private storageRepository: StorageRepository,
    private logger: LoggingRepository,
    private systemMetadataRepository: SystemMetadataRepository,
  ) {
    super();
    this.logger.setContext(MigrateStorageCommand.name);
  }

  @Option({ flags: '--to <target>', description: 's3 or disk', required: true })
  parseTo(value: string) {
    return value;
  }

  @Option({
    flags: '--folders <list>',
    description: `comma-separated storage folders (${Object.values(StorageFolder).join(', ')}); default: IMMICH_S3_FOLDERS for s3, all for disk`,
  })
  parseFolders(value: string) {
    return value;
  }

  @Option({ flags: '--write', description: 'perform the migration (default is a dry run that only counts)' })
  parseWrite() {
    return true;
  }

  @Option({ flags: '--delete-source', description: 'delete each source file once its row points at the copy' })
  parseDeleteSource() {
    return true;
  }

  @Option({
    flags: '--force',
    description: 'with --write: run even though Immich is not in maintenance mode (only with every server stopped)',
  })
  parseForce() {
    return true;
  }

  @Option({ flags: '--concurrency <n>', description: 'files copied in parallel (default 4)' })
  parseConcurrency(value: string) {
    const concurrency = Number(value);
    if (!Number.isSafeInteger(concurrency) || concurrency < 1) {
      throw new Error(`--concurrency must be a positive integer, got ${value}`);
    }
    return concurrency;
  }

  async run(_params: string[], options: Options): Promise<void> {
    try {
      if (options.write) {
        await assertQuiescent(this.systemMetadataRepository, !!options.force, (line) => console.warn(line));
        await this.withMaintenanceLock(() => this.migrate(options));
      } else {
        await this.migrate(options);
      }
    } catch (error: any) {
      console.error(`migrate-storage failed: ${error.message}`);
      process.exitCode = 1;
    }
  }

  private async migrate(options: Options) {
    if (options.to !== 's3' && options.to !== 'disk') {
      throw new Error(`--to must be s3 or disk, got ${options.to}`);
    }
    const direction: MigrationDirection = options.to === 's3' ? 'toS3' : 'toDisk';
    const env = this.configRepository.getEnv().storage;
    const mediaLocation = normalizeMediaLocation(detectMediaLocation(env.mediaLocation, existsSync));
    initStorageBackends(env, mediaLocation, this.storageRepository, this.logger);

    const s3 = storageBackends.s3Backend;
    if (!s3) {
      throw new Error('IMMICH_S3_BUCKET is not configured');
    }
    if (direction === 'toS3' && env.backend !== 's3') {
      throw new Error('Set IMMICH_STORAGE_BACKEND=s3 (and IMMICH_S3_FOLDERS) before migrating to S3');
    }

    const folders = this.parseFolderList(options.folders, direction, env.s3Folders);
    if (direction === 'toS3') {
      const notWritten = [...folders].filter((folder) => !env.s3Folders.includes(folder));
      if (notWritten.length > 0) {
        // new files of these folders would keep landing on disk, leaving the library split
        throw new Error(`Folders not in IMMICH_S3_FOLDERS cannot be migrated to S3: ${notWritten.join(', ')}`);
      }
    }
    const rollbackWarnings = getRollbackWarnings(direction, env, folders);
    for (const line of rollbackWarnings) {
      console.warn(line);
    }
    // fail before planning when the bucket cannot be reached
    await s3.exists('__immich_connection_test__');

    const migration = new StorageMigration(
      new KyselyStorageMigrationDatabase(this.db),
      storageBackends.diskBackend,
      s3,
      mediaLocation,
      this.logger,
    );
    const rows = await migration.plan({ direction, folders });
    const byColumn = new Map<string, number>();
    for (const row of rows) {
      const name = `${row.table}.${row.column}`;
      byColumn.set(name, (byColumn.get(name) ?? 0) + 1);
    }

    console.log(`Media location: ${mediaLocation}`);
    console.log(`Direction: ${direction}, folders: ${[...folders].join(', ')}`);
    console.log(`Files to migrate: ${rows.length}`);
    for (const [name, count] of byColumn) {
      console.log(`  ${name}: ${count}`);
    }
    for (const row of rows.slice(0, 5)) {
      console.log(`  e.g. ${row.path} -> ${migration.targetPath(row.path, direction)}`);
    }

    if (!options.write) {
      console.log('\nDry run: nothing was copied. Re-run with --write to migrate.');
      return;
    }

    const summary = await migration.run(rows, {
      direction,
      folders,
      deleteSource: !!options.deleteSource,
      concurrency: options.concurrency ?? 4,
    });
    console.log(
      `\nDone: ${summary.migrated} copied, ${summary.reused} already present, ${summary.skipped} skipped, ${summary.failed} failed (of ${summary.total})`,
    );
    if (summary.failed > 0) {
      process.exitCode = 1;
    }
    for (const line of rollbackWarnings) {
      console.warn(line);
    }
  }

  /**
  Holds upstream's maintenance-operation advisory lock for the run, on a connection of its own: a server that starts
  meanwhile (outside maintenance mode) waits for it in Workers.waitForFreeLock, and a maintenance restore or rollback
  cannot run at the same time.
  */
  private async withMaintenanceLock(run: () => Promise<void>) {
    await this.db.connection().execute(async (connection) => {
      const lock = DatabaseLock.MaintenanceOperation;
      const { rows } = await sql<{ locked: boolean }>`SELECT pg_try_advisory_lock(${lock}) AS "locked"`.execute(
        connection,
      );
      if (!rows[0]?.locked) {
        throw new Error(
          'Another maintenance operation (or a starting server) holds the maintenance lock; try again later',
        );
      }
      try {
        await run();
      } finally {
        await sql`SELECT pg_advisory_unlock(${lock})`.execute(connection);
      }
    });
  }

  private parseFolderList(
    value: string | undefined,
    direction: MigrationDirection,
    s3Folders: StorageFolder[],
  ): Set<StorageFolder> {
    if (!value) {
      return new Set(direction === 'toS3' ? s3Folders : S3_CAPABLE_FOLDERS);
    }
    const folders = value
      .split(',')
      .map((folder) => folder.trim())
      .filter(Boolean);
    for (const folder of folders) {
      if (!(S3_CAPABLE_FOLDERS as readonly string[]).includes(folder)) {
        throw new Error(`Unknown or unsupported folder '${folder}' (expected ${S3_CAPABLE_FOLDERS.join(', ')})`);
      }
    }
    const result = new Set(folders as StorageFolder[]);
    // originals and their sidecars move between upload/ and library/ with the storage template
    if (result.has(StorageFolder.Upload) || result.has(StorageFolder.Library)) {
      result.add(StorageFolder.Upload);
      result.add(StorageFolder.Library);
    }
    return result;
  }
}
