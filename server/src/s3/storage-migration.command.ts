// Fork-only (dubnubdubnub/immich s3): `immich-admin migrate-storage`, see FORK.md and src/s3/storage-migration.ts.
import { Kysely } from 'kysely';
import { Command, CommandRunner, Option } from 'nest-commander';
import { InjectKysely } from 'nestjs-kysely';
import { existsSync } from 'node:fs';
import { StorageFolder } from 'src/enum.js';
import { ConfigRepository } from 'src/repositories/config.repository.js';
import { LoggingRepository } from 'src/repositories/logging.repository.js';
import { StorageRepository } from 'src/repositories/storage.repository.js';
import { initStorageBackends } from 'src/s3/init.js';
import { S3_CAPABLE_FOLDERS } from 'src/s3/s3.config.js';
import { storageBackends } from 'src/s3/storage-backends.js';
import { KyselyStorageMigrationDatabase, MigrationDirection, StorageMigration } from 'src/s3/storage-migration.js';
import { DB } from 'src/schema/index.js';
import { detectMediaLocation } from 'src/utils/storage.js';

type Options = {
  to?: string;
  folders?: string;
  write?: boolean;
  deleteSource?: boolean;
  concurrency?: number;
};

@Command({
  name: 'migrate-storage',
  description:
    'Copy files between the media location and S3 and repoint the database (dry run unless --write). Stop the server first.',
})
export class MigrateStorageCommand extends CommandRunner {
  constructor(
    @InjectKysely() private db: Kysely<DB>,
    private configRepository: ConfigRepository,
    private storageRepository: StorageRepository,
    private logger: LoggingRepository,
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
      await this.migrate(options);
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
    const mediaLocation = detectMediaLocation(env.mediaLocation, existsSync);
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
