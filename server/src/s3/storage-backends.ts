// Ported from open-noodle/gallery (AGPL-3.0), server/src/gallery/utils/storage-backends.ts @ fe9175dd7,
// extended with per-folder write backend selection (IMMICH_S3_FOLDERS). See FORK.md.
import { StorageFolder } from 'src/enum.js';
import { isDiskPath, type DiskStorageBackend } from 'src/s3/disk-storage.backend.js';
import type { S3StorageBackend } from 'src/s3/s3-storage.backend.js';
import { S3_CAPABLE_FOLDERS } from 'src/s3/s3.config.js';
import type { StorageBackend } from 'src/s3/storage-backend.interface.js';

/**
The process's storage backends, set once by StorageService.onBootstrap (or the storage migration command). A leaf
module: it imports no service, core or repository, so StorageCore's move hook and other low-level code can resolve a
backend without importing StorageService, which extends BaseService and so imports nearly everything.

Reads never consult `s3Folders`: a stored path decides its own backend (absolute = disk file, relative = S3 key), so
disk and S3 files coexist and a library can be migrated folder by folder. Only *new* files consult `s3Folders`.
*/
export const storageBackends: {
  diskBackend: DiskStorageBackend;
  s3Backend: S3StorageBackend | undefined;
  /** The storage folders whose new files are written to S3. Empty unless IMMICH_STORAGE_BACKEND=s3. */
  s3Folders: ReadonlySet<StorageFolder>;
  isS3Folder(folder: StorageFolder): boolean;
  getWriteBackend(folder: StorageFolder): StorageBackend;
  backendFor(key: string, absoluteDisk?: StorageBackend): StorageBackend;
} = {
  diskBackend: undefined as unknown as DiskStorageBackend,
  s3Backend: undefined,
  s3Folders: new Set(),

  isS3Folder(folder: StorageFolder): boolean {
    return !!storageBackends.s3Backend && storageBackends.s3Folders.has(folder);
  },

  getWriteBackend(folder: StorageFolder): StorageBackend {
    if (storageBackends.isS3Folder(folder)) {
      return storageBackends.s3Backend!;
    }
    return storageBackends.diskBackend;
  },

  // disk path: disk file (through `absoluteDisk`); relative key: S3, or the media location when S3 is off
  backendFor(key: string, absoluteDisk: StorageBackend = storageBackends.diskBackend): StorageBackend {
    if (isDiskPath(key)) {
      return absoluteDisk;
    }
    return storageBackends.s3Backend ?? storageBackends.diskBackend;
  },
};

/** Whether `path` names an S3 object: a relative key while S3 is configured. Anything else is upstream's disk path. */
export const isS3Key = (path: string) => !!path && !isDiskPath(path) && !!storageBackends.s3Backend;

/**
Throws for an S3 key (a relative `<storage folder>/…` path) while no bucket is configured: a key nothing can read
(IMMICH_S3_BUCKET was removed with keys still in the database), which upstream's disk code would otherwise resolve
against the working directory. Other paths are passed on as upstream would.
*/
export const assertResolvablePath = (path: string) => {
  if (
    path &&
    !isDiskPath(path) &&
    !storageBackends.s3Backend &&
    (S3_CAPABLE_FOLDERS as readonly string[]).includes(path.split('/', 1)[0])
  ) {
    throw new Error(`${path} is an S3 key, but no S3 bucket is configured (IMMICH_S3_BUCKET)`);
  }
};
