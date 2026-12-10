// Ported from open-noodle/gallery (AGPL-3.0), server/src/gallery/utils/storage-keys.ts @ fe9175dd7.
import { join } from 'node:path';
import {
  ImagePathOptions,
  PersonThumbnailPathEntity,
  StorageCore,
  ThumbnailPathEntity,
} from 'src/cores/storage.core.js';
import { StorageFolder } from 'src/enum.js';
import { isDiskPath } from 'src/s3/disk-storage.backend.js';
import { storageBackends } from 'src/s3/storage-backends.js';

// Relative key builders (for S3 / backend-agnostic paths)

export function getRelativeNestedPath(folder: StorageFolder, ownerId: string, filename: string): string {
  return join(folder, ownerId, filename.slice(0, 2), filename.slice(2, 4), filename);
}

export function getRelativeImagePath(
  asset: ThumbnailPathEntity,
  { fileType, format, isEdited }: ImagePathOptions,
): string {
  const filename = `${asset.id}_${fileType}${isEdited ? '_edited' : ''}.${format}`;
  return getRelativeNestedPath(StorageFolder.Thumbnails, asset.ownerId, filename);
}

export function getRelativeEncodedVideoPath(asset: ThumbnailPathEntity): string {
  return getRelativeNestedPath(StorageFolder.EncodedVideo, asset.ownerId, `${asset.id}.mp4`);
}

export function getRelativePersonThumbnailPath(person: PersonThumbnailPathEntity): string {
  return getRelativeNestedPath(StorageFolder.Thumbnails, person.ownerId, `${person.personGroupId}.jpeg`);
}

export function getRelativeProfileImagePath(userId: string, filename: string): string {
  return getRelativeNestedPath(StorageFolder.Profile, userId, filename);
}

/**
Where an extracted motion video goes: upstream's disk path, unless the still is an S3 key and encoded videos are
written to S3 (IMMICH_S3_FOLDERS), in which case a relative key.
*/
export function getMotionVideoPath(
  asset: ThumbnailPathEntity & { originalPath: string },
  motionAssetId: string,
): string {
  return isDiskPath(asset.originalPath) || !storageBackends.isS3Folder(StorageFolder.EncodedVideo)
    ? StorageCore.getAndroidMotionPath(asset, motionAssetId)
    : getRelativeNestedPath(StorageFolder.EncodedVideo, asset.ownerId, `${motionAssetId}-MP.mp4`);
}

/**
The S3 side of upstream's user deletion (UserService.handleUserDelete): the same per-user folders, as key prefixes.
A storage template's library/<label>/ prefix is the user's own, as upstream's disk folder is. Failures are logged, as
a disk unlink failure would not stop the deletion either.
*/
export async function deleteUserS3Prefixes(
  user: { id: string; storageLabel: string | null },
  logger: { log: (message: string) => void; warn: (message: string, error?: unknown) => void },
): Promise<void> {
  const s3 = storageBackends.s3Backend;
  if (!s3) {
    return;
  }

  const prefixes = [
    `${join(StorageFolder.Library, user.storageLabel || user.id)}/`,
    ...[StorageFolder.Upload, StorageFolder.Profile, StorageFolder.Thumbnails, StorageFolder.EncodedVideo].map(
      (folder) => `${join(folder, user.id)}/`,
    ),
  ];
  for (const prefix of prefixes) {
    try {
      await s3.deletePrefix(prefix);
      logger.log(`Removed S3 prefix ${prefix}`);
    } catch (error) {
      logger.warn(`Failed to remove S3 prefix ${prefix} for user ${user.id}`, error);
    }
  }
}
