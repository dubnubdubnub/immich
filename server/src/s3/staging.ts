// Fork-only (dubnubdubnub/immich s3): local temp copies of S3 objects ("staged" files) for tools that need a path
// (exiftool, sharp, ffmpeg) and for sidecar rewrites. Every staged file is named with STAGED_FILE_PREFIX, which nothing
// else uses, so a startup sweep can remove the ones a crashed or killed process left behind without touching anyone
// else's temp files.
import { randomUUID } from 'node:crypto';
import { lstat, readdir, unlink } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

export const STAGED_FILE_PREFIX = 'immich-s3-staged-';

/**
How old a staged file must be before the sweep removes it. A staged copy lives as long as the job or HLS session that
uses it; a day is far beyond either, and the sweep only runs at startup.
*/
export const STAGED_FILE_MAX_AGE_MS = 24 * 60 * 60 * 1000;

const STAGED_FILE_PATTERN = new RegExp(
  String.raw`^${STAGED_FILE_PREFIX}[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}(\.[A-Za-z0-9]{1,10})?$`,
);

/** A new staged-file path in `os.tmpdir()`, ending in `extension` (e.g. `.jpg`) so decoders pick the right loader. */
export const newStagedFilePath = (extension: string, directory = tmpdir()) =>
  join(directory, `${STAGED_FILE_PREFIX}${randomUUID()}${extension}`);

/**
Removes staged files in `directory` older than `maxAgeMs`, judged by ctime: a staged original is given its asset's
modification time with utimes, so its mtime says nothing about when it was staged, while utimes itself sets the
ctime. Only regular files whose whole name matches the staged-file pattern are touched. Returns the removed paths.
*/
export const sweepStaleStagedFiles = async (
  directory = tmpdir(),
  maxAgeMs = STAGED_FILE_MAX_AGE_MS,
  now = Date.now(),
): Promise<string[]> => {
  const removed: string[] = [];
  for (const name of await readdir(directory)) {
    if (!STAGED_FILE_PATTERN.test(name)) {
      continue;
    }
    const path = join(directory, name);
    try {
      const stats = await lstat(path);
      if (!stats.isFile() || now - stats.ctimeMs < maxAgeMs) {
        continue;
      }
      await unlink(path);
      removed.push(path);
    } catch (error: any) {
      // removed meanwhile (a job finishing in another worker)
      if (error.code !== 'ENOENT') {
        throw error;
      }
    }
  }
  return removed;
};
