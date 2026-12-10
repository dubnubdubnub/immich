// Fork-only (dubnubdubnub/immich s3): the startup sweep of staged S3 copies left in the temp folder.
import { existsSync, mkdirSync, mkdtempSync, rmSync, symlinkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { basename, join } from 'node:path';
import { startStagedFileSweep } from 'src/s3/init.js';
import {
  STAGED_FILE_MAX_AGE_MS,
  STAGED_FILE_PREFIX,
  newStagedFilePath,
  sweepStaleStagedFiles,
} from 'src/s3/staging.js';

describe(sweepStaleStagedFiles.name, () => {
  let directory: string;

  beforeEach(() => {
    directory = mkdtempSync(join(tmpdir(), 'immich-sweep-'));
  });

  afterEach(() => {
    rmSync(directory, { recursive: true, force: true });
  });

  const touch = (name: string) => {
    const path = join(directory, name);
    writeFileSync(path, 'x');
    return path;
  };

  it('removes only staged files older than the cutoff, judged from their ctime', async () => {
    const staged = newStagedFilePath('.jpg', directory);
    writeFileSync(staged, 'stale');
    const untouched = [
      touch('immich-upload.jpg'),
      touch('immich-1234.jpg'),
      touch(`${STAGED_FILE_PREFIX}not-a-uuid.jpg`),
      touch(`${STAGED_FILE_PREFIX}0123abcd-0123-0123-0123-0123456789ab.jpg.bak.zip.tar.gz.long`),
      touch('other-tool.tmp'),
    ];
    const stagedFolder = join(directory, `${STAGED_FILE_PREFIX}0123abcd-0123-0123-0123-0123456789ab`);
    mkdirSync(stagedFolder);
    const stagedLink = join(directory, `${STAGED_FILE_PREFIX}1111abcd-0123-0123-0123-0123456789ab.jpg`);
    symlinkSync(untouched[0], stagedLink);

    // fresh: kept
    expect(await sweepStaleStagedFiles(directory)).toEqual([]);
    expect(existsSync(staged)).toBe(true);

    // a day later: only the staged regular file goes
    const later = Date.now() + STAGED_FILE_MAX_AGE_MS + 1000;
    expect(await sweepStaleStagedFiles(directory, STAGED_FILE_MAX_AGE_MS, later)).toEqual([staged]);
    expect(existsSync(staged)).toBe(false);
    for (const path of [...untouched, stagedFolder, stagedLink]) {
      expect(existsSync(path)).toBe(true);
    }
  });

  it('names staged files with the unique prefix and the given extension', () => {
    const path = newStagedFilePath('.ARW', directory);
    expect(basename(path)).toMatch(/^immich-s3-staged-[0-9a-f-]{36}\.ARW$/);
  });

  it('logs instead of rejecting when the folder cannot be read', async () => {
    const logger = { log: vi.fn(), warn: vi.fn() };
    await expect(startStagedFileSweep(logger, join(directory, 'missing'))).resolves.toBeUndefined();
    expect(logger.warn).toHaveBeenCalledWith(expect.stringContaining('Could not sweep'));
  });
});
