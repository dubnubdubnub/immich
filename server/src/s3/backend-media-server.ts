// Ported from open-noodle/gallery (AGPL-3.0), server/src/gallery/utils/backend-media-server.ts @ fe9175dd7.
// Changes: Gallery face-crop helpers dropped; every write names the storage folder it writes to, so IMMICH_S3_FOLDERS
// can keep generated files on disk while originals go to S3 (FORK.md).
import { HttpException, HttpStatus } from '@nestjs/common';
import type { Request } from 'express';
import { CLS_REQ, ClsServiceManager } from 'nestjs-cls';
import { randomUUID } from 'node:crypto';
import { createReadStream } from 'node:fs';
import { tmpdir } from 'node:os';
import { basename, dirname, join } from 'node:path';
import { ThumbnailPathEntity } from 'src/cores/storage.core.js';
import { AssetFileType, CacheControl, ImageFormat, ImmichHeader, JobName, StorageFolder } from 'src/enum.js';
import { AssetRepository } from 'src/repositories/asset.repository.js';
import { JobRepository } from 'src/repositories/job.repository.js';
import { LoggingRepository } from 'src/repositories/logging.repository.js';
import { StorageRepository } from 'src/repositories/storage.repository.js';
import { DiskStorageBackend } from 'src/s3/disk-storage.backend.js';
import {
  ContentDisposition,
  ImmichRedirectResponse,
  ImmichStreamResponse,
  getResponseSignal,
} from 'src/s3/media-response.js';
import { RangeNotSatisfiableError, ServeStrategy, StorageBackend } from 'src/s3/storage-backend.interface.js';
import { isS3Key, storageBackends } from 'src/s3/storage-backends.js';
import { getRelativeImagePath, getRelativeNestedPath, getRelativeProfileImagePath } from 'src/s3/storage-keys.js';
import type { UploadFile } from 'src/types.js';
import { ImmichFileResponse, ImmichMediaResponse, getFilenameExtension } from 'src/utils/file.js';
import { mimeTypes } from 'src/utils/mime-types.js';

// HTTP clients resend custom headers (and some resend Authorization) when they follow a redirect to another host, so a
// request carrying its credential in one of these is proxied instead of redirected to the storage host. Cookies are
// host-scoped and query credentials are not part of the presigned URL, so browsers and the apps keep the redirect.
// Authorization counts only as a bearer token, the one scheme the server reads: Basic auth added by a reverse proxy in
// front of Immich is not an Immich credential, and browsers do not resend it to another host.
const CREDENTIAL_HEADERS = [
  ImmichHeader.ApiKey,
  ImmichHeader.UserToken,
  ImmichHeader.SessionToken,
  ImmichHeader.SharedLinkKey,
  ImmichHeader.SharedLinkSlug,
];

const sendsHeaderCredential = () => {
  const headers = ClsServiceManager.getClsService().get<Request | undefined>(CLS_REQ)?.headers;
  if (!headers) {
    return false;
  }
  const authorization = headers.authorization;
  const bearer = typeof authorization === 'string' && authorization.split(' ', 1)[0].toLowerCase() === 'bearer';
  return bearer || CREDENTIAL_HEADERS.some((header) => headers[header]);
};

type BackendMediaServerDependencies = {
  assetRepository: AssetRepository;
  jobRepository: JobRepository;
  logger: LoggingRepository;
  storageRepository: StorageRepository;
};

export type LocalFile = { localPath: string; cleanup: () => Promise<void> } & AsyncDisposable;

/**
Plain class (not @Injectable, not a repository), built lazily by BaseService and shared as `this.backendMedia`:
serves files from whichever storage backend owns them (disk or S3), stages S3 objects locally for tools that need a
path, and moves newly written files to S3 for the folders configured to live there.
*/
export class BackendMediaServer {
  constructor(private deps: BackendMediaServerDependencies) {}

  /**
  @param options.acceptsRanges set by callers whose route forwards the client's `Range`
         header, so the response may advertise `Accept-Ranges: bytes`.
  @param options.range the client's raw `Range` header, when the route forwards one.
         The backend decides whether to honor it: disk serves ranges through express,
         and S3 in redirect mode leaves them to S3 — so it only changes the S3 proxy
         stream path.
  */
  async serveFromBackend(
    filePath: string,
    contentType: string,
    cacheControl: CacheControl,
    fileName?: string,
    disposition: ContentDisposition = 'inline',
    options: { range?: string; acceptsRanges?: boolean } = {},
  ): Promise<ImmichMediaResponse> {
    // disk files are served exactly as upstream serves them
    if (!isS3Key(filePath)) {
      return new ImmichFileResponse({ path: filePath, contentType, cacheControl, fileName });
    }

    const backend = this.backendFor(filePath);
    let strategy: ServeStrategy;
    try {
      strategy = await backend.getServeStrategy(filePath, {
        contentType,
        cacheControl,
        fileName,
        disposition,
        range: options.range,
        signal: getResponseSignal(),
        ...(sendsHeaderCredential() && { proxy: true }),
      });
    } catch (error) {
      if (error instanceof RangeNotSatisfiableError) {
        throw new HttpException('Requested range not satisfiable', HttpStatus.REQUESTED_RANGE_NOT_SATISFIABLE);
      }
      throw error;
    }
    const responseDisposition = disposition === 'inline' ? undefined : disposition;

    switch (strategy.type) {
      case 'file': {
        return new ImmichFileResponse({ path: strategy.path, contentType, cacheControl, fileName });
      }
      case 'redirect': {
        return new ImmichRedirectResponse({
          url: strategy.url,
          cacheControl: CacheControl.PrivateWithoutCache,
        });
      }
      case 'stream': {
        return new ImmichStreamResponse({
          stream: strategy.stream,
          contentType,
          length: strategy.length,
          contentRange: strategy.contentRange,
          acceptsRanges: options.acceptsRanges,
          cacheControl,
          fileName,
          disposition: responseDisposition,
        });
      }
    }
  }

  /**
  For assets on S3 backends, download to a local temp file for processing by
  tools that require a filesystem path (ffmpeg, exiftool, sharp). Caller is
  responsible for catching `downloadToTemp` errors or letting them propagate.

  @param filePath absolute disk path OR S3 relative key (anything that might
                  come from a DB column such as `asset.originalPath`).
  @returns { localPath, cleanup } — cleanup is a no-op for disk paths and
           removes the temp file for S3-sourced paths. Declare the result with
           `await using` (disposal runs cleanup), or call cleanup in a `finally` block.
  */
  async ensureLocalFile(filePath: string, options: { mtime?: Date } = {}): Promise<LocalFile> {
    const backend = this.backendFor(filePath);
    const { tempPath, cleanup } = await backend.downloadToTemp(filePath);
    // A staged copy is new; `mtime` gives it the time a disk file would carry (the upload sets a disk original's
    // mtime to the client's fileModifiedAt), so metadata extraction reads the same dates from S3 as from disk.
    if (options.mtime && tempPath !== filePath) {
      try {
        await this.deps.storageRepository.utimes(tempPath, options.mtime, options.mtime);
      } catch (error) {
        await cleanup();
        throw error;
      }
    }
    return { localPath: tempPath, cleanup, [Symbol.asyncDispose]: cleanup };
  }

  /**
  Returns something ffmpeg/ffprobe can read directly: an absolute path as-is,
  or a presigned URL for a storage-backend key. Unlike ensureLocalFile this
  does NOT download the object, so it is safe to call inside a request handler.
  */
  getProbeInput(filePath: string): Promise<string> {
    return this.backendFor(filePath).getReadableUrl(filePath);
  }

  /**
  The storage backend that owns `key`. An absolute path is read through the owning service's StorageRepository, so
  disk I/O goes where upstream code (and its specs) expect it.
  */
  backendFor(key: string): StorageBackend {
    // anything that is not an S3 key is used as given, exactly as upstream's disk code would
    return isS3Key(key) ? storageBackends.s3Backend! : new DiskStorageBackend(null, this.deps.storageRepository);
  }

  /** Whether `path` exists on its backend; with `readable`, a disk file must also be readable. */
  exists(path: string, options?: { readable?: boolean }): Promise<boolean> {
    return this.backendFor(path).exists(path, options);
  }

  /** Deletes `path`: the backend's delete for an S3 key, upstream's unlink for anything else. */
  deleteFile(path: string): Promise<void> {
    return isS3Key(path) ? this.backendFor(path).delete(path) : this.deps.storageRepository.unlink(path);
  }

  /** Copies `from` to `to`: upstream's copyFile between disk files, else a stream from one backend into the other. */
  async copyFile(from: string, to: string): Promise<void> {
    if (!isS3Key(from) && !isS3Key(to)) {
      return this.deps.storageRepository.copyFile(from, to);
    }
    const { stream } = await this.backendFor(from).get(from);
    await this.backendFor(to).put(to, stream, { contentType: mimeTypes.lookup(to) });
  }

  /**
  Writes `data` to `path` unless something is already there, on the disk (creating its folder) or the S3 backend.
  Returns whether it wrote.
  */
  async writeFileIfMissing(path: string, data: Buffer, contentType: string): Promise<boolean> {
    const { storageRepository } = this.deps;
    if (!isS3Key(path)) {
      if (await storageRepository.checkFileExists(path)) {
        return false;
      }
      storageRepository.mkdirSync(dirname(path));
      await storageRepository.createFile(path, data);
      return true;
    }

    const backend = this.backendFor(path);
    if (await backend.exists(path)) {
      return false;
    }
    await backend.put(path, data, { contentType });
    return true;
  }

  /**
  Runs `write` on the sidecar at `sidecarPath`: in place on disk; for an S3 key against a local temp file that is
  then uploaded. An existing S3 sidecar is downloaded first so its contents are kept; otherwise `write` creates a
  fresh XMP at the temp path.
  */
  async writeSidecar(sidecarPath: string, write: (localPath: string) => Promise<unknown>): Promise<void> {
    if (!isS3Key(sidecarPath)) {
      await write(sidecarPath);
      return;
    }

    const { storageRepository } = this.deps;
    const backend = this.backendFor(sidecarPath);
    const sidecarExists = await backend.exists(sidecarPath);
    let localSidecar: { localPath: string; cleanup: () => Promise<void> };
    if (sidecarExists) {
      localSidecar = await this.ensureLocalFile(sidecarPath);
    } else {
      const tempPath = join(tmpdir(), `immich-sidecar-${randomUUID()}.xmp`);
      localSidecar = {
        localPath: tempPath,
        cleanup: async () => {
          try {
            await storageRepository.unlink(tempPath);
          } catch {
            // ignore — file may never have been created if the write failed
          }
        },
      };
    }
    try {
      await write(localSidecar.localPath);
      const stream = storageRepository.createPlainReadStream(localSidecar.localPath);
      await backend.put(sidecarPath, stream, { contentType: 'application/xml' });
    } finally {
      await localSidecar.cleanup();
    }
  }

  /** The S3 backend when new files of `folder` belong there: a locally written file then has to be uploaded to it. */
  private getRemoteWriteBackend(folder: StorageFolder): StorageBackend | undefined {
    return storageBackends.isS3Folder(folder) ? storageBackends.s3Backend : undefined;
  }

  /**
  After generating a file locally, uploads it to S3 if `folder` is written to S3.
  Returns the path to store in the DB: the local path on disk, else the key.
  */
  async persistFile(folder: StorageFolder, localPath: string, relativeKey: string, contentType?: string) {
    const writeBackend = this.getRemoteWriteBackend(folder);
    if (!writeBackend) {
      // Disk: the file was already written to its final path
      return localPath;
    }
    const stream = this.deps.storageRepository.createPlainReadStream(localPath);
    await writeBackend.put(relativeKey, stream, { contentType });
    try {
      await this.deps.storageRepository.unlink(localPath);
    } catch {
      // the upload succeeded; a leftover local file is harmless
    }
    return relativeKey;
  }

  /**
  Persists every generated image file (thumbs folder) and rewrites its path to the stored location.
  Every ffmpeg/sharp output path must go through this.
  */
  async persistImageFiles(
    asset: ThumbnailPathEntity,
    files: { path: string; type: AssetFileType; isEdited: boolean }[],
  ): Promise<void> {
    for (const file of files) {
      const relativeKey = getRelativeImagePath(asset, {
        fileType: file.type,
        format: file.path.split('.').pop() as ImageFormat,
        isEdited: file.isEdited,
      });
      file.path = await this.persistFile(StorageFolder.Thumbnails, file.path, relativeKey, mimeTypes.lookup(file.path));
    }
  }

  /** Uploads a locally generated profile image when profiles live in S3; returns the path to store on the user. */
  async persistProfileImage(userId: string, profileImagePath: string): Promise<string> {
    const writeBackend = this.getRemoteWriteBackend(StorageFolder.Profile);
    if (!writeBackend) {
      return profileImagePath;
    }

    const relativeKey = getRelativeProfileImagePath(userId, basename(profileImagePath));
    const stream = createReadStream(profileImagePath);
    await writeBackend.put(relativeKey, stream, { contentType: mimeTypes.lookup(profileImagePath) });
    // After S3 upload, drop the local generated file and store the relative key.
    await this.deps.jobRepository.queue({ name: JobName.FileDelete, data: { files: [profileImagePath] } });
    return relativeKey;
  }

  /**
  Moves a just-created upload (and its sidecar) to S3 when uploads live there: uploads each file, points the asset and
  its sidecar row at the key and queues the local file's deletion. A failure here deletes what it uploaded and
  rethrows, so the caller removes the asset row and the local files. On success `file` and `sidecarFile` name the
  keys, so a later failure in the caller queues the uploaded objects (not the already-queued local files) for deletion.
  */
  async moveUploadToBackend(asset: { id: string; ownerId: string }, file: UploadFile, sidecarFile?: UploadFile) {
    const writeBackend = this.getRemoteWriteBackend(StorageFolder.Upload);
    if (!writeBackend) {
      return;
    }

    const { assetRepository, jobRepository } = this.deps;
    const backendFiles: string[] = [];
    try {
      const relativeKey = getRelativeNestedPath(
        StorageFolder.Upload,
        asset.ownerId,
        `${asset.id}${getFilenameExtension(file.originalPath)}`,
      );
      const stream = createReadStream(file.originalPath);
      await writeBackend.put(relativeKey, stream, {
        contentType: mimeTypes.lookup(file.originalPath),
      });
      backendFiles.push(relativeKey);
      await assetRepository.update({ id: asset.id, originalPath: relativeKey });
      // Clean up the temp local file
      await jobRepository.queue({ name: JobName.FileDelete, data: { files: [file.originalPath] } });

      if (sidecarFile) {
        const sidecarKey = getRelativeNestedPath(StorageFolder.Upload, asset.ownerId, `${asset.id}.xmp`);
        await writeBackend.put(sidecarKey, createReadStream(sidecarFile.originalPath));
        backendFiles.push(sidecarKey);
        await assetRepository.upsertFile({
          assetId: asset.id,
          path: sidecarKey,
          type: AssetFileType.Sidecar,
        });
        await jobRepository.queue({
          name: JobName.FileDelete,
          data: { files: [sidecarFile.originalPath] },
        });
      }
    } catch (error: Error | any) {
      for (const key of backendFiles) {
        try {
          await writeBackend.delete(key);
        } catch (deleteError: Error | any) {
          this.deps.logger.error(
            `Failed to delete incomplete upload file ${key} for asset ${asset.id}: ${deleteError}`,
            deleteError?.stack,
          );
        }
      }
      throw error;
    }

    file.originalPath = backendFiles[0];
    if (sidecarFile) {
      sidecarFile.originalPath = backendFiles[1];
    }
  }
}
