// Ported from open-noodle/gallery (AGPL-3.0), server/src/interfaces/storage-backend.interface.ts @ fe9175dd7.
import { Readable } from 'node:stream';
import { CacheControl } from 'src/enum.js';
import type { ContentDisposition } from 'src/s3/media-response.js';

/**
Thrown by a backend when the client's `Range` header cannot be satisfied, so
the HTTP layer can answer 416 instead of masking it as a 404. Kept here (and
not as a Nest `HttpException`) so backends stay free of HTTP framework types.
*/
export class RangeNotSatisfiableError extends Error {
  /** @param size the object's size, which the 416 response reports in its Content-Range header */
  constructor(
    key: string,
    public readonly size: number,
  ) {
    super(`Requested range is not satisfiable for ${key}`);
    this.name = 'RangeNotSatisfiableError';
  }
}

export type ServeOptions = {
  contentType: string;
  cacheControl: CacheControl;
  fileName?: string;
  disposition?: ContentDisposition;
  /**
  The client's raw `Range` header. The S3 proxy strategy forwards a single well-formed byte range (`bytes=a-b`,
  `bytes=a-`, `bytes=-n`) and ignores anything else (a full 200, as RFC 9110 allows), so S3 never sees a malformed
  header. The disk backend ignores it because express' `sendFile` already honors the request's own `Range`, and the
  S3 redirect strategy ignores it because the client replays the header to S3 on the presigned URL.
  */
  range?: string;
  /** A HEAD request: answer with the object's headers only, without reading (or redirecting to) its body. */
  head?: boolean;
  /** Stream through the API even when the backend would redirect: set for clients a redirect would leak a credential from. */
  proxy?: boolean;
  /**
  Aborted when the response this read is for closes. A backend that holds resources for the
  read (the S3 proxy's read slot and socket) ties them to it, so a client that leaves at any
  point frees them without the HTTP layer having to know they exist.
  */
  signal?: AbortSignal;
};

export type ServeStrategy =
  | { type: 'file'; path: string }
  | { type: 'redirect'; url: string }
  /** `contentRange` is set only when the backend honored a requested range, and drives the 206 response. */
  | {
      type: 'stream';
      stream: Readable;
      length?: number;
      contentRange?: string;
      etag?: string;
      lastModified?: Date;
    };

export interface StorageBackend {
  /** Write content to the given key */
  put(key: string, source: Readable | Buffer, metadata?: { contentType?: string }): Promise<void>;

  /** Get a readable stream for the given key */
  get(key: string): Promise<{ stream: Readable; contentType?: string; length?: number }>;

  /** Read the whole object into memory */
  readAll(key: string): Promise<Buffer>;

  /**
  Check if a key exists. With `readable`, a disk file must also be readable (upstream's sidecar
  check); an S3 HeadObject only succeeds when the object can be read, so S3 ignores it.
  */
  exists(key: string, options?: { readable?: boolean }): Promise<boolean>;

  /**
  Copy the content at `fromKey` to `toKey` in this backend, overwriting `toKey`. S3 copies server-side (a
  multipart copy above the 5 GiB CopyObject limit), so no bytes pass through the server; S3 has no rename, so a
  move is this copy followed by `delete`.
  */
  copy(fromKey: string, toKey: string): Promise<void>;

  /** The size in bytes of the content at `key`. Rejects when nothing is stored there. */
  stat(key: string): Promise<{ size: number }>;

  /** Delete the content at the given key */
  delete(key: string): Promise<void>;

  /** Delete all objects/files under the given key prefix. Idempotent. No-op if nothing matches. */
  deletePrefix(prefix: string): Promise<void>;

  /**
  List the objects/files directly under the given key prefix, newest-agnostic and unsorted.
  Each `key` is returned in the form this same backend accepts for `get`/`delete`, so a listing
  round-trips without the caller rebuilding paths. Not recursive: the disk backend returns only
  the files directly inside the folder, which is all the flat key spaces that use this need.
  Returns an empty array when the prefix holds nothing (a missing disk folder included).
  */
  list(prefix: string): Promise<Array<{ key: string; size: number }>>;

  /** Return the total size in bytes for all objects/files under the given key prefix. */
  getPrefixUsage(prefix: string, shouldCount?: (filename: string) => boolean): Promise<number>;

  /** Determine how to serve this file to a client */
  getServeStrategy(key: string, options: ServeOptions): Promise<ServeStrategy>;

  /**
  Download content to a local temp file for processing by tools
  that require filesystem paths (ffmpeg, sharp, exiftool).
  Returns the temp path and a cleanup function; a failed download leaves no temp file behind.
  For disk backend, returns the real path with a no-op cleanup.
  */
  downloadToTemp(key: string): Promise<{ tempPath: string; cleanup: () => Promise<void> }>;
}
