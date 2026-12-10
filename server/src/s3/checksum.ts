// Fork-only (dubnubdubnub/immich s3): SHA1 helpers for verified copies. Upstream stores an original's SHA1 in
// `asset.checksum` (ChecksumAlgorithm.sha1File); every copy that ends with a source being deleted or a row being
// repointed (new uploads moved to S3, migrate-storage, storage template moves inside S3) is checked against it, or
// against the source's own hash for files without a stored checksum (sidecars, thumbnails, encoded video).
import { createHash } from 'node:crypto';
import { Readable, Transform, TransformCallback } from 'node:stream';
import { pipeline } from 'node:stream/promises';
import type { StorageBackend } from 'src/s3/storage-backend.interface.js';

/** A pass-through that hashes (SHA1) and counts the bytes flowing through it. */
const createHashingPassThrough = () => {
  const hash = createHash('sha1');
  const counted = { bytes: 0 };
  const stream = new Transform({
    transform(chunk: Buffer, _encoding: BufferEncoding, callback: TransformCallback) {
      hash.update(chunk);
      counted.bytes += chunk.length;
      callback(null, chunk);
    },
  });
  return { stream, digest: () => hash.digest(), size: () => counted.bytes };
};

/** The SHA1 of everything `stream` yields. */
export const hashStream = async (stream: Readable): Promise<Buffer> => {
  const hash = createHash('sha1');
  for await (const chunk of stream) {
    hash.update(chunk as Buffer);
  }
  return hash.digest();
};

/** The SHA1 of the file or object at `key`, read from `backend`. */
export const hashBackendFile = async (backend: Pick<StorageBackend, 'get'>, key: string): Promise<Buffer> => {
  const { stream } = await backend.get(key);
  return hashStream(stream);
};

/**
Writes `source` to `key` on `target`, hashing it on the way. Resolves with the SHA1 and byte count of what was sent
once the write has completed; rejects (and destroys both streams) when either the read or the write fails.
*/
export const putHashed = async (
  target: Pick<StorageBackend, 'put'>,
  key: string,
  source: Readable,
  metadata?: { contentType?: string },
): Promise<{ checksum: Buffer; size: number }> => {
  const tap = createHashingPassThrough();
  const piped = pipeline(source, tap.stream);
  try {
    await Promise.all([target.put(key, tap.stream, metadata), piped]);
  } catch (error) {
    tap.stream.destroy();
    source.destroy();
    // the other half's rejection, if any, is the same failure
    piped.catch(() => {});
    throw error;
  }
  return { checksum: tap.digest(), size: tap.size() };
};
