// Ported from open-noodle/gallery (AGPL-3.0) @ fe9175dd7: the serialized archive appends of
// server/src/repositories/storage.repository.ts (#400) and LazyS3Readable of server/src/services/download.service.ts.
import type { ZipArchive } from 'archiver';
import { Readable } from 'node:stream';
import { StorageBackend } from 'src/s3/storage-backend.interface.js';

/**
archiver's normalizeInputSource() pipes every Readable to a PassThrough as soon as archive.append() is called, which
triggers _read() on the source. For S3-backed entries that maps 1:1 to an S3 socket, so forwarding every source
up-front saturates the connection pool and stalls the archive. Entries are therefore added one at a time, each after
archiver emitted 'entry' for the previous one. A disk path still goes through archive.file(), as upstream's does.
*/
export const createSerialZipAppender = (archive: ZipArchive, logger: { warn: (message: string) => void }) => {
  let chain: Promise<void> = Promise.resolve();

  const appendOne = (input: string | Readable, filename: string) =>
    new Promise<void>((resolve, reject) => {
      if (archive.destroyed) {
        resolve();
        return;
      }
      const done = (error?: Error) => {
        archive.off('entry', onEntry);
        archive.off('warning', onWarning);
        archive.off('error', onError);
        archive.off('close', onClose);
        if (error) {
          reject(error);
        } else {
          resolve();
        }
      };
      const onEntry = () => done();
      // archiver skips an entry it cannot stat (a missing disk file) with a warning and no 'entry'
      const onWarning = (error: Error) => done(error);
      const onError = (error: Error) => done(error);
      const onClose = () => done();
      archive.once('entry', onEntry);
      archive.once('warning', onWarning);
      archive.once('error', onError);
      archive.once('close', onClose);
      if (typeof input === 'string') {
        archive.file(input, { name: filename, mode: 0o644 });
      } else {
        archive.append(input, { name: filename, mode: 0o644 });
      }
    });

  const addFile = (input: string | Readable, filename: string): void => {
    chain = chain
      .then(() => appendOne(input, filename))
      .catch((error) => {
        logger.warn(
          `Failed to add '${filename}' to archive: ${error instanceof Error ? error.message : String(error)}`,
        );
      });
  };

  const finalize = (): Promise<void> =>
    chain.then(() => {
      if (!archive.destroyed) {
        return archive.finalize();
      }
    });

  return { addFile, finalize };
};

/**
A Readable over an S3 object that opens its GET only when first read, so an archive of N S3 assets holds one socket
at a time (see createSerialZipAppender).
*/
export class LazyBackendReadable extends Readable {
  private source?: Readable;
  private started = false;

  constructor(
    private readonly backend: StorageBackend,
    private readonly key: string,
  ) {
    super();
  }

  override _read(): void {
    if (this.source) {
      // Node.js calls _read() again when the consumer drains the buffer after backpressure.
      if (this.source.isPaused()) {
        this.source.resume();
      }
      return;
    }
    if (this.started) {
      return; // fetch already in flight
    }
    this.started = true;

    this.backend
      .get(this.key)
      .then(({ stream }) => {
        this.source = stream;
        stream.on('data', (chunk: Buffer) => {
          if (!this.push(chunk)) {
            stream.pause(); // apply backpressure to the S3 source
          }
        });
        stream.on('end', () => this.push(null));
        // emit('error') is synchronous; destroy(err) defers the error event when called
        // from within another stream's event handler (Node.js re-entrancy guard), which
        // would cause consumers to miss the error if they don't await.
        stream.on('error', (error: Error) => {
          this.destroy();
          this.emit('error', error);
        });
      })
      .catch((error: Error) => this.destroy(error));
  }

  override _destroy(error: Error | null, callback: (error?: Error | null) => void): void {
    this.source?.destroy();
    callback(error);
  }
}

export const destroyAll = (streams: Readable[]) => {
  for (const stream of streams) {
    stream.destroy();
  }
};
