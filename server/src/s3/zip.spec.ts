// Ported from open-noodle/gallery (AGPL-3.0), server/src/repositories/storage.repository.spec.ts (createZipStream)
// @ fe9175dd7, plus disk entries and a missing disk file.
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Readable } from 'node:stream';
import { StorageRepository } from 'src/repositories/storage.repository.js';
import { LazyBackendReadable } from 'src/s3/zip.js';

const collect = async (stream: Readable) => {
  const chunks: Buffer[] = [];
  for await (const chunk of stream) {
    chunks.push(chunk as Buffer);
  }
  return Buffer.concat(chunks).toString('binary');
};

describe('createZipStream (serialized)', () => {
  const logger = { setContext: () => {}, warn: vi.fn() };
  let sut: StorageRepository;

  beforeEach(() => {
    sut = new StorageRepository(logger as any);
  });

  it('does not start subsequent Readable entries until the previous one is drained', async () => {
    const readCalls = [0, 0, 0];
    const sources = readCalls.map(
      (_, i) =>
        new Readable({
          read() {
            readCalls[i]++;
          },
        }),
    );

    const zip = sut.createZipStream();
    zip.stream.on('error', () => {});
    for (const [i, source] of sources.entries()) {
      zip.addFile(source, `file-${i}.txt`);
    }
    await new Promise((resolve) => setImmediate(resolve));

    expect(readCalls[1]).toBe(0);
    expect(readCalls[2]).toBe(0);

    zip.stream.destroy();
    for (const source of sources) {
      source.destroy();
    }
  });

  it('archives disk files and streams in order, skipping a missing disk file', async () => {
    const folder = mkdtempSync(join(tmpdir(), 'immich-zip-'));
    try {
      writeFileSync(join(folder, 'disk.txt'), 'disk-content');
      const lazyBackend = { get: vi.fn().mockResolvedValue({ stream: Readable.from([Buffer.from('s3-content')]) }) };

      const zip = sut.createZipStream();
      zip.addFile(join(folder, 'disk.txt'), 'disk.txt');
      zip.addFile(join(folder, 'missing.txt'), 'missing.txt');
      zip.addFile(new LazyBackendReadable(lazyBackend as any, 'upload/x.txt'), 's3.txt');
      void zip.finalize();

      const output = await collect(zip.stream);
      expect(output).toContain('disk-content');
      expect(output).toContain('s3-content');
      expect(output).not.toContain('missing.txt');
      expect(lazyBackend.get).toHaveBeenCalledWith('upload/x.txt');
      expect(logger.warn).toHaveBeenCalledWith(expect.stringContaining("'missing.txt'"));
    } finally {
      rmSync(folder, { recursive: true, force: true });
    }
  });

  it('opens a lazy entry only when archiver reaches it', async () => {
    const backend = { get: vi.fn().mockResolvedValue({ stream: Readable.from([Buffer.from('x')]) }) };
    const lazy = new LazyBackendReadable(backend as any, 'upload/a.jpg');
    await new Promise((resolve) => setImmediate(resolve));
    expect(backend.get).not.toHaveBeenCalled();

    expect(await collect(lazy)).toBe('x');
    expect(backend.get).toHaveBeenCalledTimes(1);
  });
});
