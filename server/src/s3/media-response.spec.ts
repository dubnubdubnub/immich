// Fork-only (dubnubdubnub/immich s3): how sendFile writes the responses a storage backend answers with, over real HTTP.
import express from 'express';
import { AddressInfo } from 'node:net';
import { Readable } from 'node:stream';
import { CacheControl } from 'src/enum.js';
import { ImmichRangeNotSatisfiableResponse, ImmichStreamResponse } from 'src/s3/media-response.js';
import { ImmichMediaResponse, sendFile } from 'src/utils/file.js';

const serve = async (response: () => ImmichMediaResponse) => {
  const logger = { warn: vi.fn(), error: vi.fn(), log: vi.fn(), debug: vi.fn(), verbose: vi.fn() };
  const app = express();
  app.get('/media', (_req, res, next) => sendFile(res, next, () => Promise.resolve(response()), logger as any));
  const server = await new Promise<ReturnType<typeof app.listen>>((resolve) => {
    const listening = app.listen(0, () => resolve(listening));
  });
  const url = `http://127.0.0.1:${(server.address() as AddressInfo).port}/media`;
  return { url, logger, close: () => new Promise((resolve) => server.close(resolve)) };
};

const WAIT_MS = 2000;
const within = <T>(promise: Promise<T>) =>
  Promise.race([
    promise,
    new Promise<never>((_resolve, reject) =>
      setTimeout(() => reject(new Error(`still waiting after ${WAIT_MS} ms`)), WAIT_MS),
    ),
  ]);

// a backend stream cut off mid-body
const failing = () =>
  Readable.from(
    (async function* () {
      yield Buffer.from('first part ');
      await new Promise((resolve) => setTimeout(resolve, 20));
      throw new Error('S3 socket reset');
    })(),
  );

describe('backend media responses', () => {
  it('breaks the response, instead of leaving it open, when the backend stream fails mid-body', async () => {
    const { url, logger, close } = await serve(
      () =>
        new ImmichStreamResponse({
          stream: failing(),
          contentType: 'video/mp4',
          length: 1000,
          cacheControl: CacheControl.PrivateWithCache,
        }),
    );

    try {
      const response = await within(fetch(url));
      expect(response.status).toBe(200);
      const body = await within(
        response
          .arrayBuffer()
          .then(() => 'complete')
          .catch(() => 'broken'),
      );
      expect(body).toBe('broken');
      await vi.waitFor(() => expect(logger.warn).toHaveBeenCalledWith(expect.stringContaining('S3 socket reset')));
    } finally {
      await close();
    }
  });

  it('answers an unsatisfiable range with 416 and Content-Range: bytes */<size>', async () => {
    const { url, close } = await serve(() => new ImmichRangeNotSatisfiableResponse({ size: 1234 }));

    try {
      const response = await fetch(url, { headers: { range: 'bytes=5000-' } });
      expect(response.status).toBe(416);
      expect(response.headers.get('content-range')).toBe('bytes */1234');
    } finally {
      await close();
    }
  });

  it('sends the ETag and Last-Modified of a proxied object', async () => {
    const lastModified = new Date('2026-02-03T04:05:06Z');
    const { url, close } = await serve(
      () =>
        new ImmichStreamResponse({
          stream: Readable.from([Buffer.from('abc')]),
          contentType: 'image/jpeg',
          length: 3,
          cacheControl: CacheControl.PrivateWithCache,
          etag: '"0123"',
          lastModified,
        }),
    );

    try {
      const response = await fetch(url);
      expect(await response.text()).toBe('abc');
      expect(response.headers.get('etag')).toBe('"0123"');
      expect(response.headers.get('last-modified')).toBe(lastModified.toUTCString());
    } finally {
      await close();
    }
  });
});
