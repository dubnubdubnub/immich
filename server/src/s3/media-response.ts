// Ported from open-noodle/gallery (AGPL-3.0), server/src/utils/file.ts @ fe9175dd7: the redirect and stream
// responses a storage backend can answer with, and how sendFile writes them. Kept out of upstream's utils/file.ts so
// the upstream hunk there stays a few lines.
import { HttpException } from '@nestjs/common';
import { Response } from 'express';
import { AsyncLocalStorage } from 'node:async_hooks';
import { Readable } from 'node:stream';
import { CacheControl } from 'src/enum.js';

export type ContentDisposition = 'inline' | 'attachment';

export const getContentDispositionHeader = (disposition: ContentDisposition, fileName: string): string => {
  return `${disposition}; filename*=UTF-8''${encodeURIComponent(fileName)}`;
};

export class ImmichRedirectResponse {
  public readonly url!: string;
  public readonly cacheControl!: CacheControl;

  constructor(response: ImmichRedirectResponse) {
    Object.assign(this, response);
  }
}

export class ImmichStreamResponse {
  public readonly stream!: Readable;
  public readonly contentType!: string;
  /** Byte count of `stream` — the partial length when `contentRange` is set, the full object otherwise. */
  public readonly length?: number;
  /** Set only for a partial read (e.g. `bytes 0-1023/1048576`); turns the response into a 206. */
  public readonly contentRange?: string;
  /** Whether this endpoint forwards the client's `Range` header, i.e. whether `Accept-Ranges` is truthful. */
  public readonly acceptsRanges?: boolean;
  public readonly cacheControl!: CacheControl;
  public readonly fileName?: string;
  public readonly disposition?: ContentDisposition;

  constructor(response: ImmichStreamResponse) {
    Object.assign(this, response);
  }
}

export const isBackendMediaResponse = (value: unknown): value is ImmichRedirectResponse | ImmichStreamResponse =>
  value instanceof ImmichRedirectResponse || value instanceof ImmichStreamResponse;

// The signal sendFile aborts when its response closes, for the handler it runs: services pass it
// to storage backends so a read opened for the response lives no longer than the response does.
// Outside sendFile it is undefined, and whoever consumes a served stream must destroy it.
const responseSignal = new AsyncLocalStorage<AbortSignal>();
export const getResponseSignal = () => responseSignal.getStore();

/** Runs a sendFile handler with an abort signal that fires when `res` closes. */
export const runWithResponseSignal = <T>(res: Response, handler: () => T): { result: T; signal: AbortSignal } => {
  const responseClosed = new AbortController();
  res.once('close', () => responseClosed.abort());
  return { result: responseSignal.run(responseClosed.signal, handler), signal: responseClosed.signal };
};

const setCacheControl = (res: Response, cacheControl: CacheControl, headers: Record<CacheControl, string | null>) => {
  const header = headers[cacheControl];
  if (header) {
    res.set('Cache-Control', header);
  }
};

/**
Writes a redirect or stream response. Returns false for anything else (an upstream ImmichFileResponse), which
sendFile then serves from disk as upstream does.
*/
export const sendBackendResponse = (
  res: Response,
  file: unknown,
  cacheControlHeaders: Record<CacheControl, string | null>,
): boolean => {
  if (file instanceof ImmichRedirectResponse) {
    let parsed: URL;
    try {
      parsed = new URL(file.url);
    } catch {
      throw new HttpException('Invalid redirect URL', 500);
    }

    if (parsed.protocol !== 'https:' && parsed.protocol !== 'http:') {
      throw new HttpException('Invalid redirect URL protocol', 500);
    }

    setCacheControl(res, file.cacheControl, cacheControlHeaders);
    res.redirect(file.url);
    return true;
  }

  if (file instanceof ImmichStreamResponse) {
    // The client may have left while the handler was still working, so this response is
    // already closed and the 'close' listener below would never fire. Destroy the stream now.
    if (res.destroyed || res.writableEnded) {
      file.stream.destroy();
      return true;
    }

    // Destroy the source when the response closes, whichever way: a client walking away
    // mid-stream (a <video> abandons a range response on every seek), a normal finish (a
    // no-op then), or a throw below before `pipe`, whose error response closes it as well.
    // `pipe` alone leaves the source open on the destination's close.
    res.once('close', () => file.stream.destroy());

    setCacheControl(res, file.cacheControl, cacheControlHeaders);
    res.header('Content-Type', file.contentType);
    // only claim range support for endpoints that actually forward the Range header —
    // advertising it while ignoring Range invites a client to resume a download and
    // append a full 200 body to its partial file
    if (file.acceptsRanges) {
      res.header('Accept-Ranges', 'bytes');
    }
    if (file.contentRange) {
      // the backend served a partial read; WebKit refuses to play <video> without a 206
      res.status(206);
      res.header('Content-Range', file.contentRange);
    }
    if (file.length !== undefined) {
      res.header('Content-Length', String(file.length));
    }
    if (file.fileName) {
      res.header('Content-Disposition', getContentDispositionHeader(file.disposition ?? 'inline', file.fileName));
    }
    file.stream.pipe(res);
    return true;
  }

  return false;
};
