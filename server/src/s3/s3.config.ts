// Fork-only (dubnubdubnub/immich s3): the S3 environment variables and their parsed form.
// The variable names and defaults follow open-noodle/gallery (AGPL-3.0) server/src/gallery/dtos/env.dto.ts
// @ fe9175dd7 so a Gallery configuration carries over; IMMICH_S3_FOLDERS and the proxy limit are this fork's.
import z from 'zod';
import { StorageFolder } from 'src/enum.js';

/** The storage folders whose new files can be written to S3. Database backups always stay on disk. */
export const S3_CAPABLE_FOLDERS = [
  StorageFolder.Upload,
  StorageFolder.Library,
  StorageFolder.Thumbnails,
  StorageFolder.EncodedVideo,
  StorageFolder.Profile,
] as const;

const s3FoldersSchema = z
  .string()
  .optional()
  .transform((value, ctx) => {
    if (value === undefined || value.trim() === '') {
      return;
    }
    const folders = value
      .split(',')
      .map((folder) => folder.trim())
      .filter(Boolean);
    for (const folder of folders) {
      if (!(S3_CAPABLE_FOLDERS as readonly string[]).includes(folder)) {
        ctx.addIssue({
          code: 'custom',
          message: `IMMICH_S3_FOLDERS: '${folder}' is not one of ${S3_CAPABLE_FOLDERS.join(', ')}`,
        });
        return z.NEVER;
      }
    }
    return folders as StorageFolder[];
  });

/** Spread into upstream's EnvSchema (src/dtos/env.dto.ts). */
export const S3EnvSchemaExtension = {
  IMMICH_STORAGE_BACKEND: z.enum(['disk', 's3']).optional(),
  IMMICH_S3_FOLDERS: s3FoldersSchema,
  IMMICH_S3_BUCKET: z.string().optional(),
  IMMICH_S3_REGION: z.string().optional(),
  IMMICH_S3_ENDPOINT: z.string().optional(),
  IMMICH_S3_ACCESS_KEY_ID: z.string().optional(),
  IMMICH_S3_SECRET_ACCESS_KEY: z.string().optional(),
  IMMICH_S3_PRESIGNED_URL_EXPIRY: z.coerce.number().int().positive().optional(),
  IMMICH_S3_SERVE_MODE: z.enum(['redirect', 'proxy']).optional(),
  IMMICH_S3_PROXY_READ_CONCURRENCY: z.coerce.number().int().positive().optional(),
};

type S3EnvInput = {
  [K in keyof typeof S3EnvSchemaExtension]?: z.output<(typeof S3EnvSchemaExtension)[K]>;
};

export type S3StorageEnv = {
  backend: 'disk' | 's3';
  /** Folders whose new files go to S3; empty when the backend is disk. */
  s3Folders: StorageFolder[];
  s3: {
    bucket: string;
    region: string;
    endpoint?: string;
    accessKeyId?: string;
    secretAccessKey?: string;
    presignedUrlExpiry: number;
    serveMode: 'redirect' | 'proxy';
    proxyReadConcurrency?: number;
  };
};

/**
The `storage` fields this fork adds to upstream's EnvData. `upload` and `library` are one kind (originals and their
sidecars): a storage template move keeps a file in the backend that holds it, so naming one names both.
*/
export const getS3StorageEnv = (dto: S3EnvInput): S3StorageEnv => {
  const backend = dto.IMMICH_STORAGE_BACKEND ?? 'disk';
  let s3Folders: StorageFolder[] = [];
  if (backend === 's3') {
    const folders = new Set<StorageFolder>(dto.IMMICH_S3_FOLDERS ?? S3_CAPABLE_FOLDERS);
    if (folders.has(StorageFolder.Upload) || folders.has(StorageFolder.Library)) {
      folders.add(StorageFolder.Upload);
      folders.add(StorageFolder.Library);
    }
    s3Folders = [...folders];
  } else if (dto.IMMICH_S3_FOLDERS) {
    throw new Error('IMMICH_S3_FOLDERS is set but IMMICH_STORAGE_BACKEND is not s3');
  }

  return {
    backend,
    s3Folders,
    s3: {
      bucket: dto.IMMICH_S3_BUCKET || '',
      region: dto.IMMICH_S3_REGION || 'us-east-1',
      endpoint: dto.IMMICH_S3_ENDPOINT || undefined,
      accessKeyId: dto.IMMICH_S3_ACCESS_KEY_ID,
      secretAccessKey: dto.IMMICH_S3_SECRET_ACCESS_KEY,
      presignedUrlExpiry: dto.IMMICH_S3_PRESIGNED_URL_EXPIRY || 3600,
      serveMode: dto.IMMICH_S3_SERVE_MODE || 'proxy',
      proxyReadConcurrency: dto.IMMICH_S3_PROXY_READ_CONCURRENCY,
    },
  };
};
