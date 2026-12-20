# dubnubdubnub/immich — `s3` branch

A thin fork of [Immich](https://github.com/immich-app/immich) **v3.4.3** that stores photo originals in an
S3-compatible bucket (built and tested against [Garage](https://garagehq.deuxfleurs.fr/)) while thumbnails, encoded
videos, profile images and database backups can stay on local disk. Everything else is upstream Immich: same
database schema, same web/mobile apps, same machine-learning image.

- Image: `ghcr.io/dubnubdubnub/immich-server-s3:<tag>` (linux/amd64 + linux/arm64), built by
  [`.github/workflows/s3-image.yml`](.github/workflows/s3-image.yml) when a `v<upstream>-s3.<n>` tag is pushed.
- Machine learning: use upstream `ghcr.io/immich-app/immich-machine-learning:v3.4.3` unchanged.
- License: AGPL-3.0, like upstream. This public repository is the corresponding source (AGPL §13).

## Credit

The S3 storage layer is ported from [open-noodle/gallery](https://github.com/open-noodle/gallery) (AGPL-3.0), a
Gallery fork of Immich rebased on v3.4.2, at commit
[`fe9175dd7`](https://github.com/open-noodle/gallery/commit/fe9175dd715b8a6d3ba4118478f5faf2f90a4405). Ported
files carry a `Ported from open-noodle/gallery …` header naming their source path. The Gallery work this port draws
on includes, among others:

| Gallery change | What it brought |
| --- | --- |
| `fd53844e0` (squashed fork base) | `StorageBackend` interface, disk and S3 backends, relative-key = S3 design |
| #400 `2a1e22a72` | serialized zip archive appends so S3 archives do not exhaust sockets |
| #854 `ef823d5f1` | Range requests in proxy serve mode |
| #1104 `d55549565` | idle proxy streams destroyed so read slots are not leaked |
| #1159 `af2ee6a6c` | S3 backend owns its proxy read slot; storage I/O routed through the backend |
| #1210 `e1238b7e9` | Garage multipart CRC32: checksums only `WHEN_REQUIRED` (#1133) |
| #1239 `675cca5cb` | storage template moves inside S3 (copy + size check + delete) |
| `3209dd040` | integrity-check jobs skipped while S3 is configured |

## Design

- **A stored path says where the file is.** An absolute path (`/data/upload/…`) is a disk file, exactly as upstream;
  a relative path (`upload/<user>/ab/cd/<id>.jpg`) is an S3 object key. Both live side by side in the same columns
  (`asset.originalPath`, `asset_file.path`, `person.thumbnailPath`, `user.profileImagePath`), so there is **no schema
  change** and an existing library keeps working while it is migrated.
- **Writes are chosen per storage folder** (`IMMICH_S3_FOLDERS`). Generated files (thumbs, encoded video, person
  thumbnails, profile images) are rendered locally and uploaded only if their folder is an S3 folder; otherwise they
  stay at upstream's disk path. `upload` and `library` are one kind (originals + sidecars): a storage template move
  keeps a file in the backend that holds it. Database backups are always on disk.
- **New uploads: the row always names a durable copy.** Upstream writes the upload to disk, then inserts the asset row
  (whose checksum makes a retried upload a `DUPLICATE`). This fork keeps that order and then moves the file into the
  bucket inside the same request: stream it to `upload/<user>/xx/yy/<asset id>.<ext>` while hashing it, require the
  SHA1 to equal the checksum the upload arrived with and the stored object's size to equal the bytes sent, point the
  row at the key, and only then delete the local file (`BackendMediaServer.moveUploadToBackend`). If any step fails
  the object is removed, the error logged, and the asset simply **stays on disk** (an absolute path is a disk file),
  the upload still succeeds, and nothing removes the row. So a `DUPLICATE` answered to a client retrying while the S3
  upload runs, or after it failed, always names an asset whose original exists. Leftovers are moved by
  `immich-admin migrate-storage --to s3` (look for `Failed to store … in S3` in the log). Chosen over uploading to S3
  before the insert, which needs a pre-generated asset id threaded through upstream's `uploadAsset` and every
  following line that reads `file.originalPath` (a larger upstream hunk), and over a background job, which needs a new
  job type (enum, queue wiring, OpenAPI); this keeps the one-line hook upstream already had. The cost: the request
  waits for the S3 upload, as it did before.
- **Tools get local files.** exiftool, sharp and ffmpeg run on a temp copy of an S3 original (`downloadToTemp`, under
  `os.tmpdir()`), removed when the job ends and also when the download fails. An HLS (real-time transcoding) session
  stages the original once for the session. Staged copies are named `immich-s3-staged-<uuid>.<ext>`; at startup each
  worker removes such files older than 24 h (judged by ctime) that a killed process left behind, and nothing else.
- **Serving.** `IMMICH_S3_SERVE_MODE=proxy` (this fork's default) streams objects through the server and forwards the
  client's `Range` header, so `<video>` seeking works (206). Only one well-formed byte range is forwarded; a malformed,
  reversed or multi-range header is ignored (200 with the whole object). An unsatisfiable range is a 416 with
  `Content-Range: bytes */<size>`. `HEAD` is answered from `HeadObject` without reading the body (and never
  redirected: a presigned URL is signed for GET). Proxied responses carry the object's `ETag` and `Last-Modified`;
  a stream that fails mid-body destroys the response, so the client sees a broken download instead of a hang.
  `redirect` sends the client a presigned URL instead — only usable when browsers and apps can reach the S3 endpoint.
  Requests that authenticate with a header (API key, bearer token) are always proxied so the credential is not
  replayed to the S3 host.
- **A relative path needs a bucket.** A stored key read while `IMMICH_S3_BUCKET` is unset fails loudly (serving,
  deleting, copying, staging) instead of being resolved against the working directory. For the same reason
  `IMMICH_MEDIA_LOCATION` must be absolute (a startup error otherwise; upstream's defaults are).
- **Storage template** moves of S3 originals are server-side copies (multipart copy above 5 GiB), verified as
  upstream's cross-device move is (size, then SHA1 against `asset.checksum` when `storageTemplate.hashVerificationEnabled`),
  the DB update, then a delete; `move_history` is used as upstream does, so interrupted moves resume.
- **Integrity checks** (Admin → Integrity) only read the disk, so they are skipped while a bucket is configured. So
  is acting on reports — the report-deletion jobs and the per-report delete endpoint trash assets, delete
  `asset_file` rows and unlink paths, and a report written before a migration would trash a healthy S3 asset.
- **User deletion** removes the user's S3 prefixes (`upload/<id>/`, `thumbs/<id>/`, `encoded-video/<id>/`,
  `profile/<id>/`, `library/<label or id>/`) alongside upstream's disk folders.

## Configuration

| Variable | Default | Meaning |
| --- | --- | --- |
| `IMMICH_STORAGE_BACKEND` | `disk` | `s3` enables writing new files to S3 (for the folders below). |
| `IMMICH_S3_FOLDERS` | all of `upload,library,thumbs,encoded-video,profile` when the backend is `s3` | Comma list of storage folders whose **new** files go to S3. `upload` and `library` imply each other. `backups` is rejected. Set while the backend is `disk` → startup error. |
| `IMMICH_S3_BUCKET` | — | Bucket name. Setting it (even with the `disk` backend) makes existing S3 keys readable, e.g. after migrating back. Required for `s3`. |
| `IMMICH_S3_ENDPOINT` | AWS | Custom endpoint, e.g. `http://garage.garage.svc.cluster.local:3900`. When set, path-style addressing is used (`forcePathStyle`). |
| `IMMICH_S3_REGION` | `us-east-1` | Must match the store's region; Garage's default is `garage`. |
| `IMMICH_S3_ACCESS_KEY_ID` / `IMMICH_S3_SECRET_ACCESS_KEY` | SDK default chain | Credentials. |
| `IMMICH_S3_SERVE_MODE` | `proxy` | `proxy` (stream through the server) or `redirect` (presigned URL). **Gallery's default is `redirect`.** |
| `IMMICH_S3_PRESIGNED_URL_EXPIRY` | `3600` | Seconds a redirect URL stays valid (redirect mode only). |
| `IMMICH_S3_PROXY_READ_CONCURRENCY` | `32` | Concurrent proxied S3 reads per process; idle reads are dropped after 60 s. |

Invalid values fail at startup (zod validation / `ImmichStartupError`).

### Garage

```sh
# on a Garage node (Garage ≥ 1.0; tested with 2.6.0)
garage bucket create immich
garage key create immich-server            # prints the key id (GK…) and secret
garage bucket allow --read --write immich --key immich-server
```

```env
IMMICH_STORAGE_BACKEND=s3
IMMICH_S3_FOLDERS=upload,library            # originals + sidecars in Garage; thumbs/encoded video/profile on disk
IMMICH_S3_BUCKET=immich
IMMICH_S3_ENDPOINT=http://garage.garage.svc.cluster.local:3900
IMMICH_S3_REGION=garage                     # Garage's s3_region (default "garage")
IMMICH_S3_ACCESS_KEY_ID=GK…
IMMICH_S3_SECRET_ACCESS_KEY=…
IMMICH_S3_SERVE_MODE=proxy                  # browsers cannot reach the in-cluster endpoint
```

Garage specifics handled in code: path-style requests (automatic with a custom endpoint), flexible checksums only
when required (Garage's multipart CRC32 is not a whole-object CRC — Gallery #1133/#1210), `UploadPartCopy` for
template moves above 5 GiB (Garage implements it). Staged copies go to `os.tmpdir()`: give the server container a
`/tmp` (or `TMPDIR`) with room for the largest video plus the job concurrency, e.g. an `emptyDir` or a path on the
Longhorn volume.

## Migrating an existing library: `immich-admin migrate-storage`

Copies files between the media location and the bucket and repoints the four path columns. No schema change, no log
table: running it the other way (`--to disk`) is the rollback. Dry run unless `--write`.

**`--write` refuses to run unless Immich is in maintenance mode** (no API or job worker runs then, and a server that
starts meanwhile boots into maintenance mode too). For the run it also holds upstream's maintenance-operation
advisory lock, so a server starting outside maintenance mode waits for it. `--force` skips the maintenance-mode check
(not the lock) with a loud warning; use it only when every server process is stopped some other way.

Recommended: run it as a one-off Kubernetes `Job` from the server image, with the same env and volumes as the server,
while the server Deployment is scaled to 0:

```sh
kubectl scale deploy/immich-server --replicas=0
# the Job's command:
immich-admin enable-maintenance-mode
immich-admin migrate-storage --to s3                      # dry run: counts per column, sample paths
immich-admin migrate-storage --to s3 --write              # copy, verify, update rows; sources kept
immich-admin migrate-storage --to s3 --write --delete-source --concurrency 8
immich-admin disable-maintenance-mode
# then
kubectl scale deploy/immich-server --replicas=1
```

`immich-admin migrate-storage --to disk --write` moves files back to the media location (the rollback). Set
`IMMICH_STORAGE_BACKEND=disk` first (keep `IMMICH_S3_BUCKET` so leftover keys stay readable): while new files of the
folders being moved back are still configured to go to S3, the command prints a loud warning before and after.

`--folders` defaults to `IMMICH_S3_FOLDERS` (to S3) or every S3-capable folder (to disk); migrating a folder to S3
that is not in `IMMICH_S3_FOLDERS` is refused. Per file: a missing source is skipped. The copy is hashed (SHA1) while
it streams and then read back and hashed; an original must match `asset.checksum` both times, any other file (sidecar,
thumbnail, encoded video, profile image) must read back as what was sent. An existing target is adopted only on the
same terms — never on its size alone, so a stale copy of a since-edited sidecar is not — and is never overwritten.
Nothing is repointed or deleted until the copy is verified; the row is updated only if it still holds the old path,
and `--delete-source` deletes a source only after that. Copies to S3 get a content type; originals moved to disk get
their asset's `fileModifiedAt` as mtime. `IMMICH_MEDIA_LOCATION` may end in `/`. External-library files are never
moved. Re-running is safe.

## Upstream files touched (25 server files + `server/package.json` + `pnpm-lock.yaml`)

Every hunk is marked `fork:`. See [`fork/ownership.yml`](fork/ownership.yml) for the same list in machine-readable
form; `fork/check-surface.sh` verifies the branch touches nothing else.

| File | Why |
| --- | --- |
| `server/package.json`, `pnpm-lock.yaml` | AWS SDK v3: `client-s3`, `lib-storage`, `s3-request-presigner` |
| `server/src/dtos/env.dto.ts` | spread of `S3EnvSchemaExtension` |
| `server/src/repositories/config.repository.ts` | `EnvData.storage` gains the parsed S3 settings |
| `server/test/repositories/config.repository.mock.ts` | S3 defaults; `storage` overrides merge |
| `server/src/services/base.service.ts` | lazy `backendMedia` helper on every service |
| `server/src/services/storage.service.ts` | backend registry set up at bootstrap; `FileDelete` goes through `backendMedia.deleteFile` |
| `server/src/commands/index.ts` | registers `migrate-storage` |
| `server/src/utils/file.ts` | `sendFile` writes redirect/stream/416 responses; abort on client close |
| `server/src/controllers/asset-media.controller.ts` | `Range` forwarded to original/playback; thumbnail accepts backend responses |
| `server/src/services/asset-media.service.ts` | serve via backend; move new uploads to S3 |
| `server/src/services/asset-file.service.ts` | asset file download via backend |
| `server/src/services/person.service.ts` | person thumbnail via backend; key delete |
| `server/src/services/user.service.ts` | profile image persist/serve; S3 prefixes on user delete |
| `server/src/services/auth.service.ts` | OAuth profile picture persisted |
| `server/src/services/download.service.ts` | zip archives read S3 originals lazily |
| `server/src/repositories/storage.repository.ts` | serialized zip appends, stream entries |
| `server/src/services/media.service.ts` | stage originals for sharp/ffmpeg; persist generated files per folder |
| `server/src/services/metadata.service.ts` | exiftool on staged files; sidecar check/write and motion video via backend |
| `server/src/services/transcoding.service.ts` | HLS session input staged once |
| `server/src/services/notification.service.ts` | email attachments staged |
| `server/src/services/asset.service.ts` | sidecar copy across backends |
| `server/src/repositories/machine-learning.repository.ts` | ML image payload read from S3 for a key |
| `server/src/cores/storage.core.ts` | key moves delegated to `moveS3File`; key-aware path predicates |
| `server/src/services/storage-template.service.ts` | template root and destination check in the original's backend |
| `server/src/services/job.service.ts` | integrity jobs (report deletion included) skipped with S3 |
| `server/src/services/integrity.service.ts` | per-report delete endpoint refused with S3 |

Fork-owned (new) files: `FORK.md`, `fork/`, `.github/workflows/s3-image.yml`, `server/src/s3/**` (backends,
registry, config, media server, key helpers, S3 moves, template helpers, zip helpers, checksum and staging helpers,
migration + command, specs), `server/test/s3/` (`garage.sh`, the integration gate).

| Gallery source | Here |
| --- | --- |
| `server/src/interfaces/storage-backend.interface.ts` | `server/src/s3/storage-backend.interface.ts` |
| `server/src/backends/{disk,s3}-storage.backend.ts` (+ specs) | `server/src/s3/{disk,s3}-storage.backend.ts` |
| `server/src/gallery/utils/{storage-backends,storage-keys,s3-key,s3-file-move,s3-job-skip,storage-template-s3,backend-media-server}.ts` | `server/src/s3/` (same names) |
| `server/src/utils/file.ts` (redirect/stream responses) | `server/src/s3/media-response.ts` |
| `server/src/repositories/storage.repository.ts` (#400), `LazyS3Readable` | `server/src/s3/zip.ts` |
| `server/src/services/storage-migration.service.ts` | `server/src/s3/storage-migration{,.command}.ts` (rewritten, no queue/table) |

## Not ported (and why)

- **Database backups to S3** (`backup-store.ts`, `database-backup.service.ts`): backups stay on disk by design here;
  porting it would rewrite upstream's backup service.
- **Gallery's storage-migration queue, admin API/UI and `storage_migration_log` table**: replaced by the one-shot
  `migrate-storage` command, which needs no schema change and no OpenAPI/web changes.
- **`StorageTemplateS3State` gate** (`isManualOnlyTemplateMove`): protects Gallery installs that had S3 files before
  template support; a fresh fork has none.
- **`s3Storage` server feature flag**: would change the OpenAPI spec and generated SDKs.
- **S3 storage-usage accounting**: Gallery-only admin feature (needs tables).
- **Upload error-path reordering** (Gallery #569): replaced by keeping a failed S3 upload on disk (see Design), so
  the move never makes upstream's cleanup remove the asset row.
- **Gallery features with their own S3 handling** (video trim, data-saver video, spatial scenes, video faces, shared
  spaces): not part of upstream Immich.

## Tests

- `server/src/s3/**/*.spec.ts`: ported Gallery unit specs (backends, keys, S3 moves, template helpers, job skip)
  plus fork specs (env parsing, per-folder registry, service behavior with S3 originals, zip, migration).
- Integration against a real S3 server, no Docker: `server/test/s3/garage.sh start` launches a throwaway single-node
  Garage (`brew install garage`, or a release binary) and prints `IMMICH_TEST_S3_*`; with those exported,
  `s3-storage.backend.integration.spec.ts` and the Garage half of `storage-migration.spec.ts` run. Without them they
  are skipped — unless `IMMICH_TEST_S3_REQUIRED=1`, which CI sets: then they fail.

```sh
cd server
eval "$(test/s3/garage.sh start)"
export IMMICH_TEST_S3_REQUIRED=1
pnpm run check && pnpm run lint && pnpm test --run
test/s3/garage.sh stop
```

CI (`s3-image.yml`, every action pinned to a commit SHA) runs `fork/check-surface.sh`, format, lint, typecheck, the
upstream metadata and telemetry medium tests with disposable Postgres, the S3 specs and the
whole unit suite with Garage (`IMMICH_TEST_S3_REQUIRED=1`) before building the image.

## Rebase procedure (new upstream release)

1. `git fetch upstream --tags && git switch s3 && git switch -c rebase/vX.Y.Z`
2. `git rebase --onto vX.Y.Z v3.4.3` (use the previous base tag from `fork/ownership.yml`). Resolve conflicts hunk by
   hunk — every fork hunk is a `fork:` comment plus a few lines; the logic lives in `server/src/s3/`.
   For `pnpm-lock.yaml` take upstream's version and re-run `pnpm --filter immich... install`.
3. Re-audit new upstream code that reads or serves stored paths (`grep -rn "originalPath\|ImmichFileResponse\|
   storageRepository\.\(readFile\|stat\|unlink\|copyFile\)" server/src/services`): any new file read must go
   through `this.backendMedia` (stage, serve, delete) or it will break for S3 keys.
4. Update `base_tag`/`base_commit` in `fork/ownership.yml`, then `fork/check-surface.sh` (must pass).
5. Run the test block above (Garage) and `pnpm run lint`, `pnpm run check`, `pnpm run format`.
6. Merge into `s3`, push, then tag `vX.Y.Z-s3.1` → CI pushes `ghcr.io/dubnubdubnub/immich-server-s3:vX.Y.Z-s3.1`.

Never publish a GitHub Release on this fork (upstream's `docker.yml` would run); tags alone trigger the S3 build.
