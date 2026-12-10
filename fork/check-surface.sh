#!/usr/bin/env bash
# Fork-only: lists every file the fork changes relative to its upstream base and fails if one is not declared in
# fork/ownership.yml (owned globs or extended paths). Read-only; run from the repo root after a rebase:
#
#   fork/check-surface.sh [base-ref]     # default: base_tag from fork/ownership.yml (must be base_commit)
#
# Also run in CI (.github/workflows/s3-image.yml) before anything is built. Needs the base commit in the clone
# (a full-history checkout).
set -euo pipefail

cd "$(git rev-parse --show-toplevel)"
OWNERSHIP=fork/ownership.yml
BASE_TAG=$(sed -n 's/^  base_tag: *//p' "$OWNERSHIP")
BASE_COMMIT=$(sed -n 's/^  base_commit: *//p' "$OWNERSHIP")

if [[ -n "${1:-}" ]]; then
  BASE=$1
elif git rev-parse -q --verify "refs/tags/${BASE_TAG}^{commit}" >/dev/null; then
  tagged=$(git rev-parse "refs/tags/${BASE_TAG}^{commit}")
  if [[ "$tagged" != "$BASE_COMMIT" ]]; then
    echo "ERROR: tag $BASE_TAG is $tagged, but fork/ownership.yml says base_commit $BASE_COMMIT" >&2
    exit 1
  fi
  BASE=$BASE_TAG
elif git cat-file -e "${BASE_COMMIT}^{commit}" 2>/dev/null; then
  BASE=$BASE_COMMIT
else
  echo "ERROR: neither tag $BASE_TAG nor commit $BASE_COMMIT is in this clone (fetch with full history and tags)" >&2
  exit 1
fi

declared_paths=$(sed -n 's/^    - path: *//p' "$OWNERSHIP")
owned_globs=$(awk '/^owned:/{f=1;next} /^[^ ]/{f=0} f && /^  - /{sub(/^  - /,""); print}' "$OWNERSHIP")

status=0
count=0
while IFS= read -r file; do
  [[ -z "$file" ]] && continue
  count=$((count + 1))
  ok=0
  while IFS= read -r glob; do
    [[ -z "$glob" ]] && continue
    # shellcheck disable=SC2053
    if [[ "$file" == $glob || "$file" == ${glob%/**}/* ]]; then ok=1; break; fi
  done <<<"$owned_globs"
  if [[ $ok -eq 0 ]] && grep -qxF "$file" <<<"$declared_paths"; then ok=1; fi
  if [[ $ok -eq 0 ]]; then
    echo "UNDECLARED: $file"
    status=1
  fi
done < <(git diff --name-only "$BASE"...HEAD)

upstream_touched=$(git diff --name-only "$BASE"...HEAD | grep -cxF -f <(echo "$declared_paths") || true)
echo "base=$BASE files_changed=$count upstream_files_extended=$upstream_touched"
exit $status
