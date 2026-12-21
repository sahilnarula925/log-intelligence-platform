#!/usr/bin/env bash
# Publish the tested feature diff as a new commit at the actual release time.
set -euo pipefail
: "${GITHUB_REPOSITORY:?}"
: "${GITHUB_SHA:?}"
: "${SOURCE_SHA:?}"
: "${SOURCE_BASE:?}"
: "${NOT_BEFORE_EPOCH:?}"
fail() { printf '%s\n' "$*" >&2; exit 1; }
[[ "$GITHUB_REPOSITORY" == sahilnarula925/log-intelligence-platform ]] || fail 'Unexpected repository.'
for oid in "$GITHUB_SHA" "$SOURCE_SHA" "$SOURCE_BASE"; do
  [[ "$oid" =~ ^[0-9a-f]{40}$ ]] || fail 'Invalid commit ID.'
done
[[ "$NOT_BEFORE_EPOCH" =~ ^[0-9]{10}$ ]] || fail 'Invalid release time.'
(( $(date -u +%s) >= NOT_BEFORE_EPOCH )) || fail 'The requested release time has not arrived.'
[[ "$(gh api "repos/$GITHUB_REPOSITORY" --jq '.private')" == false ]] || fail 'Repository must remain public.'
git fetch --no-tags origin refs/heads/master:refs/remotes/origin/master
git fetch --no-tags origin "$SOURCE_SHA"
current=$(git rev-parse refs/remotes/origin/master)
git merge-base --is-ancestor "$GITHUB_SHA" "$current" || fail 'Master no longer contains the approved release setup.'
git diff --quiet "$GITHUB_SHA" "$current" -- .github || fail 'Release infrastructure changed; manual review required.'
[[ "$(git rev-parse "$SOURCE_SHA^")" == "$SOURCE_BASE" ]] || fail 'Unexpected source parent.'
git diff --quiet "$SOURCE_BASE" "$SOURCE_SHA" -- .github || fail 'Feature release cannot alter release infrastructure.'
paths=(. ':(exclude).github')
if git diff --quiet "$current" "$SOURCE_SHA" -- "${paths[@]}"; then
  printf '%s\n' 'Feature is already published; no duplicate commit created.'
  exit 0
fi
git diff --quiet "$current" "$SOURCE_BASE" -- "${paths[@]}" || fail 'Application changed or previous release is missing; refusing publication.'
conclusion=$(gh api "repos/$GITHUB_REPOSITORY/actions/workflows/tests.yml/runs?head_sha=$SOURCE_SHA&event=push&per_page=10" --jq '.workflow_runs[0].conclusion // "pending"')
[[ "$conclusion" == success ]] || fail "Source regression tests are not successful: $conclusion"
git checkout --detach "$current"
git diff --binary "$SOURCE_BASE" "$SOURCE_SHA" -- "${paths[@]}" | git apply --index
git diff --cached --check
git diff --cached --quiet && fail 'Release has no changes.'
message=$(git log -1 --format=%s "$SOURCE_SHA")
# Use the real current time for both dates, with the owner's local timezone.
unset GIT_AUTHOR_DATE GIT_COMMITTER_DATE GIT_AUTHOR_NAME GIT_AUTHOR_EMAIL GIT_COMMITTER_NAME GIT_COMMITTER_EMAIL
export TZ=America/New_York
git -c user.name='Sahil Narula' -c user.email='sahilnarula925@gmail.com' commit -m "$message"
git diff --quiet HEAD "$SOURCE_SHA" -- "${paths[@]}" || fail 'Published application differs from the tested source.'
git push origin HEAD:refs/heads/master
printf 'Published %s: %s\n' "$(git rev-parse HEAD)" "$message"
# Token-created pushes do not automatically trigger push workflows.
gh workflow run tests.yml --repo "$GITHUB_REPOSITORY" --ref master
