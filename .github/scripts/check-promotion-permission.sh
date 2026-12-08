#!/usr/bin/env bash
# Verify the short-lived token can fast-forward an existing scratch branch.
set -euo pipefail
: "${EXPECTED_MASTER:?}"
: "${GITHUB_SHA:?}"
: "${GITHUB_REPOSITORY:?}"
: "${GITHUB_RUN_ID:?}"
: "${GITHUB_RUN_ATTEMPT:?}"
[[ "$GITHUB_REPOSITORY" == 'sahilnarula925/log-intelligence-platform' ]]
[[ "$EXPECTED_MASTER" =~ ^[0-9a-f]{40}$ ]]
[[ "$GITHUB_SHA" =~ ^[0-9a-f]{40}$ ]]
[[ "$GITHUB_RUN_ID" =~ ^[0-9]+$ ]]
[[ "$GITHUB_RUN_ATTEMPT" =~ ^[0-9]+$ ]]
[[ "$(gh api "repos/$GITHUB_REPOSITORY" --jq '.private')" == false ]]
git fetch --no-tags origin refs/heads/master:refs/remotes/origin/master
[[ "$(git rev-parse refs/remotes/origin/master)" == "$EXPECTED_MASTER" ]]
git merge-base --is-ancestor "$EXPECTED_MASTER" "$GITHUB_SHA"
git diff --quiet "$EXPECTED_MASTER" "$GITHUB_SHA" -- .github/workflows

scratch="verification/delayed-$GITHUB_RUN_ID-$GITHUB_RUN_ATTEMPT"
[[ -z "$(git ls-remote --heads origin "refs/heads/$scratch")" ]]
created=false
cleanup() {
  if [[ "$created" == true ]]; then git push origin ":refs/heads/$scratch"; fi
}
trap cleanup EXIT
git push origin "$EXPECTED_MASTER:refs/heads/$scratch"
created=true
git push origin "$GITHUB_SHA:refs/heads/$scratch"
git push origin ":refs/heads/$scratch"
created=false
printf '%s\n' 'Permission check passed. Temporary branch removed; master was not modified.'
