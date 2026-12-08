#!/usr/bin/env bash
# One-time, fast-forward promotion. No commits, force pushes, or paid services.
set -euo pipefail

: "${GITHUB_REPOSITORY:?}"
: "${PROMOTION_SHA:?}"
: "${EXPECTED_MASTER:?}"
: "${FEATURE_SHA:?}"
: "${NOT_BEFORE_EPOCH:?}"

fail() { printf '%s\n' "$*" >&2; exit 1; }

[[ "$GITHUB_REPOSITORY" == 'sahilnarula925/log-intelligence-platform' ]] || fail 'Unexpected repository.'
for oid in "$PROMOTION_SHA" "$EXPECTED_MASTER" "$FEATURE_SHA"; do
  [[ "$oid" =~ ^[0-9a-f]{40}$ ]] || fail 'Invalid commit ID.'
done
[[ "$NOT_BEFORE_EPOCH" =~ ^[0-9]{10}$ ]] || fail 'Invalid earliest execution time.'
(( $(date -u +%s) >= NOT_BEFORE_EPOCH )) || fail 'The requested push time has not arrived.'

# Fail closed if repository visibility changes; this job uses a free standard
# hosted runner only in the verified public-repository configuration.
private=$(gh api "repos/$GITHUB_REPOSITORY" --jq '.private')
[[ "$private" == 'false' ]] || fail 'Repository is no longer public; refusing promotion.'
[[ "$(git rev-parse HEAD)" == "$PROMOTION_SHA" ]] || fail 'Checkout does not match the scheduled commit.'

git fetch --no-tags origin refs/heads/master:refs/remotes/origin/master
current=$(git rev-parse refs/remotes/origin/master)
if [[ "$current" == "$PROMOTION_SHA" ]]; then
  printf '%s\n' 'Master already contains this exact scheduled update.'
  exit 0
fi
[[ "$current" == "$EXPECTED_MASTER" ]] || fail 'Master changed since scheduling; manual review is required.'
git merge-base --is-ancestor "$FEATURE_SHA" "$PROMOTION_SHA" || fail 'Scheduled commit does not contain the intended features.'
git merge-base --is-ancestor "$EXPECTED_MASTER" "$PROMOTION_SHA" || fail 'Update would not be a fast-forward.'
git diff --quiet "$EXPECTED_MASTER" "$PROMOTION_SHA" -- .github/workflows || fail 'Workflow files differ from the approved scheduler setup.'

conclusion=$(gh api "repos/$GITHUB_REPOSITORY/actions/workflows/tests.yml/runs?head_sha=$PROMOTION_SHA&event=push&per_page=10" \
  --jq '.workflow_runs[0].conclusion // "pending"')
[[ "$conclusion" == 'success' ]] || fail "Regression tests are not successful: $conclusion"

# A concurrent, divergent update is rejected by git; never overwrite history.
git push origin "$PROMOTION_SHA:refs/heads/master"
printf '%s\n' "Updated master to $PROMOTION_SHA. Existing commit authors and dates are unchanged."
