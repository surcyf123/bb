#!/usr/bin/env bash
# Move our patches onto a new upstream bb release, check them, and publish a build.
#   scripts/fork-sync.sh              newest stable upstream release
#   scripts/fork-sync.sh <ref>        a specific upstream tag or branch
#   PUBLISH=1 scripts/fork-sync.sh    also push the branch and create the GitHub release
# Exit codes: 0 done or already current, 2 merge conflict, 3 checks failed.
# It never touches a server; deploying is a separate step.
set -euo pipefail

UPSTREAM=https://github.com/get-bb/bb
FORK=surcyf123/bb
BRANCH=fork
# Fails on macOS on unmodified upstream as well.
KNOWN_FAILURES='drops connections already upgraded over the local network|local-network-provider\.test\.ts'

cd "$(git rev-parse --show-toplevel)"
git fetch -q origin "$BRANCH"
# Only version tags: upstream moves desktop-latest and desktop-nightly.
git fetch -q --no-tags "$UPSTREAM" '+refs/heads/main:refs/remotes/upstream/main' 'refs/tags/desktop-v*:refs/tags/desktop-v*'
target=${1:-$(git tag -l 'desktop-v[0-9]*' --sort=-v:refname | sed -nE '/^desktop-v[0-9.]+$/{p;q;}')}

if [ -z "${1:-}" ] && git merge-base --is-ancestor "$target" "origin/$BRANCH"; then
  echo "already on $target"
  exit 0
fi

work=$(mktemp -d)/bb
git worktree add -q --detach "$work" "origin/$BRANCH"
cd "$work"
echo "merging $target in $work"
if ! git merge -q --no-edit "$target"; then
  echo "CONFLICT, resolve in $work:"
  git diff --name-only --diff-filter=U
  exit 2
fi

# Our shared login pool wraps the account pool's old plugin API. Remove this pin,
# and the matching line in turn-failed-retry.test.ts, once the wrapper is ported.
if ! git diff --quiet "origin/$BRANCH" -- plugins/account-pool; then
  git rm -rqf --ignore-unmatch plugins/account-pool
  git checkout -q "origin/$BRANCH" -- plugins/account-pool
  git commit -q --amend --no-edit
fi

pnpm install --no-frozen-lockfile >/dev/null
# The server tests load the built plugins.
pnpm build >/dev/null || { echo "build FAILED in $work"; exit 3; }
pnpm exec turbo run typecheck --filter=@bb/db --filter=@bb/server --filter=@bb/app --filter=@bb/cli ||
  { echo "typecheck FAILED in $work"; exit 3; }
for pkg in @bb/db @bb/server-contract @bb/server bb-plugin-provider-claude-code; do
  log=$(mktemp)
  if ! NO_COLOR=1 pnpm --filter "$pkg" test >"$log" 2>&1; then
    failed=$(grep -a '^ *FAIL ' "$log" | grep -avE "$KNOWN_FAILURES" | sort -u || true)
    if [ -n "$failed" ] || ! grep -qa '^ *FAIL ' "$log"; then
      printf '%s tests FAILED in %s (log %s)\n%s\n' "$pkg" "$work" "$log" "$failed"
      exit 3
    fi
  fi
  echo "$pkg tests ok"
done

cd packages/bb-app
version=$(node -p 'require("./package.json").version')
tarball=$PWD/$(npm pack --silent | tail -n 1)
pnpm smoke:tarball >/dev/null || { echo "packaged app FAILED to boot in $work"; exit 3; }
echo "built $tarball"
shasum -a 256 "$tarball"

if [ "${PUBLISH:-}" = 1 ]; then
  n=1
  while git rev-parse -q --verify "refs/tags/bb-$version-mm.$n" >/dev/null; do n=$((n + 1)); done
  tag=bb-$version-mm.$n
  git tag "$tag"
  git push -q origin "HEAD:refs/heads/$BRANCH" "refs/tags/$tag"
  gh release create "$tag" "$tarball" -R "$FORK" --title "$tag" --notes "Our patches on $target. Not deployed."
fi
