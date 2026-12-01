#!/usr/bin/env bash
# Build the directory-submission artifacts from a release ref (default HEAD):
#   - the `deploy` branch: the ref's tree without development files, committed on
#     top of the existing deploy history (source for Anthropic's plugin directory)
#   - dist/autonomous-library-agent-<version>.zip: the same tree for OpenAI's
#     plugin submission portal
# Pushing the branch is a separate, explicit step.
set -euo pipefail

ref=${1:-HEAD}
cd "$(git rev-parse --show-toplevel)"

version=$(git show "$ref:.claude-plugin/plugin.json" |
  python3 -c 'import json, sys; print(json.load(sys.stdin)["version"])')
development_paths=(
  AGENT-CONTRACT.md
  CHANGELOG.md
  CURRENT_STATUS.md
  docs/citation_provider_prd.md
  prompts
  scripts/release
  tests
)

scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
export GIT_INDEX_FILE="$scratch/index"
git read-tree "$ref"
git rm -r --cached --quiet -- "${development_paths[@]}"
tree=$(git write-tree)
unset GIT_INDEX_FILE

parent=()
for candidate in refs/heads/deploy refs/remotes/origin/deploy; do
  if git rev-parse --quiet --verify "$candidate" >/dev/null; then
    parent=(-p "$candidate")
    break
  fi
done
commit=$(git commit-tree "$tree" "${parent[@]}" \
  -m "release(deploy): v$version from $(git rev-parse --short "$ref")")
git update-ref refs/heads/deploy "$commit"

mkdir -p dist
archive="dist/autonomous-library-agent-$version.zip"
git archive --format=zip -o "$archive" "$commit"

echo "deploy -> $(git rev-parse --short "$commit") (v$version)"
echo "OpenAI upload -> $archive"
