#!/usr/bin/env bash
# Prints a version's section of CHANGELOG.md; fails if there is none.
#
#   ./scripts/release-notes.sh 0.1.0
set -euo pipefail
cd "$(dirname "$0")/.."
version=${1:?usage: release-notes.sh VERSION}
notes=$(awk -v heading="## [$version]" '
  index($0, heading) == 1 {found = 1; next}
  found && /^## \[/ {exit}
  found {print}' CHANGELOG.md)
if [[ -z "${notes//[[:space:]]/}" ]]; then
  echo "CHANGELOG.md has no section \"## [$version]\"" >&2
  exit 1
fi
printf '%s\n' "$notes"
