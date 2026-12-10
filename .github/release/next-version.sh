#!/usr/bin/env bash
# Prints the version to release for a commit on main, or nothing if it is already released
# or changes only .github, which the published module does not contain.
# The bump is the largest that any pull request merged since the last release asks for, by
# its Conventional Commits title: feat is a minor version, a breaking change (type! or a
# BREAKING CHANGE footer) is a major one from v1 and a minor one before, anything else a patch.
set -euo pipefail

target=${1:-HEAD}
semver='^v[0-9]+\.[0-9]+\.[0-9]+$'

if git tag --points-at "$target" | grep -Eq "$semver"; then
  exit 0
fi

last=$(git tag --merged "$target" | grep -E "$semver" | sort -V | tail -n 1 || true)
range=$target
if [ -n "$last" ]; then
  range=$last..$target
  if git diff --quiet "$last" "$target" -- . ':!.github'; then
    exit 0
  fi
fi
last=${last:-v0.0.0}

bump=patch
while IFS= read -r -d '' commit; do
  commit=${commit#$'\n'}
  subject=${commit%%$'\n'*}
  body=${commit#*$'\n'}
  title=$subject
  # A merge commit's subject names the branch; GitHub puts the pull request's title below it.
  if [[ $subject == "Merge pull request #"* ]]; then
    title=${body%%$'\n'*}
  fi
  if [[ $title =~ ^[a-z]+(\([^\)]*\))?!: ]] || grep -q '^BREAKING[ -]CHANGE:' <<<"$body"; then
    bump=breaking
    break
  fi
  if [[ $title =~ ^feat(\([^\)]*\))?: ]]; then
    bump=minor
  fi
done < <(git log --first-parent --format='%s%n%b%x00' "$range")

IFS=. read -r major minor patch <<<"${last#v}"
case $bump in
  breaking)
    if [ "$major" -ge 1 ]; then
      major=$((major + 1)) minor=0 patch=0
    else
      minor=$((minor + 1)) patch=0
    fi
    ;;
  minor) minor=$((minor + 1)) patch=0 ;;
  patch) patch=$((patch + 1)) ;;
esac
echo "v$major.$minor.$patch"
