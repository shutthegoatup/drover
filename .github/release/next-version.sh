#!/usr/bin/env bash
# Prints the version to release for a commit on main, or nothing if a release already
# contains it or it changes only what the published module leaves out.
# The bump is the largest that any pull request merged since the last release asks for, by
# its Conventional Commits title: feat is a minor version, a breaking change (type!:, or a new
# migration that older drovers refuse) a minor one before v1, anything else a patch. From v1 a breaking change needs a new module path,
# so it is refused rather than tagged.
set -euo pipefail

target=${1:-HEAD}
semver='^v[0-9]+\.[0-9]+\.[0-9]+$'

# An older commit's run can finish after a newer one has released it.
if [ -n "$(git tag --contains "$target" | grep -E "$semver" || true)" ]; then
  exit 0
fi

last=$(git tag --merged "$target" | grep -E "$semver" | sort -V | tail -n 1 || true)
range=$target
if [ -n "$last" ]; then
  range=$last..$target
  # The published module leaves out .github and every directory that is a module of its own.
  outside=(':!.github')
  while IFS= read -r mod; do
    outside+=(":!$(dirname "$mod")")
  done < <(git ls-tree -r --name-only "$target" | grep '/go\.mod$' || true)
  if git diff --quiet "$last" "$target" -- . "${outside[@]}"; then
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
  if [[ $title =~ ^[a-z]+(\([^\)]*\))?!: ]]; then
    bump=breaking
    break
  fi
  if [[ $title =~ ^feat(\([^\)]*\))?: ]]; then
    bump=minor
  fi
done < <(git log --first-parent --format='%s%n%b%x00' "$range")

# A migration that the last release cannot run against breaks a deploy that runs it beside
# this one. One that only shuts out older releases does not.
if [ "$bump" != breaking ] && [ "$range" != "$target" ]; then
  known=$("$(dirname "$0")/known-versions.sh" "${range%%..*}")
  while IFS= read -r file; do
    first=$(git show "$target:$file" | sed -n 1p)
    if [[ $first =~ ^--\ drover:requires\ ([0-9]+)$ ]] && [ "${BASH_REMATCH[1]}" -gt "$known" ]; then
      bump=breaking
    fi
  done < <(git diff --no-renames --name-only --diff-filter=A "$range" -- 'migrations/*.up.sql')
fi

IFS=. read -r major minor patch <<<"${last#v}"
case $bump in
  breaking)
    if [ "$major" -ge 1 ]; then
      echo "a breaking change after $last needs the module path to end in /v$((major + 1))" >&2
      exit 1
    fi
    minor=$((minor + 1)) patch=0
    ;;
  minor) minor=$((minor + 1)) patch=0 ;;
  patch) patch=$((patch + 1)) ;;
esac
echo "v$major.$minor.$patch"
