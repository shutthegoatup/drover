#!/usr/bin/env bash
# Prints the top of the release notes for a commit on main: the breaking changes merged since
# the last release, each with the "BREAKING CHANGE:" paragraph of its pull request's
# description, and whether the schema changed. GitHub's generated list of pull requests
# follows it. Reading descriptions needs gh and GH_TOKEN; without them only titles are listed.
set -euo pipefail

target=${1:-HEAD}
semver='^v[0-9]+\.[0-9]+\.[0-9]+$'
last=$(git tag --merged "$target" | grep -E "$semver" | sort -V | tail -n 1 || true)
range=$target
if [ -n "$last" ]; then
  range=$last..$target
fi

# The paragraph that starts with "BREAKING CHANGE:", without the marker.
breaking_paragraph() {
  awk '
    /^BREAKING[ -]CHANGE:/ { on = 1; sub(/^BREAKING[ -]CHANGE:[ \t]*/, "") }
    on && /^[ \t]*$/ { exit }
    on { print }
  ' | tr -d '\r'
}

breaking=
while IFS= read -r -d '' commit; do
  commit=${commit#$'\n'}
  subject=${commit%%$'\n'*}
  body=${commit#*$'\n'}
  title=$subject number=
  if [[ $subject =~ ^Merge\ pull\ request\ \#([0-9]+) ]]; then
    number=${BASH_REMATCH[1]}
    title=${body%%$'\n'*}
  elif [[ $subject =~ \ \(\#([0-9]+)\)$ ]]; then
    number=${BASH_REMATCH[1]}
    title=${subject% (#*}
  fi
  detail=$(breaking_paragraph <<<"$body")
  if [ -n "$number" ] && [ -n "${GH_TOKEN:-}" ]; then
    description=$(gh pr view "$number" --json body --jq .body 2>/dev/null || true)
    detail=${detail:-$(breaking_paragraph <<<"$description")}
  fi
  if [[ $title =~ ^[a-z]+(\([^\)]*\))?!: ]] || [ -n "$detail" ]; then
    breaking+="- ${title}${number:+ (#$number)}"$'\n'
    if [ -n "$detail" ]; then
      breaking+=$(sed 's/^/  /' <<<"$detail")$'\n'
    fi
  fi
done < <(git log --first-parent --format='%s%n%b%x00' "$range")

if [ -n "$breaking" ]; then
  printf '## Breaking changes\n\n%s\n' "$breaking"
fi
if [ -n "$last" ] && ! git diff --quiet "$last" "$target" -- migrations/; then
  printf '## Schema\n\nThis release changes the schema: run `Client.Migrate` before it starts.\n\n'
fi
