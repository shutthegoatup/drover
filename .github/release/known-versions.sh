#!/usr/bin/env bash
# Prints how many schema versions the drover at a commit knows: its up migrations, or, before
# migrations came in up and down pairs, its migration files.
set -euo pipefail
git ls-tree --name-only "$1" migrations/ | grep -E '\.sql$' | grep -cv '\.down\.sql$' || true
