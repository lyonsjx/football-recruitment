#!/usr/bin/env bash
set -euo pipefail

project_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

# Keep every lifecycle command scoped to the football project.
# Stop/start retains HDFS data. Never use down --volumes unless discarding it.
exec docker compose \
  --project-name football-recruitment \
  --file "$project_dir/infra/compose.yaml" \
  "$@"
