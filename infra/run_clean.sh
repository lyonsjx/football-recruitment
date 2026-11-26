#!/usr/bin/env bash
set -euo pipefail

project_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
image="football-recruitment-spark:3.5.9"
image_id="$(docker image inspect --format '{{.Id}}' "$image")"
code_commit="$(git -C "$project_dir" rev-parse HEAD)"
code_dirty=false
if [[ -n "$(git -C "$project_dir" status --porcelain)" ]]; then
  code_dirty=true
fi

mkdir -p "$project_dir/data/processed"

docker run --rm --pull=never \
  --network none \
  --hostname football-clean \
  --add-host football-clean:127.0.0.1 \
  --env SPARK_LOCAL_IP=127.0.0.1 \
  --env "FOOTBALL_CODE_COMMIT=$code_commit" \
  --env "FOOTBALL_CODE_DIRTY=$code_dirty" \
  --env "FOOTBALL_IMAGE_REF=$image" \
  --env "FOOTBALL_IMAGE_ID=$image_id" \
  --mount "type=bind,source=${project_dir},target=/workspace,readonly" \
  --mount "type=bind,source=${project_dir}/data/processed,target=/workspace/data/processed" \
  --workdir /workspace \
  --entrypoint /opt/spark/bin/spark-submit \
  "$image" \
  --master 'local[2]' \
  /workspace/src/clean_players.py "$@"
