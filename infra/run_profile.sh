#!/usr/bin/env bash
set -euo pipefail

project_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

docker run --rm --pull=never \
  --network none \
  --hostname football-profile \
  --add-host football-profile:127.0.0.1 \
  --env SPARK_LOCAL_IP=127.0.0.1 \
  --mount "type=bind,source=${project_dir},target=/workspace,readonly" \
  --workdir /workspace \
  --entrypoint /opt/spark/bin/spark-submit \
  football-recruitment-spark:3.5.9 \
  --master 'local[2]' \
  /workspace/src/profile_players.py
