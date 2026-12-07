#!/usr/bin/env bash
# End to end smoke test: start the stack, wait for data to reach Gold, fail if any table is empty.
set -euo pipefail

TIMEOUT_SECONDS="${TIMEOUT_SECONDS:-600}"
docker compose up -d --build

deadline=$((SECONDS + TIMEOUT_SECONDS))
while (( SECONDS < deadline )); do
  sleep 60
  out="$(docker compose run --rm inspect 2>/dev/null | grep '^== ' || true)"
  echo "$out"
  if [[ -n "$out" ]] && ! grep -qE 'not created yet|: 0 rows' <<< "$out"; then
    echo "Smoke test passed: every table has data."
    exit 0
  fi
done

echo "Smoke test failed: some tables are still empty after ${TIMEOUT_SECONDS}s."
docker compose logs --tail 100 spark bridge duck-sim
exit 1
