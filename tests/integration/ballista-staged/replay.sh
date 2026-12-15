#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../../.."

harness=tests/integration/ballista-staged
evidence="${1:?Give a new absolute evidence directory outside the checkout}"
case "$evidence" in
  "$PWD"/*|"$PWD"|/*/../*|/*/..) exit 2 ;;
  /*) ;;
  *) exit 2 ;;
esac
# Stop proof has authority only over an explicitly local developer Docker daemon.
[[ -z "${DOCKER_HOST:-}" && "$(docker context inspect --format '{{.Endpoints.docker.Host}}')" == unix:///* ]]
mkdir -m 700 "$evidence"
scratch=$(mktemp -d /tmp/foundry-ballista-p5.XXXXXXXX)
scratch=$(cd "$scratch" && pwd -P)
prefix="foundry-p5-$(basename "$scratch" | cut -d. -f2 | tr '[:upper:]' '[:lower:]')"
security=(--cap-drop ALL --security-opt no-new-privileges --label "mdn.fixture=$prefix")
scheduler=ghcr.io/apache/datafusion-ballista-scheduler@sha256:1e77b7a494f20f8f2ddfae469b9dd03076487c922fe9048c3a4a65008028420a
executor=ghcr.io/apache/datafusion-ballista-executor@sha256:d18f72d1bc3db301eeb9a69140f2dd28282a48e5bbcce8ad6235c3a4cc6b4e3e
postgres=postgres@sha256:3b0cda93be7c8dba2ed484d19393d93845dc3dafb88973e248ba8e6d99d784e1
client="$prefix-client"
dependencies="$prefix-dependencies"
executors=(executor-1 executor-2 executor-3)
cleanup() {
  local outcome=$? cleanup_failed=0
  trap - EXIT
  for role in stop-client stop-executor stop-scheduler dependencies client "${executors[@]}" scheduler pg; do
    if [[ "$(docker inspect --format '{{index .Config.Labels "mdn.fixture"}}' "$prefix-$role" 2>/dev/null || true)" == "$prefix" ]]; then
      docker logs "$prefix-$role" > "$evidence/$role.log" 2>&1 || true
      if [[ "$(docker inspect --format '{{.State.Paused}}' "$prefix-$role")" == true ]]; then
        docker unpause "$prefix-$role" || cleanup_failed=1
      fi
      docker rm -fv "$prefix-$role" || cleanup_failed=1
    fi
  done
  local network
  for network in "$prefix-stop" "$prefix"; do
    if [[ "$(docker network inspect --format '{{index .Labels "mdn.fixture"}}' "$network" 2>/dev/null || true)" == "$prefix" ]]; then
      docker network rm "$network" || cleanup_failed=1
    fi
  done
  if docker image inspect "$client" >/dev/null 2>&1; then docker image rm "$client" || cleanup_failed=1; fi
  if docker image inspect "$dependencies" >/dev/null 2>&1; then docker image rm "$dependencies" || cleanup_failed=1; fi
  chmod -R u+w "$scratch" && rm -rf "$scratch" || cleanup_failed=1
  local containers networks
  containers=$(docker ps -a --filter "label=mdn.fixture=$prefix" --format '{{.Names}}') || cleanup_failed=1
  networks=$(docker network ls --filter "label=mdn.fixture=$prefix" --format '{{.Name}}') || cleanup_failed=1
  printf 'containers=%s\nnetworks=%s\nscratch_exists=%s\n' "$containers" "$networks" "$([[ -e "$scratch" ]] && echo yes || echo no)"
  if [[ -n "$containers$networks" || "$cleanup_failed" != 0 ]]; then outcome=1; fi
  exit "$outcome"
}
trap 'cleanup > "$evidence/cleanup.txt" 2>&1' EXIT

git rev-parse HEAD > "$evidence/head.txt"
git status --short > "$evidence/worktree.txt"
mkdir "$scratch/build" "$scratch/node" "$scratch/inputs" "$scratch/stop-inputs"
cp "$harness/"{Dockerfile,client.py,requirements.txt} "$scratch/build"
cp package.json package-lock.json .npmrc "$scratch/node"
cp "$harness/Dockerfile.dependencies" "$scratch/node/Dockerfile"
ballista_source=https://raw.githubusercontent.com/apache/datafusion-ballista/40a6197aa10cc899f540b6160a6a8b46aff745a7
datafusion_source=https://raw.githubusercontent.com/apache/datafusion/7e7ae72a820e2bf87da1205b96639fba334ed2f7
curl -fsSL "$ballista_source/ballista/core/proto/ballista.proto" -o "$scratch/build/ballista.proto"
curl -fsSL "$datafusion_source/datafusion/proto-models/proto/datafusion.proto" -o "$scratch/build/upstream.proto"
curl -fsSL "$datafusion_source/datafusion/proto-common/proto/datafusion_common.proto" -o "$scratch/build/datafusion_common.proto"
(
  cd "$scratch/build"
  printf '%s\n' \
    '87a4d57d461861a9e2bca348cb85b3c178e03b99733d1486fda614d65368b88f  ballista.proto' \
    '8caac5360859e89f4d045716172e62375b373a8e91a1e6ff7d5475e9f9b4f8b5  upstream.proto' \
    'bdcc682d929df2b16d5cc7c064887b526841df24cb4fc8ecb37bb0d1e3e984be  datafusion_common.proto' |
    shasum -a 256 -c -
  sed 's|datafusion/proto-common/proto/datafusion_common.proto|datafusion_common.proto|' upstream.proto > datafusion.proto
  rm upstream.proto
) > "$evidence/protos.txt"
docker build --tag "$client" "$scratch/build" > "$evidence/client-build.log" 2>&1
docker build --tag "$dependencies" "$scratch/node" > "$evidence/dependencies-build.log" 2>&1
CARGO_PROFILE_DEV_DEBUG=0 CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=4 \
  cargo build --locked --manifest-path kernel/Cargo.toml --bin eigos-input-snapshot > "$evidence/native-build.log" 2>&1
# Cargo wrappers may put target/debug in an evictable cache. Keep this fixture's binary until cleanup.
cp "$PWD/kernel/target/debug/eigos-input-snapshot" "$scratch/eigos-input-snapshot"

docker network create --internal --driver bridge --label "mdn.fixture=$prefix" "$prefix"
mount=(--mount "type=bind,src=$scratch/inputs,dst=/inputs,readonly")
docker run -d --platform linux/amd64 --name "$prefix-scheduler" --network "$prefix" --network-alias scheduler \
  "${security[@]}" "${mount[@]}" --cpus 1 --memory 768m --memory-swap 768m --pids-limit 128 "$scheduler" \
  --external-host scheduler --scheduler-policy push-staged --task-distribution round-robin --min-ready-executors 3 \
  --finished-job-data-clean-up-interval-seconds 0 --finished-job-state-clean-up-interval-seconds 0
for role in "${executors[@]}"; do
  docker run -d --platform linux/amd64 --name "$prefix-$role" --network "$prefix" --network-alias "$role" \
    "${security[@]}" "${mount[@]}" --cpus 1 --memory 1152m --memory-swap 1152m --pids-limit 128 "$executor" \
    --id "$role" --external-host "$role" --scheduler-host scheduler --vcores 1 \
    --task-scheduling-policy push-staged --scheduler-connect-timeout-seconds 30 --executor-heartbeat-interval-seconds 2 \
    --memory-pool-size 384MiB --max-temp-directory-size 256MiB
done
docker run -d --name "$prefix-client" --network "$prefix" "${security[@]}" "${mount[@]}" \
  --cpus 1 --memory 768m --memory-swap 768m "$client" sleep infinity
# PostgreSQL is separate from the Ballista bridge. Foundry's fixture process is on the host.
docker run -d --name "$prefix-pg" --label "mdn.fixture=$prefix" --publish 127.0.0.1::5432 \
  --env POSTGRES_PASSWORD=synthetic-only --memory 768m "$postgres"

for i in {1..40}; do
  if docker exec "$prefix-client" python client.py ready > "$evidence/ready.json" 2> "$evidence/readiness.log" &&
    docker exec "$prefix-pg" pg_isready -h 127.0.0.1 -U postgres >/dev/null; then break; fi
  if [[ "$i" == 40 ]]; then exit 1; fi
  sleep 1
done
# The raw Ballista scheduler, Flight and the CLI bridge have no published ports.
docker network inspect --format '{{.Internal}}' "$prefix" > "$evidence/internal-network.txt"
[[ "$(cat "$evidence/internal-network.txt")" == true ]]
for role in scheduler "${executors[@]}" client; do
  docker inspect --format '{{.Name}} {{.Config.Image}} {{json .HostConfig.PortBindings}} {{.HostConfig.Privileged}} {{json .Mounts}}' \
    "$prefix-$role" >> "$evidence/runtime.txt"
  [[ -z "$(docker port "$prefix-$role")" ]]
  [[ "$(docker inspect --format '{{.HostConfig.Privileged}}' "$prefix-$role")" == false ]]
  [[ "$(docker inspect --format '{{range .Mounts}}{{if eq .Destination "/inputs"}}{{.RW}}{{end}}{{end}}' "$prefix-$role")" == false ]]
done

address=$(docker port "$prefix-pg" 5432/tcp)
export EIGOS_TEST_DATABASE_URL="postgres://postgres:synthetic-only@$address/postgres"
export EIGOS_INPUT_SNAPSHOT_BIN="$scratch/eigos-input-snapshot"
export FOUNDRY_BALLISTA_LOCAL_STOP_PROOF=1
export FOUNDRY_BALLISTA_FIXTURE="$prefix"
export FOUNDRY_BALLISTA_INPUTS="$scratch/inputs"
node --import tsx --test "$harness/integration.ts" | tee "$evidence/integration.tap"
job=$(node -e '
  const lines = require("node:fs").readFileSync(process.argv[1], "utf8").split("\n");
  const receipts = lines.filter(line => line.startsWith("# {") && line.includes("\"observedHash\":"));
  if (receipts.length !== 1) throw new Error("Expected one verified result receipt");
  const { executorJobId } = JSON.parse(receipts[0].slice(2));
  if (!/^[A-Za-z0-9]{1,64}$/.test(executorJobId)) throw new Error("Invalid job ID");
  console.log(executorJobId);
' "$evidence/integration.tap")
for role in "${executors[@]}"; do
  docker logs "$prefix-$role" 2>&1 |
    awk -v role="$role" -v tid="[TID $job/" '
      /Finished task/ && index($0, tid) { print role "\t" $0; completed++ }
      END { if (!completed) exit 1 }
    '
done > "$evidence/task-activity.tsv"
node --import tsx --test tests/query-input-snapshot.test.ts | tee "$evidence/dependencies-snapshot.tap"
# These upstream tests compare Date.now() to PostgreSQL at 1 ms precision.
# Share the Docker VM clock and PostgreSQL loopback without publishing a new port.
docker run --rm --name "$prefix-dependencies" --network "container:$prefix-pg" "${security[@]}" \
  --mount "type=bind,src=$PWD/packages,dst=/foundry/packages,readonly" \
  --mount "type=bind,src=$PWD/tests,dst=/foundry/tests,readonly" \
  --mount "type=bind,src=$PWD/tsconfig.json,dst=/foundry/tsconfig.json,readonly" \
  --env EIGOS_TEST_DATABASE_URL=postgres://postgres:synthetic-only@127.0.0.1:5432/postgres "$dependencies" \
  node --import tsx --test tests/query-execution.test.ts tests/query-execution-result.test.ts |
  tee "$evidence/dependencies-runtime.tap"
