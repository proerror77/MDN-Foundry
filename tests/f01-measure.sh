#!/usr/bin/env bash
# Called only inside the F01 disposable Linux job. No external database input.
set -euo pipefail
[[ $GITHUB_ACTIONS == true && $PGHOST == 127.0.0.1 && $PGUSER == postgres ]]
[[ $ROUTE =~ ^(available|unavailable)$ && $LOAD =~ ^(fixed|closed)$ ]]
export PGPORT=5432 PGDATABASE=postgres
export EIGOS_TEST_DATABASE_URL=postgres://postgres:synthetic-only@127.0.0.1:5432/f01
export RAYON_NUM_THREADS=1 TOKIO_WORKER_THREADS=1 UV_THREADPOOL_SIZE=4
export NODE_OPTIONS=--max-old-space-size=1536
mkdir -p evidence/{smoke,aa,bc}
# Prefer separate physical cores. Keep PG and Node on distinct logical CPUs even
# when the VM exposes only two SMT siblings. Record each actual CPU assignment.
python3 head/tests/f01-sampler.py topology > evidence/cpus
read -r node_cpu kernel_cpu pg_cpu sampler_cpu < evidence/cpus
export F01_KERNEL_CPU="$kernel_cpu"
docker update --cpuset-cpus "$pg_cpu" --memory 2g --memory-swap 2g "$PG_CONTAINER"
docker inspect --format '{{.HostConfig.CpusetCpus}} {{.HostConfig.Memory}}' "$PG_CONTAINER" >> evidence/environment.txt
export F01_PG_PID
F01_PG_PID=$(docker inspect --format '{{.State.Pid}}' "$PG_CONTAINER")
export F01_PG_PEER
F01_PG_PEER=$(docker exec "$PG_CONTAINER" cat /sys/class/net/eth0/iflink)
if [[ $ROUTE == available ]]; then
  export EIGOS_KERNEL_BIN="$GITHUB_WORKSPACE/f01-kernel"
  cat > "$EIGOS_KERNEL_BIN" <<'WRAPPER'
#!/usr/bin/env bash
exec taskset -c "$F01_KERNEL_CPU" "$GITHUB_WORKSPACE/base/kernel/target/release/eigos-kernel" "$@"
WRAPPER
  chmod +x "$EIGOS_KERNEL_BIN"
fi
snapshot() {
  docker exec "$PG_CONTAINER" cat /sys/fs/cgroup/cpu.stat /proc/net/dev /sys/fs/cgroup/io.stat
  psql -XAt -c "select row_to_json(d) from pg_stat_database d where datname='f01'"
  df -k .
}

measure() {
  local phase=$1 label=$2 revision=$3 out="$GITHUB_WORKSPACE/evidence/$1/$2"
  local warmup=120 seconds=600 count=12000 rate=20
  if [[ $LOAD == closed ]]; then rate=0; count=10000; fi
  if [[ $phase == smoke ]]; then warmup=1; seconds=2; count=40; fi
  if (( $(date +%s) + 19 * 60 > F01_DEADLINE )); then
    echo "Insufficient time for another full arm. HOLD at $phase $label" | tee evidence/HOLD
    exit 1
  fi
  echo "::group::$phase $label $revision"
  echo "$phase $label $revision $(date -u +%FT%TZ)" | tee -a evidence/order.txt
  test "$(df -k --output=avail . | tail -1)" -gt 1048576
  createdb -T template0 f01
  psql -X -d f01 -v ON_ERROR_STOP=1 -c "COMMENT ON DATABASE f01 IS 'foundry-f01-$GITHUB_RUN_ID-$GITHUB_RUN_ATTEMPT'"
  snapshot > "$out.before"
  taskset -c "$sampler_cpu" python3 head/tests/f01-sampler.py "$out" "$revision" \
    timeout -k 30s 19m /usr/bin/time -v -o "$out.time" taskset -c "$node_cpu" \
    node --import tsx "$GITHUB_WORKSPACE/head/tests/bench-kernel-routing.mjs" \
    --mode route --path "$ROUTE" --objects 100000 --concurrency 1 \
    --revision "$revision" --warmup "$warmup" --seconds "$seconds" --requests "$count" --rate "$rate" \
    || { tail -30 "$out.stderr"; exit 1; }
  snapshot > "$out.after"
  dropdb f01
  # Enforce invariants also on smoke and the rollback rerun. Full comparisons
  # are recomputed independently by f01-gate.py from the raw per-request data.
  tail -1 "$out.ndjson" | jq -e --arg path "$ROUTE" --argjson rate "$rate" \
      --argjson seconds "$seconds" --argjson count "$count" '
    .event=="measured" and .elapsedMs>=($seconds*1000) and .rate==$rate and
    .errors==[] and .requests>=$count and (.requests % $count)==0 and
    ($rate==0 or .requests==$count) and (.routeCounts | add)==.requests and
    (if $path=="available" then .served==.requests and .kernelQueries==.requests
     else .fallback==.requests and .kernelQueries==0 end)'
  head -1 "$out.ndjson" | jq -er '.snapshotSha256 | select(test("^[a-f0-9]{64}$"))' > "$out.snapshot"
  if [[ -e evidence/snapshot.sha256 ]]; then
    diff -u evidence/snapshot.sha256 "$out.snapshot"
  else
    cp "$out.snapshot" evidence/snapshot.sha256
  fi
  if [[ $phase != smoke ]]; then
    python3 -B head/tests/f01-gate.py --directory "evidence/$phase" --phase "$phase" \
      --path "$ROUTE" --load "$LOAD" --arm "$label" > "$out.arm.json"
    cat "$out.arm.json"
  fi
  echo "::endgroup::"
}

run_pairs() {
  local phase=$1 first=$2 last=$3 pair side revision
  local -a order
  for ((pair=first; pair<=last; pair++)); do
    order=(base head)
    if (( pair % 2 == 0 )); then order=(head base); fi
    for side in "${order[@]}"; do
      revision=$side
      if [[ $phase == aa ]]; then revision=base; fi
      measure "$phase" "$pair-$side" "$revision"
    done
    echo "Completed $phase pair $pair ($ROUTE $LOAD)" | tee -a "$GITHUB_STEP_SUMMARY"
  done
}

gate() {
  local phase=$1 pairs=$2 result=0
  python3 -B head/tests/f01-gate.py --directory "evidence/$phase" --phase "$phase" \
    --path "$ROUTE" --load "$LOAD" --pairs "$pairs" > "evidence/$phase-$pairs.json" || result=$?
  cat "evidence/$phase-$pairs.json"
  return "$result"
}

for revision in base head; do measure smoke "$revision" "$revision"; done
python3 -B head/tests/f01-gate.py --directory evidence/smoke --phase smoke \
  --path "$ROUTE" --load "$LOAD" | tee evidence/smoke.json
run_pairs aa 1 5
status=0
gate aa 5 || status=$?
if (( status == 2 )); then
  run_pairs aa 6 10
  measure aa rollback base
  gate aa 10
  echo 'HOLD: extended A/A passed, but a full B/C series would exceed the same-runner time budget' | tee evidence/HOLD
  exit 1
fi
if (( status )); then exit "$status"; fi
run_pairs bc 1 5
measure bc rollback base
status=0
gate bc 5 || status=$?
if (( status == 2 )); then
  echo 'HOLD: a further five B/C pairs exceed the same-runner time budget' | tee evidence/HOLD
  exit 1
fi
exit "$status"
