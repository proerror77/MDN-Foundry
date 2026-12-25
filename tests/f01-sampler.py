"""Linux-only, read-only F01 steady-window sampler for a disposable CI job."""
import json
import os
import subprocess
import sys
import time
from pathlib import Path

PROC = Path('/proc')
SYS = Path('/sys')
TICKS = os.sysconf('SC_CLK_TCK')
PAGE_KIB = os.sysconf('SC_PAGE_SIZE') // 1024


def split_cores(cores):
    # Prefer distinct physical cores, then unused siblings. If only two logical
    # CPUs are available the kernel shares Node's CPU, never PostgreSQL's.
    distinct, siblings, seen = [], [], set()
    for cpu, physical in cores:
        (siblings if physical in seen else distinct).append(cpu)
        seen.add(physical)
    ordered = distinct + siblings
    if len(ordered) < 2:
        raise RuntimeError('Requires two or more allowed logical CPUs')
    node, pg, *extra = ordered
    return node, extra[0] if extra else node, pg, extra[1] if len(extra) > 1 else node


def topology():
    cores = []
    for cpu in sorted(os.sched_getaffinity(0)):
        path = SYS / f'devices/system/cpu/cpu{cpu}/topology/thread_siblings_list'
        cores.append((cpu, path.read_text().strip()))
    print(*split_cores(cores))


def key_values(path):
    return {key.rstrip(':'): int(value) for key, value in
            (line.split() for line in path.read_text().splitlines())}


def pg_paths(pid, peer):
    # The host side of the veth is observable without docker exec in the
    # measurement window. Its transmit counter is the DB's receive counter.
    group, = [line[3:] for line in (PROC / pid / 'cgroup').read_text().splitlines()
              if line.startswith('0::/')]
    if group == '/':
        raise RuntimeError('Postgres must have its own cgroup v2')
    link, = [dev for dev in (SYS / 'class/net').iterdir()
             if (dev / 'ifindex').read_text().strip() == peer]
    return SYS / 'fs/cgroup' / group.lstrip('/'), link / 'statistics'


def pg_sample(cgroup, net):
    devices = {}
    for line in (cgroup / 'io.stat').read_text().splitlines():
        name, *parts = line.split()
        fields = dict(part.split('=') for part in parts)
        devices[name] = [int(fields['rbytes']), int(fields['wbytes'])]
    return {
        'pgCpuUs': key_values(cgroup / 'cpu.stat')['usage_usec'],
        'pgReadBytes': sum(v[0] for v in devices.values()),
        'pgWriteBytes': sum(v[1] for v in devices.values()),
        'pgDevices': devices,
        'pgRxBytes': int((net / 'tx_bytes').read_text()),
        'pgTxBytes': int((net / 'rx_bytes').read_text()),
    }


def process_sample(group, now, tree):
    # GNU timeout starts this process group. Include all benchmark processes,
    # including tsx helpers, but never the GNU time/timeout wrappers.
    found = {}
    for p in PROC.iterdir():
        if not p.name.isdecimal():
            continue
        try:
            pid = int(p.name)
            if os.getpgid(pid) != group or pid == group:
                continue
            name, tail = (p / 'stat').read_text().rsplit(') ', 1)
            fields = tail.split()  # begins with state (proc field 3)
            if fields[0] == 'Z' or int(fields[1]) == group:  # zombie or /usr/bin/time
                continue
            rss = max(0, int(fields[21])) * PAGE_KIB
            io = key_values(p / 'io')
            cpu = (int(fields[11]) + int(fields[12])) * 1_000_000 // TICKS
            found[pid] = [cpu, rss, io['read_bytes'], io['write_bytes']]
            print(now, pid, fields[1], group, rss, name.split('(', 1)[1], file=tree)
        except (ProcessLookupError, FileNotFoundError):
            continue  # short-lived startup process
    return found


def summarize(measured, pids, rows):
    start, end = measured['startedAtMs'], measured['endedAtMs']
    span = [r for r in rows if start <= r['ms'] <= end]
    if len(span) < 2 or any(not pids.issubset(r['processes']) for r in span):
        raise RuntimeError('Missing Node/kernel window samples')
    first, last = span[0], span[-1]
    if start + 2000 < first['ms'] or end - 2000 > last['ms'] or any(
            not 0 < b['ms'] - a['ms'] <= 2000 for a, b in zip(span, span[1:])):
        raise RuntimeError('Resource sample gap in measurement window')
    # PIDs must not turn over in the measured tree. If a helper dies its final
    # CPU and IO counters are lost, so a partial measurement cannot pass.
    if any(r['processes'].keys() != first['processes'].keys() for r in span):
        raise RuntimeError('Benchmark process tree changed during measurement')
    data = dict(startedAtMs=start, endedAtMs=end, firstMs=first['ms'], lastMs=last['ms'],
                samples=len(span), rssKiB=max(sum(p[1] for p in r['processes'].values()) for r in span))
    for key in ('pgCpuUs', 'pgRxBytes', 'pgTxBytes', 'pgReadBytes', 'pgWriteBytes'):
        data[key] = last[key] - first[key]
    for key, idx in (('cpuUs', 0), ('readBytes', 2), ('writeBytes', 3)):
        data[key] = sum(v[idx] - first['processes'][pid][idx] for pid, v in last['processes'].items())
    if any(value < 0 for value in data.values()):
        raise RuntimeError('Resource counters went backwards')
    return data


def run(prefix, revision, command):
    paths = pg_paths(os.environ['F01_PG_PID'], os.environ['F01_PG_PEER'])
    rows = []
    with open(prefix + '.ndjson', 'w') as stdout, open(prefix + '.stderr', 'w') as stderr, \
            open(prefix + '.tree', 'w') as tree, open(prefix + '.locks', 'w') as locks, \
            open(prefix + '.resources', 'w') as raw:
        print('epochMs pid ppid pgid rssKiB command', file=tree)
        # Poll locks over a separate connection, outside the measured tree.
        lock_query = ['psql', '-XAt', '-c', "select clock_timestamp(),count(*) "
                      "from pg_stat_activity where datname='f01' and wait_event_type='Lock'"]
        with subprocess.Popen(command, cwd=revision, stdout=stdout, stderr=stderr,
                              start_new_session=True) as proc:
            try:
                deadline = time.monotonic()
                while proc.poll() is None:
                    now = time.time_ns() // 1_000_000
                    row = dict(ms=now, processes=process_sample(proc.pid, now, tree), **pg_sample(*paths))
                    rows.append(row)
                    print(json.dumps(row), file=raw, flush=True)
                    if len(rows) % 20 == 1:
                        subprocess.run(lock_query, check=True, stdout=locks, timeout=5)
                    deadline += 0.5
                    time.sleep(max(0, deadline - time.monotonic()))
            except BaseException:
                if proc.poll() is None:
                    os.killpg(proc.pid, 15)
                raise
            if proc.returncode:
                raise SystemExit(proc.returncode)
    with open(prefix + '.ndjson') as stream:
        fixture = json.loads(next(stream))
        last = ''
        for line in stream:
            last = line
        measured = json.loads(last)
    pids = {fixture['nodePid']}
    if os.environ['ROUTE'] == 'available':
        pids.add(fixture['kernelPid'])
    summary = summarize(measured, pids, rows)
    Path(prefix + '.window.json').write_text(json.dumps(summary) + '\n')


if __name__ == '__main__':
    if sys.argv[1] == 'topology':
        topology()
    else:
        run(sys.argv[1], sys.argv[2], sys.argv[3:])
