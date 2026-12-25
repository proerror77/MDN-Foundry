"""Recompute one F01 cell from raw samples. Exit 0 pass, 2 extend, 1 hold."""
import argparse
import collections
import functools
import hashlib
import json
import math
import re
import sys
from fractions import Fraction
from pathlib import Path
from statistics import median

OPS = ['query'] * 14 + ['follow'] * 3 + ['evaluate'] * 2 + ['aggregate']
IO = ['pgReadBytes', 'pgWriteBytes', 'pgRxBytes', 'pgTxBytes']


def check(condition, message):
    if not condition:
        raise ValueError(message)


def invalid_number(value):
    raise ValueError(f'non-finite value {value}')


def parse(line):
    return json.loads(line, parse_constant=invalid_number,
                      parse_float=lambda s: float(s) if math.isfinite(float(s)) else invalid_number(s))


@functools.cache
def sequence(size, rate):
    # Same deterministic schedule on every arm. Closed-loop cycles restart at ID 1.
    return b''.join(json.dumps([i, OPS[i % 20], i + 1, i * 50 if rate else None],
                               separators=(',', ':')).encode() + b'\n' for i in range(size))


def check_sequence(row, size, rate):
    n = row['requests']
    check(type(n) is int and n >= size and n % size == 0 and (not rate or n == size),
          'wrong request count or incomplete cycle')
    block = sequence(size, rate)
    digest = hashlib.sha256()
    for _ in range(n // size):
        digest.update(block)
    check(row['sequenceSha256'] == digest.hexdigest(), 'request schedule mismatch')
    return hashlib.sha256(block).hexdigest()


def percentiles(values, prefix=''):
    ordered = sorted(values)
    return {f'{prefix}p{p}Ms': ordered[math.ceil(len(values) * p / 100) - 1] / 1000
            for p in [95, 99]}


def read_window(window, result):
    t0, t1 = result['startedAtMs'], result['endedAtMs']
    check(t0 == window['startedAtMs'] and t1 == window['endedAtMs']
          and abs(t1 - t0 - result['elapsedMs']) <= 100
          and 0 <= window['firstMs'] - t0 <= 2000 and 0 <= t1 - window['lastMs'] <= 2000
          and window['samples'] >= max(2, (t1 - t0) // 1000), 'incomplete resource window')
    for key in ['cpuUs', 'pgCpuUs', 'rssKiB', *IO]:
        check(type(window[key]) in (int, float) and window[key] >= 0
              and (key in IO or window[key] > 0), f'invalid {key}')
    n = result['requests']
    return {'cpuUsPerRequest': window['cpuUs'] / n, 'pgCpuUsPerRequest': window['pgCpuUs'] / n,
            'rssKiB': window['rssKiB'], 'requestsPerSecond': 1000 * n / result['elapsedMs']}


def read_arm(directory, label, revision, path, load, smoke=False):
    fixed = load == 'fixed'
    size, rate = (12000, 20) if fixed else (10000, 0)
    warmup, seconds = (1, 2) if smoke else (120, 600)
    if smoke:
        size = 40
    route = 'served' if path == 'available' else 'unavailable'
    values = []
    events = {}
    databases = {}
    with (directory / f'{label}.ndjson').open() as stream:
        for line in stream:
            row = parse(line)
            event = row['event']
            if event == 'latency':
                count = len(row['microseconds'])
                check(row['offset'] == len(values) and count > 0, 'missing or overlapping latency samples')
                for total, service, queue, actual in zip(row['microseconds'], row['serviceUs'],
                                                        row['queueUs'], row['routes'], strict=True):
                    check(type(service) is int and service > 0 and type(queue) is int and queue >= 0
                          and (fixed or queue == 0) and total == service + queue and actual == route,
                          'bad route or latency decomposition')
                values.extend(row['microseconds'])
            elif event == 'database':
                check(row['phase'] not in databases, 'duplicate database event')
                databases[row['phase']] = row
            else:
                check(event not in events, f'duplicate {event}')
                events[event] = row

    fixture, warm, result = (events[k] for k in ['fixture', 'warmup', 'measured'])
    expected = dict(revision=revision, mode='route', path=path, objects=100000, concurrency=1,
                    warmup=warmup, seconds=seconds, requests=size, rate=rate, operations=OPS)
    check(all(fixture[k] == v for k, v in expected.items()), 'fixture mismatch')
    snapshot = fixture['snapshotSha256']
    check(re.fullmatch('[0-9a-f]{64}', snapshot), 'invalid snapshot')
    check(set(databases) == {'before', 'after'}, 'missing database checkpoints')
    for record in databases.values():
        check(record['pendingPages'] == 0 and record['plans']['query'] and record['plans']['follow'],
              'database not ready')
        check(sorted(t['relname'] for t in record['tables']) == ['links', 'objects']
              and all(t['autovacuum_count'] == t['autoanalyze_count'] == 0 for t in record['tables']),
              'uncontrolled maintenance')
    check(warm['errors'] == [] and warm['endedAtMs'] <= result['startedAtMs']
          and warm['elapsedMs'] >= warmup * 1000 and result['elapsedMs'] >= seconds * 1000, 'insufficient duration')
    check_sequence(warm, warmup * rate if fixed else size, rate)
    hash_block = check_sequence(result, size, rate)
    n = result['requests']
    check(result['blockSha256'] == hash_block and len(result['blocks']) == n // size, 'invalid block count')
    for i, block in enumerate(result['blocks']):
        expected = percentiles(values[i * size:(i + 1) * size])
        check(block['offset'] == i * size and block['requests'] == size and block['elapsedMs'] > 0
              and block['sequenceSha256'] == hash_block and all(block[k] == v for k, v in expected.items()),
              f'invalid block {i}')
    check(result['load'] == load and result['rate'] == rate and result['errors'] == []
          and len(values) == n == result['attempts'], 'failed or missing requests')
    check(result['served'] == result['observedServed'] == result['kernelQueries'] == (n if route == 'served' else 0)
          and result['fallback'] == n - result['served'], 'kernel count mismatch')
    counts = {f'{op}/{route}': count * (n // 20) for op, count in collections.Counter(OPS).items()}
    check(result['routeCounts'] == counts, 'incorrect operation counts')
    if revision == 'head':
        actual = [x for x in result['metrics'] if x.startswith('eigos_kernel_route_duration_ms_count{')]
        expected = [f'eigos_kernel_route_duration_ms_count{{operation="{key.split("/")[0]}",'
                    f'route="{route}",outcome="returned"}} {count}' for key, count in counts.items()]
        check(sorted(actual) == sorted(expected), 'candidate histogram denominator mismatch')
    metrics = percentiles(values)
    check(all(result[k] == v for k, v in metrics.items()), 'incorrect aggregate percentiles')
    for op in set(OPS):
        metrics.update(percentiles([v for i, v in enumerate(values) if OPS[i % 20] == op], op + '.'))
    window = parse((directory / f'{label}.window.json').read_text())
    metrics.update(read_window(window, result))
    return dict(label=label, snapshot=snapshot, blockSha256=hash_block, requests=n, routeCounts=counts,
                metrics=metrics, pgBytes={k: window[k] for k in IO},
                start=result['startedAtMs'], end=result['endedAtMs'])


def assess(pairs, phase):
    n = len(pairs)
    check(n in (5, 10), 'expected five or ten complete pairs')
    keys = pairs[0][0]['metrics'].keys()
    bad = [[] for _ in pairs]
    stats = {}
    reasons = []
    aa = phase == 'aa'
    for key in sorted(keys):
        left, right = ([arm[i]['metrics'][key] for arm in pairs] for i in (0, 1))
        check(all(math.isfinite(x) and x > 0 for x in left + right), f'bad metric {key}')
        # Keep inclusive decimal boundaries exact through paired and median
        # comparisons. Convert to floats only for the evidence JSON.
        deltas = [100 * (Fraction(str(b)) / Fraction(str(a)) - 1) for a, b in zip(left, right)]
        noise = median(map(abs, deltas))
        net = median(deltas)
        # F01 isolates instrumentation overhead. Keep the general 5% cap
        # for baseline calibration and separately reported PostgreSQL CPU.
        cap = 5 if aa or key == 'pgCpuUsPerRequest' else 3
        def outside(value):
            return value < -3 if key == 'requestsPerSecond' else value > cap
        for index, value in enumerate(deltas):
            if outside(value):
                bad[index].append(key)
        if outside(net) or (aa and noise > 5):
            reasons.append(key)
        stats[key] = dict(leftMedian=median(left), rightMedian=median(right), deltas=list(map(float, deltas)),
                          medianDelta=float(net), medianAbsDelta=float(noise))
    io = {}
    for key in IO:
        # Cross-multiply to compare bytes/success at unequal request counts
        # without rounding an exact 5% change across the boundary.
        absolute, percent, changes = [], [], []
        transfer = False
        for index, (base, head) in enumerate(pairs):
            a = base['pgBytes'][key] * head['requests']
            b = head['pgBytes'][key] * base['requests']
            absolute.append((b - a) / (base['requests'] * head['requests']))
            delta = 100 * Fraction(b - a) / a if a else None
            percent.append(float(delta) if delta is not None else None)
            if delta is not None:
                changes.append(delta)
            elif b == 0:
                changes.append(0)  # no change, no percentage assigned to 0/0
            else:
                transfer = True  # absolute increase from zero requires review
            if 100 * (b - a) > 5 * a:
                bad[index].append(key)
        net = median(changes) if changes else None
        noise = median(map(abs, changes)) if changes else None
        left, right = (Fraction(sum(pair[i]['pgBytes'][key] for pair in pairs)) /
                       sum(pair[i]['requests'] for pair in pairs) for i in (0, 1))
        io[key] = dict(left=float(left), right=float(right), absoluteDelta=float(right - left),
                       percentDelta=float(100 * (right - left) / left) if left else None,
                       absoluteDeltas=absolute, percentDeltas=percent,
                       medianPercentDelta=float(net) if net is not None else None,
                       medianAbsPercentDelta=float(noise) if noise is not None else None)
        if transfer or 100 * right > 105 * left or (net is not None and (net > 5 or (aa and noise > 5))):
            reasons.append(key)
    passed = sum(not b for b in bad)
    if passed < n * 0.8:
        reasons.append('simultaneous')
    return dict(passed=not reasons, passingPairs=passed, failuresByPair=bad, reasons=reasons,
                metrics=stats, pgBytesPerRequest=io)


def require_calibration(directory, path, load, first):
    # Same-runner A/A must precede the comparison, not just have the same profile.
    prior = parse((directory.parent / 'aa-5.json').read_text())
    check(prior['passed'] is True and prior['phase'] == 'aa' and prior['path'] == path
          and prior['load'] == load and prior['pairs'] == 5 and len(prior['arms']) == 10
          and all(a['snapshot'] == first['snapshot'] and a['blockSha256'] == first['blockSha256']
                  for a in prior['arms']) and prior['arms'][-1]['end'] <= first['start'],
          'missing or mismatched A/A calibration')


def run(args):
    if args.arm:
        check(args.phase != 'smoke' and re.fullmatch(r'(?:[1-9]|10)-(?:base|head)|rollback', args.arm),
              'bad arm label')
        revision = 'head' if args.phase == 'bc' and args.arm.endswith('-head') else 'base'
        arm = read_arm(args.directory, args.arm, revision, args.path, args.load)
        print(json.dumps(dict(phase=args.phase, arm=arm), allow_nan=False))
        return 0
    if args.phase == 'smoke':
        arms = [read_arm(args.directory, side, side, args.path, args.load, True)
                for side in ('base', 'head')]
        check(arms[0]['snapshot'] == arms[1]['snapshot'], 'smoke snapshot drift')
        print(json.dumps(dict(phase='smoke', arms=arms), allow_nan=False))
        return 0
    check(args.pairs in (5, 10), 'missing pair count')
    pairs = []
    arms = []
    for i in range(1, args.pairs + 1):
        pair = [read_arm(args.directory, f'{i}-{side}', 'base' if args.phase == 'aa' else side,
                         args.path, args.load) for side in ('base', 'head')]
        pairs.append(pair)
        arms.extend(pair if i % 2 else reversed(pair))
    if args.phase == 'bc' or args.pairs == 10:
        arms.append(read_arm(args.directory, 'rollback', 'base', args.path, args.load))
    check(len({a['snapshot'] for a in arms}) == 1, 'snapshot drift')
    check(all(a['end'] <= b['start'] for a, b in zip(arms, arms[1:])), 'non-alternating or overlapping runs')
    if args.phase == 'bc':
        require_calibration(args.directory, args.path, args.load, arms[0])
    result = assess(pairs, args.phase)
    result.update(phase=args.phase, path=args.path, load=args.load, pairs=args.pairs, arms=arms)
    print(json.dumps(result, allow_nan=False, indent=2))
    return 0 if result['passed'] else (2 if args.pairs == 5 else 1)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--directory', required=True, type=Path)
    parser.add_argument('--path', required=True, choices=['available', 'unavailable'])
    parser.add_argument('--phase', required=True, choices=['aa', 'bc', 'smoke'])
    parser.add_argument('--load', required=True, choices=['fixed', 'closed'])
    parser.add_argument('--arm')
    parser.add_argument('--pairs', type=int, choices=[5, 10])
    try:
        sys.exit(run(parser.parse_args()))
    except (ValueError, KeyError, TypeError, OSError) as failure:
        print(json.dumps({'passed': False, 'error': str(failure)}))
        sys.exit(1)
