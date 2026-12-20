"""Run with python3 -B tests/test_f01_gate.py, no live services."""
import hashlib
import json
import runpy
import tempfile
import unittest
from pathlib import Path

gate = runpy.run_path(str(Path(__file__).with_name('f01-gate.py')))
assess = gate['assess']


def arm(**metrics):
    return dict(requests=10000, pgBytes=dict.fromkeys(gate['IO'], 0),
                metrics=dict({'p95Ms': 100, 'p99Ms': 100, 'requestsPerSecond': 100}, **metrics))


class GateTests(unittest.TestCase):
    def test_joint_pairs_not_independent_vote(self):
        pairs = [[arm(), arm(p95Ms=105, p99Ms=105, requestsPerSecond=97)] for _ in range(5)]
        pairs[0][1] = arm(p95Ms=106)
        self.assertTrue(assess(pairs, 'bc')['passed'])
        pairs[1][1] = arm(requestsPerSecond=96)
        result = assess(pairs, 'bc')
        self.assertEqual(result['passingPairs'], 3)
        self.assertFalse(result['passed'])
        self.assertTrue(assess(pairs + [[arm(), arm()]] * 5, 'bc')['passed'])

    def test_noise_counts_improvements(self):
        pairs = [[arm(), arm(p95Ms=90)]] * 5
        self.assertTrue(assess(pairs, 'bc')['passed'])
        self.assertFalse(assess(pairs, 'aa')['passed'])

    def test_no_silent_resource_transfer(self):
        pairs = [[arm(), arm()] for _ in range(5)]
        pairs[1][1]['pgBytes']['pgReadBytes'] = 10
        self.assertIn('pgReadBytes', assess(pairs, 'bc')['reasons'])

    def test_invalid_evidence(self):
        for value in ['NaN', '-Infinity', '1e9999']:
            with self.assertRaises(ValueError):
                gate['parse'](value)
        with self.assertRaises(ValueError):
            assess([[arm(), arm()]] * 4, 'aa')
        with self.assertRaises(ValueError):
            gate['check_sequence']({'requests': 12000, 'sequenceSha256': '0' * 64}, 12000, 20)
        with self.assertRaises(ValueError):
            gate['check_sequence']({'requests': 10001}, 10000, 0)

    def test_requires_matching_calibration(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp)
            arm = dict(snapshot='f', blockSha256='b', start=5, end=10)
            prior = dict(phase='aa', path='available', load='fixed', pairs=5, arms=[arm]*10, passed=True)
            for field, value in (('passed', False), ('load', 'closed'), ('path', 'unavailable')):
                (path / 'aa-5.json').write_text(json.dumps({**prior, field: value}))
                with self.assertRaises(ValueError):
                    gate['require_calibration'](path / 'bc', 'available', 'fixed', dict(arm, start=12))
            (path / 'aa-5.json').write_text(json.dumps(prior))
            gate['require_calibration'](path / 'bc', 'available', 'fixed', dict(arm, start=12))
            with self.assertRaises(ValueError):
                gate['require_calibration'](path / 'bc', 'available', 'fixed', arm)

    def test_matched_intervals(self):
        times = dict(startedAtMs=5000, endedAtMs=605000, elapsedMs=600000)
        window = dict(times, firstMs=5100, lastMs=604999, samples=1199, cpuUs=1234,
                      rssKiB=5555, pgCpuUs=4567, **dict.fromkeys(gate['IO'], 0))
        result = dict(times, requests=12000)
        self.assertEqual(gate['read_window'](window, result)['requestsPerSecond'], 20)
        for change in [dict(samples=40), dict(lastMs=601000), dict(startedAtMs=4999)]:
            with self.assertRaises(ValueError):
                gate['read_window'](dict(window, **change), result)


    def test_smoke_checks_duration_routes_and_sequence(self):
        for rate in (0, 20):
            with self.subTest(rate=rate), tempfile.TemporaryDirectory() as temp:
                path = Path(temp)
                fixture = dict(event='fixture', revision='head', mode='route', path='available',
                               objects=100000, concurrency=1, warmup=1, seconds=2, requests=40,
                               operations=gate['OPS'], rate=rate, snapshotSha256='f' * 64)
                def digest(n):
                    return hashlib.sha256(gate['sequence'](n, rate)).hexdigest()
                wn = 20 if rate else 40
                warm = dict(event='warmup', elapsedMs=1000, requests=wn, endedAtMs=2000,
                            sequenceSha256=digest(wn), errors=[])
                def db(phase):
                    return dict(event='database', phase=phase, pendingPages=0, plans=dict(query=True, follow=True),
                                tables=[dict(relname=t, autovacuum_count=0, autoanalyze_count=0)
                                        for t in ['objects', 'links']])
                lat = dict(event='latency', offset=0, microseconds=[1000]*40, serviceUs=[1000]*40,
                           queueUs=[0]*40, routes=['served']*40)
                block = dict(offset=0, elapsedMs=2000, sequenceSha256=digest(40), requests=40,
                             p95Ms=1, p99Ms=1)
                counts = {'query':28, 'follow':6, 'evaluate':4, 'aggregate':2}
                load = 'fixed' if rate else 'closed'
                row = dict(block, event='measured', rate=rate, load=load, attempts=40, kernelQueries=40,
                           observedServed=40, served=40, fallback=0, errors=[], blocks=[block],
                           blockSha256=digest(40), startedAtMs=3000, endedAtMs=5000,
                           routeCounts={f'{k}/served': v for k, v in counts.items()},
                           metrics=[f'eigos_kernel_route_duration_ms_count{{operation="{k}",route="served",outcome="returned"}} {v}'
                                    for k,v in counts.items()])
                window = dict(startedAtMs=3000, endedAtMs=5000, samples=4, firstMs=3100,
                              lastMs=4700, cpuUs=100, pgCpuUs=30, rssKiB=20, **dict.fromkeys(gate['IO'], 0))
                (path / 'head.window.json').write_text(json.dumps(window))
                def run():
                    events = [fixture, warm, db('before'), lat, db('after'), row]
                    (path / 'head.ndjson').write_text(chr(10).join(map(json.dumps, events)))
                    return gate['read_arm'](path, 'head', 'head', 'available', load, True)
                self.assertEqual(run()['requests'], 40)
                for key, invalid in [('metrics', []), ('requests', 20), ('kernelQueries', 0), ('errors', [1])]:
                    old = row[key]
                    row[key] = invalid
                    with self.assertRaises(ValueError):
                        run()
                    row[key] = old
                lat['queueUs'][3] = 100
                with self.assertRaises(ValueError):
                    run()


if __name__ == '__main__':
    unittest.main()
