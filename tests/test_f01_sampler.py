import runpy
import tempfile
import unittest
from pathlib import Path

sampler = runpy.run_path(str(Path(__file__).with_name('f01-sampler.py')))


class ResourceTests(unittest.TestCase):
    def test_physical_cores_before_siblings(self):
        self.assertEqual(sampler['split_cores']([(0, '0,1'), (1, '0,1'), (2, '2,3'), (3, '2,3')]), (0, 1, 2, 3))
        self.assertEqual(sampler['split_cores']([(2, '2'), (4, '4')]), (2, 2, 4, 2))
        with self.assertRaises(RuntimeError):
            sampler['split_cores']([(0, '0')])

    def test_cgroup_and_host_interface_directions(self):
        with tempfile.TemporaryDirectory() as directory:
            p = Path(directory)
            (p / 'cpu.stat').write_text('usage_usec 2734\n')
            (p / 'io.stat').write_text('8:0 rbytes=10 wbytes=0 rios=1\n8:1 rbytes=20 wbytes=2048\n')
            (p / 'tx_bytes').write_text('1234')
            (p / 'rx_bytes').write_text('4567')
            row = sampler['pg_sample'](p, p)
            self.assertEqual([row[k] for k in ('pgCpuUs', 'pgReadBytes', 'pgWriteBytes',
                                               'pgRxBytes', 'pgTxBytes')], [2734, 30, 2048, 1234, 4567])

    def test_window_excludes_setup_and_teardown(self):
        def row(ms, a, b):
            return dict(ms=ms, processes={2: [ms, a, 0, 0], 3: [ms, b, 0, 0]},
                        pgCpuUs=ms, pgReadBytes=ms, pgWriteBytes=0, pgRxBytes=1, pgTxBytes=2)
        samples = [row(0, 1000, 2000), row(1000, 150, 10), row(1500, 100, 120), row(2000, 3000, 4000)]
        window = dict(startedAtMs=800, endedAtMs=1700)
        result = sampler['summarize'](window, {2, 3}, samples)
        self.assertEqual(result['cpuUs'], 1000)
        self.assertEqual(result['rssKiB'], 220)
        self.assertEqual(result['pgCpuUs'], 500)
        with self.assertRaises(RuntimeError):
            sampler['summarize'](window, {2, 4}, samples)
        with self.assertRaises(RuntimeError):
            sampler['summarize'](dict(startedAtMs=0, endedAtMs=7000), {2, 3}, samples)
        samples[2]['processes'][5] = [10, 10, 0, 0]
        with self.assertRaises(RuntimeError):
            sampler['summarize'](window, {2, 3}, samples)


if __name__ == '__main__':
    unittest.main()
