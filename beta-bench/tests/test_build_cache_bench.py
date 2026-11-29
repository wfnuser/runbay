import asyncio
import importlib.util
import os
from pathlib import Path
import sys
import tempfile
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

spec = importlib.util.spec_from_file_location('build_cache_bench', Path(__file__).resolve().parents[1]/'build_cache_bench.py')
bc = importlib.util.module_from_spec(spec)
spec.loader.exec_module(bc)


class BuildCacheTests(unittest.IsolatedAsyncioTestCase):
    def test_expected_per_library(self):
        self.assertEqual([bc.expected('G0','b-first',n) for n in bc.LIBS], ['miss','miss'])
        self.assertEqual([bc.expected('G1','b-first',n) for n in bc.LIBS], ['hit','hit'])
        self.assertEqual([bc.expected('G2','b-edited',n) for n in bc.LIBS], ['hit','miss'])
        for group in ('G0','G1','G2'):
            for name in bc.LIBS:
                self.assertEqual(bc.expected(group,'a-cold',name),'miss')
                self.assertEqual(bc.expected(group,'a-hot',name),'hit')
                self.assertEqual(bc.expected(group,'b-hot',name),'hit')

    def test_stats_delta_rejects_silent_bypass_and_wrong_outcomes(self):
        counts = {'hits':2, 'misses':3, 'writes':3, 'requests':5, 'errors':0}
        stats = {k:0 for k in bc.ERROR_COUNTERS}
        stats.update(cache_errors={'counts':{}}, cache_hits={'counts':{'Rust':2}},
                     cache_misses={'counts':{'Rust':3}}, cache_writes=3, compile_requests=5)
        self.assertEqual(bc.rust_counts({'stats':stats}),counts)
        self.assertEqual(bc.check_delta(counts, counts|{'hits':3,'requests':6}, 'hit')['hits'],1)
        self.assertEqual(bc.check_delta(counts, counts|{'misses':4,'writes':4,'requests':6}, 'miss')['writes'],1)
        for bad in (counts, counts|{'requests':6,'errors':1}, counts|{'misses':4,'requests':6}):
            with self.assertRaises(RuntimeError):
                bc.check_delta(counts,bad,'miss')

    async def test_non_utf8_socket_is_rejected_before_spawn(self):
        cache = bc.Cache(Path('/unused'), Path(os.fsdecode(b'/unused/\xff.sock')), None)
        with patch.object(asyncio, 'create_subprocess_exec', new_callable=AsyncMock) as spawn:
            with self.assertRaisesRegex(ValueError, 'valid UTF-8'):
                await cache.start()
        spawn.assert_not_awaited()

    def test_compiler_coverage_excludes_sccache_probes(self):
        self.assertTrue(bc.is_link_compile([b'rustc', b'--emit=link']))
        self.assertTrue(bc.is_link_compile([b'rustc', b'--emit', b'link']))
        self.assertFalse(bc.is_link_compile([b'rustc', b'--emit=link', b'--print', b'file-names']))
        self.assertFalse(bc.is_link_compile([b'rustc', b'--emit=dep-info']))

    async def test_cancel_during_cleanup_records_failed_trial(self):
        started, release = asyncio.Event(), asyncio.Event()

        async def close(cache):
            started.set()
            await release.wait()
            return {'passed': True}

        async def compile_stub(args, cache, caches, source, output, name, outcome, samples, row):
            row.update(wall_ms=1, hits=int(outcome == 'hit'), misses=int(outcome == 'miss'),
                       cpu_user_seconds=0, cpu_system_seconds=0, compiler_memory_covered=False,
                       sampled_peak_pss_kib=1, sampled_peak_rss_kib=1)

        with tempfile.TemporaryDirectory(dir=os.environ['TMPDIR']) as tmp:
            root = Path(tmp)
            with (patch.object(bc.Cache, 'start', new_callable=AsyncMock),
                  patch.object(bc.Cache, 'close', close), patch.object(bc, 'compile_lib', compile_stub),
                  patch.object(bc, 'communicate', new_callable=AsyncMock, return_value=('17 29', 1))):
                trial = asyncio.create_task(bc.run_trial(SimpleNamespace(rustc='/unused', timeout=1),
                                                         root, root, 'G1', 1))
                try:
                    await asyncio.wait_for(started.wait(), 5)
                    trial.cancel()
                    release.set()
                    with self.assertRaises(asyncio.CancelledError):
                        await asyncio.wait_for(trial, 5)
                finally:
                    release.set()
                    await asyncio.gather(trial, return_exceptions=True)
            result = bc.json.loads((root/'G1-1/result.json').read_text())
            self.assertFalse(result['passed'])
            self.assertEqual(result['error'], 'cancelled during cleanup')
            self.assertEqual(result['cleanup'], [{'passed': True}])
            self.assertTrue(result['builds'][0]['memory_is_partial'])
            self.assertEqual(result['builds'][0]['compiler_misses_covered'], 0)

    async def test_deadline_reaps_process_group(self):
        with tempfile.TemporaryDirectory(dir=os.environ['TMPDIR']) as tmp:
            root = Path(tmp)
            code = ('import os, pathlib, signal, time;'
                    'signal.signal(signal.SIGTERM, signal.SIG_IGN);'
                    'pathlib.Path("pid").write_text(str(os.getpid()));time.sleep(30)')
            with self.assertRaises(asyncio.TimeoutError):
                await bc.communicate([sys.executable, '-I', '-c', code], {'PATH':os.defpath}, root, 2)
            pid = int((root/'pid').read_text())
            self.assertFalse(bc.common.group_members({pid}))

    async def test_stats_allows_other_sccache_versions_unless_strict(self):
        with tempfile.TemporaryDirectory(dir=os.environ['TMPDIR']) as tmp:
            root = Path(tmp)
            sock = root / 's.sock'
            cache = bc.Cache(root / 'c', sock, SimpleNamespace(sccache='/unused', timeout=1, strict_versions=False))
            cache.process = SimpleNamespace(returncode=None)
            payload = bc.json.dumps({
                'version': '0.11.0',
                'cache_location': f'Local disk: "{cache.cache}"',
                'max_cache_size': bc.CACHE_LIMIT,
            })
            with (patch.object(Path, 'is_socket', return_value=True),
                  patch.object(bc, 'communicate', new_callable=AsyncMock, return_value=(payload, 1.0))):
                report = await cache.stats()
                self.assertEqual(report['version'], '0.11.0')
                cache.args.strict_versions = True
                with self.assertRaisesRegex(RuntimeError, 'unexpected sccache backend'):
                    await cache.stats()

    async def test_sampler_error_cancels_and_reaps_command_group(self):
        with tempfile.TemporaryDirectory(dir=os.environ['TMPDIR']) as tmp:
            root = Path(tmp)
            code = 'import os, pathlib, time; pathlib.Path("pid").write_text(str(os.getpid())); time.sleep(30)'
            oversized = {'processes': [], 'exited_during_sample': 0,
                         'pss_kib': 1, 'rss_kib': (bc.MEMORY_LIMIT // 1024) + 1}
            with patch.object(bc, 'memory', return_value=oversized):
                with self.assertRaisesRegex(RuntimeError, 'sampled RSS threshold exceeded'):
                    await bc.communicate([sys.executable, '-I', '-c', code], {'PATH': os.defpath},
                                         root, 5, server_groups=(), samples=[], stage='s', compiler=Path('/unused'))
            if (root / 'pid').exists():
                self.assertFalse(bc.common.group_members({int((root / 'pid').read_text())}))

    async def test_close_tolerates_socket_removed_before_unlink(self):
        with tempfile.TemporaryDirectory(dir=os.environ['TMPDIR']) as tmp:
            root = Path(tmp)
            sock = root / 'already-gone.sock'
            cache = bc.Cache(root / 'c', sock, SimpleNamespace(sccache='/unused', timeout=1))
            cache.process = SimpleNamespace(pid=1, returncode=0)
            with (patch.object(Path, 'is_socket', return_value=True),
                  patch.object(bc.common, 'stop_group', new_callable=AsyncMock, return_value={'passed': True})):
                res = await cache.close()
            self.assertTrue(res['passed'])


if __name__ == '__main__':
    unittest.main(verbosity=2)
