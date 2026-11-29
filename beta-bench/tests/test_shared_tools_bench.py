"""Run with python3 -I; real isolation test needs TSSERVER_JS and node."""
import asyncio
from contextlib import redirect_stderr
import importlib.util
from io import StringIO
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import textwrap
import threading
import time
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, patch
import signal

SCRIPT = Path(__file__).resolve().parents[1] / "shared_tools_bench.py"
spec = importlib.util.spec_from_file_location("shared_tools_bench", SCRIPT)
bench = importlib.util.module_from_spec(spec)
spec.loader.exec_module(bench)

FAKE = '''
import json, signal, sys
from pathlib import Path
if '--ignore-term' in sys.argv:
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
saved, marker = None, 'WORKSPACE_A'
def reply(message, body):
    data = json.dumps({"type": "response", "request_seq": message["seq"],
                       "success": True, "body": body}, ensure_ascii=False).encode()
    header = ("Content-Length: %d\\r\\n\\r\\n" % len(data)).encode()
    sys.stdout.buffer.write(header[:7])
    sys.stdout.buffer.flush()
    sys.stdout.buffer.write(header[7:] + data)
    sys.stdout.buffer.flush()
for line in sys.stdin:
    message = json.loads(line)
    command = message["command"]
    if command == "configure": reply(message, {})
    elif command == "first": saved = message
    elif command == "second":
        reply(message, {"answer": "second 你好"})
        reply(saved, {"answer": "first"})
    elif command == "updateOpen" and '--version-fixture' in sys.argv:
        marker = 'WORKSPACE_V1'
        reply(message, True)
    elif command == "quickinfo":
        if '--ignore-term' in sys.argv or '--version-fixture' in sys.argv:
            reply(message, {"displayString": 'const marker: "' + marker + '"'})
        else:
            Path('query-blocked').touch()  # No response until the test cancels the case.
'''


class BenchmarkTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        parent = os.environ.get("TMPDIR")
        if not parent:
            raise RuntimeError("Set TMPDIR to a writable personal directory before running tests")
        self.temporary = tempfile.TemporaryDirectory(prefix="runbay-tsserver-test-", dir=parent)
        self.root = Path(self.temporary.name)
        fake = self.root / "fake.py"
        fake.write_text(textwrap.dedent(FAKE))
        self.command = [sys.executable, "-I", "-u", str(fake)]

    async def asyncTearDown(self):
        self.temporary.cleanup()

    async def test_response_correlation_and_fragmented_utf8_frames(self):
        server = bench.TsServer(self.command, self.root / "server", 2)
        try:
            await server.start()
            first, second = await bench.together([
                server.request("first", {}), server.request("second", {})])
            self.assertEqual(first, {"answer": "first"})
            self.assertEqual(second, {"answer": "second 你好"})
        finally:
            cleanup = await server.close()
        self.assertTrue(cleanup["passed"])

    async def test_case_timeout_cleans_all_services_and_retains_result(self):
        workspace = bench.make_workspace(self.root / "A", "WORKSPACE_A")
        args = SimpleNamespace(timeout=30, sample_interval=0.02, rounds=2)
        case = asyncio.create_task(bench.run_case(
            args, self.root, "independent", 2, 1, self.command, workspace))
        async def wait_until_blocked():
            while len(list(self.root.glob("clients-*/service-*/query-blocked"))) != 2:
                if case.done():
                    self.fail(f"case ended before reaching barrier: {case.result()}")
                await asyncio.sleep(0.01)
        try:
            await asyncio.wait_for(wait_until_blocked(), 10)
            with self.assertRaises(asyncio.TimeoutError):
                await asyncio.wait_for(case, 0.05)
        finally:
            case.cancel()
            await asyncio.gather(case, return_exceptions=True)
        result = json.loads((self.root / "clients-2-trial-1-independent/result.json").read_text())
        self.assertFalse(result["passed"])
        self.assertEqual(len(result["cleanup"]), 2)
        self.assertTrue(all(row["passed"] for row in result["cleanup"]))
        groups = {row["pid"] for row in result["cleanup"]}
        self.assertEqual(bench.group_members(groups), [])

    async def test_cleanup_when_parent_exits_and_child_ignores_term(self):
        ready = self.root / "child.ready"
        child = ("import signal,time; from pathlib import Path; "
                 "signal.signal(signal.SIGTERM, signal.SIG_IGN); "
                 f"Path({str(ready)!r}).write_text('ready'); time.sleep(30)")
        parent = "import subprocess,sys; subprocess.Popen([sys.executable,'-I','-c',sys.argv[1]])"
        process = await asyncio.create_subprocess_exec(
            sys.executable, "-I", "-c", parent, child, start_new_session=True,
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        try:
            await asyncio.wait_for(process.wait(), 2)
            for _ in range(100):
                if ready.exists():
                    break
                await asyncio.sleep(0.02)
            self.assertTrue(ready.exists())
            self.assertTrue(bench.group_members({process.pid}))
        finally:
            cleanup = await bench.stop_group(process)
        self.assertTrue(cleanup["passed"])
        self.assertEqual(bench.group_members({process.pid}), [])

    async def test_cancel_after_term_waits_for_cleanup_and_result(self):
        workspace = bench.make_workspace(self.root / "A", "WORKSPACE_A")
        args = SimpleNamespace(timeout=5, sample_interval=0.05, rounds=2)
        term = asyncio.Event()
        killpg = os.killpg
        def send(pgid, sig):
            killpg(pgid, sig)
            if sig == signal.SIGTERM:
                term.set()
        with patch.object(bench.os, "killpg", side_effect=send):
            case = asyncio.create_task(bench.run_case(args, self.root, "shared", 1, 1,
                                                       self.command + ['--ignore-term'], workspace))
            try:
                await asyncio.wait_for(term.wait(), 10)
                case.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await asyncio.wait_for(case, 5)
            finally:
                case.cancel()
                await asyncio.gather(case, return_exceptions=True)
        result = json.loads((self.root / "clients-1-trial-1-shared/result.json").read_text())
        self.assertFalse(result["passed"])
        cleanup, = result["cleanup"]
        self.assertTrue(cleanup["passed"])
        self.assertEqual(cleanup["returncode"], -signal.SIGKILL)
        self.assertEqual(bench.group_members({cleanup["pid"]}), [])

    async def test_no_escalation_after_group_exits(self):
        server = bench.TsServer(self.command, self.root / "service", 5)
        try:
            await server.start()
        finally:
            with patch.object(bench.os, "killpg", wraps=os.killpg) as send:
                await server.close()
        send.assert_called_once_with(server.process.pid, signal.SIGTERM)

    def test_provenance_without_git_tracks_changed_script(self):
        script = self.root / "fake.py"
        with patch.dict(os.environ, {"GIT_CEILING_DIRECTORIES": str(self.root.parent)}):
            first = bench.script_provenance(script)
            self.assertIsNone(first["runbay_commit"])
            script.write_text("# changed")
            self.assertNotEqual(bench.script_provenance(script)["benchmark_sha256"], first["benchmark_sha256"])

    async def test_existing_output_is_not_overwritten(self):
        marker = self.root / "keep.txt"
        marker.write_text("previous result")
        with self.assertRaises(FileExistsError):
            await bench.run(SimpleNamespace(out_dir=self.root))
        self.assertEqual(marker.read_text(), "previous result")

    def test_missing_pss_is_invalid_and_live_rollup_is_positive(self):
        with self.assertRaises(KeyError):
            bench.parse_rollup("Rss: 1024 kB\nSwap: 0 kB\n")
        memory = bench.parse_rollup(Path("/proc/self/smaps_rollup").read_text())
        self.assertGreater(memory["pss_kib"], 0)
        self.assertGreaterEqual(memory["rss_kib"], memory["pss_kib"])

    async def test_memory_samples_do_not_overlap_or_change_phase_mid_sample(self):
        sampler = bench.Sampler([], self.root / "samples.jsonl", 0.02)
        lock = threading.Lock()
        active = maximum = 0
        def collect(phase):
            nonlocal active, maximum
            with lock:
                active += 1
                maximum = max(maximum, active)
            time.sleep(0.02)
            with lock:
                active -= 1
            return {"phase": phase}
        sampler.collect = collect
        try:
            await bench.together([sampler.record(), sampler.record("warm_queries")])
        finally:
            await sampler.close()
        self.assertEqual(maximum, 1)
        self.assertEqual([r["phase"] for r in sampler.rows], ["first_load", "warm_queries"])

    def test_version_study_rejects_explicit_one_client(self):
        output = self.root / 'must-not-create'
        argv = [str(SCRIPT), '--tsserver', str(SCRIPT), '--out-dir', str(output),
                '--version-study', '--clients', '1']
        stderr = StringIO()
        with patch.object(sys, 'argv', argv), redirect_stderr(stderr):
            with self.assertRaises(SystemExit) as error:
                bench.main()
        self.assertEqual(error.exception.code, 2)
        self.assertIn('--version-study requires --clients 2', stderr.getvalue())
        self.assertFalse(output.exists())

    def test_clients_rejects_non_positive_count(self):
        output = self.root / 'must-not-create-zero'
        argv = [str(SCRIPT), '--tsserver', str(SCRIPT), '--out-dir', str(output),
                '--clients', '1', '0']
        stderr = StringIO()
        with patch.object(sys, 'argv', argv), redirect_stderr(stderr):
            with self.assertRaises(SystemExit) as error:
                bench.main()
        self.assertEqual(error.exception.code, 2)
        self.assertIn('client counts must be positive', stderr.getvalue())
        self.assertFalse(output.exists())

    async def test_version_groups_match_v0_query_counts(self):
        workspace = bench.make_workspace(self.root / "A", "WORKSPACE_A")
        args = SimpleNamespace(timeout=5, sample_interval=0.05, rounds=2)
        for group, mode, instances in [("G0", "independent", 2), ("G1", "shared", 1),
                                       ("G2", "shared", 1)]:
            result = await asyncio.wait_for(bench.run_case(
                args, self.root, mode, 2, 1, self.command + ['--version-fixture'], workspace, group), 10)
            self.assertTrue(result["passed"], result)
            self.assertEqual(result["service_instances"], instances)
            self.assertEqual([r["client"] for r in result["initial_queries"]], [0, 1])
            self.assertEqual(result["completed_queries"], 4)
            if group == "G2":
                self.assertEqual(result["version_update"]["warm_queries"]["completed_queries"], 4)

    async def test_stale_first_query_fails_without_retry_and_keeps_response(self):
        workspace = bench.make_workspace(self.root / "A", "WORKSPACE_A")
        stale = {"displayString": 'const marker: "WORKSPACE_A"'}
        fresh = {"displayString": 'const marker: "WORKSPACE_V1"'}
        server = SimpleNamespace(request=AsyncMock(side_effect=[True, stale, fresh]))
        result = {}
        with self.assertRaisesRegex(RuntimeError, "expected WORKSPACE_V1"):
            await bench.update_version(server, workspace, result)
        self.assertEqual([call.args[0] for call in server.request.await_args_list],
                         ["updateOpen", "quickinfo"])
        self.assertEqual(result["first_query"]["response"], stale)

    @unittest.skipUnless(os.environ.get("TSSERVER_JS") and shutil.which("node"),
                         "set TSSERVER_JS to run real version update")
    async def test_real_tsserver_keeps_v0_until_edit_then_returns_v1(self):
        workspace = bench.make_workspace(self.root / "A", "WORKSPACE_A")
        before = bench.input_digest([workspace])
        command = [shutil.which("node"), "--max-old-space-size=128",
                   os.environ["TSSERVER_JS"], "--disableAutomaticTypingAcquisition",
                   "--noGetErrOnBackgroundUpdate"]
        server = bench.TsServer(command, self.root / "update", 5)
        try:
            await server.start()
            await server.open(workspace)
            await server.open(workspace, "values_WORKSPACE_A.ts")
            first = await bench.query(server, workspace, "WORKSPACE_A")
            self.assertEqual(await bench.query(server, workspace, "WORKSPACE_A"), first)
            result = {}
            await bench.update_version(server, workspace, result)
            self.assertEqual(result["first_query"]["response"]["displayString"],
                             'const marker: "WORKSPACE_V1"')
            await bench.query(server, workspace, "WORKSPACE_V1")
            self.assertEqual(bench.input_digest([workspace]), before)
        finally:
            cleanup = await bench.finish_cleanup(server.close())
        self.assertTrue(cleanup["passed"])

    @unittest.skipUnless(os.environ.get("TSSERVER_JS") and shutil.which("node"),
                         "set TSSERVER_JS to run real workspace isolation")
    async def test_real_tsserver_workspace_isolation_and_unchanged_inputs(self):
        workspaces = [bench.make_workspace(self.root / name, f"WORKSPACE_{name}")
                      for name in ("A", "B")]
        before = bench.input_digest(workspaces)
        command = [shutil.which("node"), "--max-old-space-size=128",
                   os.environ["TSSERVER_JS"], "--disableAutomaticTypingAcquisition",
                   "--noGetErrOnBackgroundUpdate"]
        result = await asyncio.wait_for(bench.check_isolation(
            command, self.root / "isolation", 10, workspaces), 30)
        self.assertTrue(result["passed"])
        self.assertEqual(bench.input_digest(workspaces), before)


if __name__ == "__main__":
    unittest.main(verbosity=2)
