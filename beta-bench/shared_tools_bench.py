#!/usr/bin/env python3
"""Linux-only, standalone tsserver process-sharing benchmark; no RunBay proxy/API."""
import argparse
import asyncio
from collections import Counter
import hashlib
import json
import math
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import time


def dump(path, value):
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(value, indent=2) + "\n")
    temporary.replace(path)


def percentile(values, q):
    # Same nearest-rank convention as beta-bench/src/main.rs.
    return sorted(values)[max(0, math.ceil(len(values) * q) - 1)]


def process_stat(pid):
    tail = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
    return {"pid": pid, "state": tail[0], "pgid": int(tail[2]),
            "start_ticks": int(tail[19])}


def group_members(groups):
    members = []
    for path in Path("/proc").iterdir():
        if not path.name.isdigit():
            continue
        try:
            if path.stat().st_uid != os.getuid():
                continue
            info = process_stat(int(path.name))
            if info["pgid"] in groups and info["state"] != "Z":
                members.append(info)
        except (FileNotFoundError, ProcessLookupError):
            continue
    return members


def parse_rollup(text):
    fields = {line.split()[0].rstrip(":"): int(line.split()[1])
              for line in text.splitlines() if line.startswith(("Rss:", "Pss:", "Swap:"))}
    # Missing PSS is an invalid measurement, never zero memory.
    return {"rss_kib": fields["Rss"], "pss_kib": fields["Pss"],
            "swap_kib": fields["Swap"]}


async def stop_group(process, grace=0.3):
    """Signal the group even when its leader exited before its descendants."""
    pgid = process.pid  # Every owned process is launched with start_new_session=True.
    live = group_members({pgid})
    for sig in (signal.SIGTERM, signal.SIGKILL):
        if not live:
            break  # Never escalate after observing the original group disappear.
        try:
            os.killpg(pgid, sig)
        except ProcessLookupError:
            break
        deadline = time.monotonic() + grace
        live = group_members({pgid})
        while live and time.monotonic() < deadline:
            await asyncio.sleep(0.02)
            live = group_members({pgid})
    await asyncio.wait_for(process.wait(), 2)
    live = [p["pid"] for p in group_members({pgid})]
    return {"pid": pgid, "returncode": process.returncode,
            "live_group_pids": live, "passed": not live}


async def finish_cleanup(coroutine):
    """Defer caller cancellation until the owned cleanup task has finished."""
    task = asyncio.create_task(coroutine)
    cancelled = False
    while not task.done():
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError:
            cancelled = True
    result = task.result()
    if cancelled:
        raise asyncio.CancelledError
    return result


class TsServer:
    def __init__(self, command, directory, timeout):
        self.command, self.directory, self.timeout = command, directory, timeout
        self.process = self.reader = self.stderr = None
        self.pending, self.events = {}, Counter()
        self.sequence, self.failure = 0, None
        self.startup_ms = None

    async def start(self):
        self.directory.mkdir()
        home, temporary = self.directory / "home", self.directory / "tmp"
        home.mkdir()
        temporary.mkdir()
        self.stderr = (self.directory / "stderr.log").open("xb")
        started = time.perf_counter()
        self.process = await asyncio.create_subprocess_exec(
            *self.command, cwd=self.directory, start_new_session=True,
            env={"PATH": os.defpath, "HOME": str(home), "TMPDIR": str(temporary),
                 "XDG_CACHE_HOME": str(home / "cache")},
            stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
            stderr=self.stderr)
        dump(self.directory / "process.json", {"pid": self.process.pid,
                                                "command": self.command})
        self.reader = asyncio.create_task(self._read())
        await self.request("configure", {"preferences": {"includePackageJsonAutoImports": "off"}})
        self.startup_ms = (time.perf_counter() - started) * 1000

    async def _read(self):
        try:
            stream = self.process.stdout
            while True:
                line = await stream.readline()
                if not line:
                    raise EOFError("tsserver stdout closed")
                if not line.strip():
                    continue
                if not line.startswith(b"Content-Length:"):
                    raise ValueError("invalid tsserver frame header")
                length = int(line.split(b":", 1)[1])
                if not 0 < length <= 8 * 1024 * 1024:
                    raise ValueError("invalid tsserver frame length")
                while (await stream.readline()).strip():
                    pass
                message = json.loads(await stream.readexactly(length))
                if message.get("type") == "event":
                    self.events[message.get("event", "unknown")] += 1
                future = self.pending.get(message.get("request_seq"))
                if message.get("type") == "response" and future and not future.done():
                    if message.get("success"):
                        future.set_result(message.get("body"))
                    else:
                        future.set_exception(RuntimeError(str(message)))
        except asyncio.CancelledError:
            raise
        except Exception as error:
            self.failure = str(error)
            for future in self.pending.values():
                if not future.done():
                    future.set_exception(RuntimeError(self.failure))

    async def send(self, command, arguments, response=True):
        if self.failure:
            raise RuntimeError(self.failure)
        self.sequence += 1
        sequence = self.sequence
        future = asyncio.get_running_loop().create_future() if response else None
        if future:
            self.pending[sequence] = future
        message = {"seq": sequence, "type": "request", "command": command,
                   "arguments": arguments}
        try:
            self.process.stdin.write((json.dumps(message) + "\n").encode())
            async def exchange():
                await self.process.stdin.drain()
                return await future if future is not None else None
            return await asyncio.wait_for(exchange(), self.timeout)
        finally:
            self.pending.pop(sequence, None)
            if future is not None and not future.done():
                future.cancel()

    async def request(self, command, arguments):
        return await self.send(command, arguments)

    async def open(self, workspace, name="index.ts"):
        # 'open' has no required protocol response; the next query is the barrier.
        await self.send("open", {"file": str(workspace / name),
                                 "projectRootPath": str(workspace)}, response=False)

    async def close(self):
        try:
            return await stop_group(self.process) if self.process else {"passed": True}
        finally:
            if self.reader:
                self.reader.cancel()
                await asyncio.gather(self.reader, return_exceptions=True)
            if self.process and self.process.stdin:
                self.process.stdin.close()
            if self.stderr:
                self.stderr.close()


async def together(coroutines):
    tasks = [asyncio.create_task(c) for c in coroutines]
    try:
        return await asyncio.gather(*tasks)
    finally:
        for task in tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


def make_workspace(root, marker):
    root.mkdir()
    (root / "index.ts").write_text('import { value } from "@workspace/value";\nexport const marker = value;\n')
    target = f"values_{marker}.ts"
    (root / target).write_text(f'export const value = "{marker}" as const;\n')
    (root / "tsconfig.json").write_text(json.dumps({
        "compilerOptions": {"noLib": True, "types": [], "strict": True,
                            "baseUrl": ".", "paths": {"@workspace/value": [f"./{target}"]}},
        "files": ["index.ts"]}) + "\n")
    return root


def input_digest(workspaces):
    digest = hashlib.sha256()
    for index, workspace in enumerate(workspaces):
        for path in sorted(workspace.iterdir()):
            digest.update(f"{index}/{path.name}\0".encode())
            digest.update(path.read_bytes())
    return digest.hexdigest()


async def query(server, workspace, marker, observation=None):
    started = time.perf_counter() if observation is not None else None
    body = await server.request("quickinfo", {"file": str(workspace / "index.ts"),
                                              "line": 2, "offset": 14})
    if observation is not None:
        observation.update(latency_ms=(time.perf_counter() - started) * 1000, response=body)
    if not body or body.get("displayString") != f'const marker: "{marker}"':
        raise RuntimeError(f"wrong workspace result: expected {marker}, got {body!r}")
    return body


async def update_version(server, workspace, result):
    # Edit the already-open dependency, not the on-disk fixture or the query file.
    path = workspace / "values_WORKSPACE_A.ts"
    old_line = path.read_text().rstrip("\n")
    new_line = old_line.replace('"WORKSPACE_A"', '"WORKSPACE_V1"')
    assert new_line != old_line and old_line.isascii()
    started = time.perf_counter()
    ack = await server.request("updateOpen", {"changedFiles": [{
        "fileName": str(path), "textChanges": [{
            "start": {"line": 1, "offset": 1},
            "end": {"line": 1, "offset": len(old_line) + 1}, "newText": new_line}]}]})
    result["edit_ack_ms"] = (time.perf_counter() - started) * 1000
    if ack is not True:
        raise RuntimeError(f"unexpected updateOpen acknowledgement: {ack!r}")
    first = result["first_query"] = {}
    try:
        # No retry or polling: the first response is the freshness oracle.
        await query(server, workspace, "WORKSPACE_V1", first)
    finally:
        result["edit_to_first_query_ms"] = (time.perf_counter() - started) * 1000


class Sampler:
    def __init__(self, servers, path, interval):
        self.servers, self.interval = servers, interval
        self.output = path.open("x")
        self.rows, self.phase = [], "first_load"
        self.started, self.done, self.task = time.perf_counter(), asyncio.Event(), None
        self.lock = asyncio.Lock()

    def collect(self, phase):
        groups = {s.process.pid for s in self.servers}
        members = group_members(groups)
        errors = []
        if not groups.issubset({p["pid"] for p in members}):
            errors.append("a service leader is missing")
        driver = process_stat(os.getpid())
        rows = []
        for info in members + [driver]:
            try:
                memory = parse_rollup(Path(f'/proc/{info["pid"]}/smaps_rollup').read_text())
                if process_stat(info["pid"])["start_ticks"] != info["start_ticks"]:
                    raise RuntimeError("PID reused during sample")
                rows.append({**info, **memory,
                             "role": "driver" if info["pid"] == os.getpid() else "service"})
            except (OSError, KeyError, RuntimeError) as error:
                errors.append(f'pid={info["pid"]}: {error}')
        return {"elapsed_ms": (time.perf_counter() - self.started) * 1000,
                "phase": phase, "processes": rows, "complete": not errors,
                "errors": errors,
                "service_pss_kib": sum(p["pss_kib"] for p in rows if p["role"] == "service"),
                "service_rss_kib": sum(p["rss_kib"] for p in rows if p["role"] == "service"),
                "total_pss_kib": sum(p["pss_kib"] for p in rows),
                "total_rss_kib": sum(p["rss_kib"] for p in rows)}

    async def record(self, phase=None):
        async with self.lock:
            if phase is not None:
                self.phase = phase
            row = await asyncio.to_thread(self.collect, self.phase)
            self.rows.append(row)
            self.output.write(json.dumps(row) + "\n")
            self.output.flush()

    async def run(self):
        while not self.done.is_set():
            await self.record()
            try:
                await asyncio.wait_for(self.done.wait(), self.interval)
            except asyncio.TimeoutError:
                pass

    async def close(self):
        self.done.set()
        try:
            if self.task:
                await self.task
        finally:
            self.output.close()


async def warm_queries(args, clients, servers, workspace, marker, path, include_response=False):
    gate, ready = asyncio.Event(), asyncio.Event()
    ready_count = inflight = maximum = 0
    observations = []

    async def client(index):
        nonlocal ready_count, inflight, maximum
        ready_count += 1
        if ready_count == clients:
            ready.set()
        await gate.wait()
        for iteration in range(args.rounds):
            observation = {"client": index, "iteration": iteration}
            started = time.perf_counter()
            inflight += 1
            maximum = max(maximum, inflight)
            try:
                await query(servers[index % len(servers)], workspace, marker, observation)
                observation["latency_ms"] = (time.perf_counter() - started) * 1000
            finally:
                observations.append(observation)
                inflight -= 1

    tasks = [asyncio.create_task(client(i)) for i in range(clients)]
    try:
        await ready.wait()
        started = time.perf_counter()
        gate.set()
        await asyncio.gather(*tasks)
        elapsed = time.perf_counter() - started
    finally:
        for task in tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        # Flush completed queries, including stale responses, outside timing.
        with path.open("x") as output:
            for row in observations:
                response = row.get("response")
                if isinstance(response, dict):
                    row["display_string"] = response.get("displayString")
                output.write(json.dumps(row if include_response else {
                    key: val for key, val in row.items() if key != "response"}) + "\n")
    answer = observations[0]["response"]
    if any(row["response"] != answer for row in observations) or maximum != clients:
        raise RuntimeError("query equivalence or concurrent-client check failed")
    latencies = [row["latency_ms"] for row in observations]
    return {"peak_inflight_client_requests": maximum,
            "completed_queries": len(latencies), "warm_wall_ms": elapsed * 1000,
            "throughput_queries_per_second": len(latencies) / elapsed,
            "p50_query_ms": percentile(latencies, 0.5),
            "p95_query_ms": percentile(latencies, 0.95),
            "answer_sha256": hashlib.sha256(json.dumps(answer, sort_keys=True).encode()).hexdigest()}


async def run_case(args, root, mode, clients, trial, command, workspace, group=None):
    directory = root / f"clients-{clients}-trial-{trial}-{group or mode}"
    directory.mkdir()
    servers = [TsServer(command, directory / f"service-{i}", args.timeout)
               for i in range(clients if mode == "independent" else 1)]
    result = {"mode": mode, "clients": clients, "trial": trial,
              "service_instances": len(servers), "passed": False}
    if group:
        result.update(group=group, initial_queries=[], cache_hit_rate=None)
    sampler = None
    try:
        began = time.perf_counter()
        await together(s.start() for s in servers)
        result["protocol_ready_ms_per_service"] = [s.startup_ms for s in servers]
        sampler = Sampler(servers, directory / "memory.jsonl", args.sample_interval)
        sampler.task = asyncio.create_task(sampler.run())

        async def load(server, observation=None):
            started = time.perf_counter()
            await server.open(workspace)
            if group:
                await server.open(workspace, "values_WORKSPACE_A.ts")
            await query(server, workspace, "WORKSPACE_A", observation)
            return (time.perf_counter() - started) * 1000

        if group:
            loads = result["first_load_ms_per_service"] = []
            for client in range(clients):
                first = {"client": client}
                result["initial_queries"].append(first)
                if client < len(servers):
                    loads.append(await load(servers[client], first))
                    result["all_services_loaded_ms"] = (time.perf_counter() - began) * 1000
                else:
                    await query(servers[0], workspace, "WORKSPACE_A", first)
        else:
            result["first_load_ms_per_service"] = await together(load(s) for s in servers)
            result["all_services_loaded_ms"] = (time.perf_counter() - began) * 1000
            # Preserve the default smoke's extra unmeasured warmup per client.
            await sampler.record("warmup")
            await together(query(servers[i % len(servers)], workspace, "WORKSPACE_A")
                           for i in range(clients))
        await sampler.record("warm_queries")
        result.update(await warm_queries(args, clients, servers, workspace, "WORKSPACE_A",
                                         directory / "queries.jsonl", include_response=bool(group)))
        await sampler.record()
        if group == "G2":
            await sampler.record("version_update")
            update = result["version_update"] = {}
            await update_version(servers[0], workspace, update)
            await sampler.record("v1_warm_queries")
            update["warm_queries"] = await warm_queries(args, clients, servers, workspace,
                                                        "WORKSPACE_V1", directory / "queries-v1.jsonl",
                                                        include_response=True)
            await sampler.record()
        result.update(cache_hit_rate=None, passed=True)
    except asyncio.CancelledError:
        result["passed"], result["error"] = False, "case cancelled or timed out"
        raise
    except Exception as error:
        result["error"] = f"{type(error).__name__}: {error}"
    finally:
        async def finalize():
            try:
                if sampler:
                    await sampler.close()
                    result["memory_complete"] = bool(sampler.rows) and all(r["complete"] for r in sampler.rows)
                    for metric in ("service_pss_kib", "service_rss_kib", "total_pss_kib", "total_rss_kib"):
                        result[f"sampled_peak_{metric}"] = max((r[metric] for r in sampler.rows), default=None)
                    if not result["memory_complete"]:
                        result["passed"] = False
            except Exception as error:
                result["passed"], result["sampler_error"] = False, str(error)
            finally:
                cleanup = await asyncio.gather(*(s.close() for s in servers), return_exceptions=True)
                result["cleanup"] = [str(x) if isinstance(x, BaseException) else x for x in cleanup]
                if any(isinstance(x, BaseException) or not x["passed"] for x in cleanup):
                    result["passed"] = False

        try:
            await finish_cleanup(finalize())
        except asyncio.CancelledError:
            result["passed"], result["error"] = False, "cancelled during cleanup"
            raise
        finally:
            dump(directory / "result.json", result)
    return result


async def check_isolation(command, directory, timeout, workspaces):
    server = TsServer(command, directory, timeout)
    try:
        await server.start()
        for workspace in workspaces:
            await server.open(workspace)
        # Require each tsconfig and its alias mapping, not just file routing.
        for index in (0, 1, 0):
            workspace = workspaces[index]
            project = await server.request("projectInfo", {"file": str(workspace / "index.ts"),
                                                           "needFileNameList": False})
            if not project or Path(project["configFileName"]).resolve() != workspace / "tsconfig.json":
                raise RuntimeError(f"wrong configured project: {project}")
            await query(server, workspace, f"WORKSPACE_{'AB'[index]}")
    finally:
        cleanup = await finish_cleanup(server.close())
    if not cleanup["passed"]:
        raise RuntimeError(f"isolation service cleanup failed: {cleanup}")
    return {"passed": True, "scope": "read-only TypeScript project results; not OS sandbox isolation",
            "cleanup": cleanup}


def script_provenance(script):
    try:
        commit = subprocess.check_output(["git", "-C", str(script.parent), "rev-parse", "HEAD"],
                                         text=True, stderr=subprocess.DEVNULL).strip()
    except (OSError, subprocess.CalledProcessError):
        commit = None  # Source archives need not have Git metadata.
    return {"benchmark_sha256": hashlib.sha256(script.read_bytes()).hexdigest(), "runbay_commit": commit}


async def run(args):
    root = args.out_dir.resolve()
    root.mkdir(parents=True, exist_ok=False)  # Never overwrite a previous run.
    command = [str(args.node), "--max-old-space-size=128", str(args.tsserver),
               "--disableAutomaticTypingAcquisition", "--noGetErrOnBackgroundUpdate"]
    workspaces = [make_workspace(root / name, f"WORKSPACE_{name}") for name in ("A", "B")]
    before = input_digest(workspaces)
    package = json.loads((args.tsserver.parent.parent / "package.json").read_text())
    report = {"schema_version": 1, "benchmark": "standalone_tsserver_sharing",
              "runbay_native_shared_service": False, "status": "running", "cases": [],
              "fixture": "small generated read-only TS projects; no default library",
              "input_sha256": before, "typescript_version": package["version"],
              "node_version": subprocess.check_output([str(args.node), "--version"], text=True).strip(),
              **script_provenance(Path(__file__).resolve()),
              "host": dict(zip(("system", "node", "release", "version", "machine"), os.uname())),
              "config": {"clients": args.clients, "repeats": args.repeats, "rounds": args.rounds,
                         "timeout_seconds": args.timeout, "case_timeout_seconds": args.case_timeout,
                         "sample_interval_seconds": args.sample_interval, "command": command,
                         "cpu_affinity": sorted(os.sched_getaffinity(0)),
                         "nice": os.getpriority(os.PRIO_PROCESS, 0),
                         "v8_old_space_mib_per_service": 128, "hard_group_memory_limit": False},
              "memory_scope": "sampled service process groups plus separately labeled driver; after protocol ready",
              "cache_hit_rate": None, "agent_density_gain": None}
    version_study = args.version_study
    clients_per_run = [2] if version_study else args.clients
    if version_study:
        report.update(benchmark="standalone_tsserver_version_study",
                      edit_transport="tsserver updateOpen (in-memory dependency edit)",
                      initial_query_scope="client-observed, may include pending open/project load; not disjoint from first load")
        report["config"]["clients"] = clients_per_run
    dump(root / "results.json", report)
    loop, current = asyncio.get_running_loop(), asyncio.current_task()
    loop.add_signal_handler(signal.SIGTERM, current.cancel)
    code = 0
    try:
        for clients in clients_per_run:
            for trial in range(1, args.repeats + 1):
                if version_study:
                    groups = [("independent", "G0"), ("shared", "G1"), ("shared", "G2")]
                    offset = (trial - 1) % len(groups)
                    groups = groups[offset:] + groups[:offset]
                else:
                    groups = [("independent", None), ("shared", None)]
                    if trial % 2 == 0:
                        groups.reverse()
                paired = []
                for mode, group in groups:
                    result = await asyncio.wait_for(
                        run_case(args, root, mode, clients, trial, command, workspaces[0], group),
                        args.case_timeout)
                    report["cases"].append(result)
                    dump(root / "results.json", report)
                    if not result["passed"]:
                        raise RuntimeError(f"case failed: {result}")
                    paired.append(result["answer_sha256"])
                if len(set(paired)) != 1:
                    raise RuntimeError("independent/shared answer mismatch")
        report["isolation"] = await asyncio.wait_for(
            check_isolation(command, root / "isolation", args.timeout, workspaces), args.case_timeout)
        report["status"] = "passed"
    except (Exception, asyncio.CancelledError) as error:
        report["status"], report["error"] = "failed", f"{type(error).__name__}: {error}"
        code = 130 if isinstance(error, asyncio.CancelledError) else 1
    finally:
        report["inputs_unchanged"] = input_digest(workspaces) == before
        if not report["inputs_unchanged"]:
            report["status"], code = "failed", 1
        dump(root / "results.json", report)
        loop.remove_signal_handler(signal.SIGTERM)
    print(json.dumps({"status": report["status"], "output": str(root / "results.json"),
                      "cases": len(report["cases"])}))
    return code


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--tsserver", type=Path, required=True, help="absolute path to TypeScript lib/tsserver.js")
    parser.add_argument("--node", type=Path, default=Path(shutil.which("node") or "/usr/bin/node"))
    parser.add_argument("--out-dir", type=Path, required=True, help="new directory, must not exist")
    parser.add_argument("--clients", nargs="+", type=int,
                        help="positive client counts (default: 1 2; version study requires 2)")
    parser.add_argument("--version-study", action="store_true",
                        help="run G0/G1/G2 with two clients instead of the default smoke matrix")
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--rounds", type=int, default=20)
    parser.add_argument("--timeout", type=float, default=10)
    parser.add_argument("--case-timeout", type=float, default=60)
    parser.add_argument("--sample-interval", type=float, default=0.05)
    args = parser.parse_args()
    if not sys.platform.startswith("linux"):
        parser.error("PSS sampling requires Linux procfs")
    if min(args.repeats, args.rounds, args.timeout, args.case_timeout, args.sample_interval) <= 0:
        parser.error("counts and timeouts must be positive")
    if args.version_study and args.clients not in (None, [2]):
        parser.error("--version-study requires --clients 2 (or omit --clients)")
    if args.clients is None:
        args.clients = [2] if args.version_study else [1, 2]
    if any(c <= 0 for c in args.clients):
        parser.error("client counts must be positive")
    if len(set(args.clients)) != len(args.clients):
        parser.error("duplicate client counts")
    args.node, args.tsserver = args.node.resolve(), args.tsserver.resolve()
    if not args.node.is_file() or not args.tsserver.is_file():
        parser.error("node and tsserver must exist")
    parse_rollup(Path("/proc/self/smaps_rollup").read_text())
    try:
        return asyncio.run(run(args))
    except KeyboardInterrupt:
        return 130


if __name__ == "__main__":
    sys.exit(main())
