#!/usr/bin/env python3
"""Local sccache reuse benchmark; Linux, one compiler invocation at a time."""
import argparse
import asyncio
import importlib.util
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import time
import tempfile

_helpers = importlib.util.spec_from_file_location(
    "sharing_helpers", Path(__file__).with_name("shared_tools_bench.py"))
common = importlib.util.module_from_spec(_helpers)
_helpers.loader.exec_module(common)

MIB = 1024 * 1024
CACHE_LIMIT = 64 * MIB
MEMORY_LIMIT = 512 * MIB  # Sampled RSS stop threshold, not a kernel limit.
DISK_LIMIT = 512 * MIB  # Checked after each build, not a quota.
LIBS = ("stable", "edited")
STEPS = (("a-cold", 0), ("b-first", 1), ("a-hot", 0), ("b-hot", 1))
ERROR_COUNTERS = ("requests_unsupported_compiler", "requests_not_cacheable",
                  "requests_not_compile", "non_cacheable_compilations", "compile_fails",
                  "cache_read_errors", "cache_write_errors", "cache_timeouts", "forced_recaches",
                  "dist_errors")


def rust_counts(report):
    stats = report["stats"]
    return {"hits": stats["cache_hits"]["counts"].get("Rust", 0),
            "misses": stats["cache_misses"]["counts"].get("Rust", 0),
            "writes": stats["cache_writes"], "requests": stats["compile_requests"],
            "errors": sum(stats[k] for k in ERROR_COUNTERS) + sum(stats["cache_errors"]["counts"].values())}


def expected(group, stage, library):
    if stage == "a-cold" or (stage == "b-first" and group == "G0"):
        return "miss"
    if stage == "b-edited" and library == "edited":
        return "miss"
    return "hit"


def check_delta(before, after, outcome):
    delta = {k: v - before[k] for k, v in after.items()}
    miss = int(outcome == "miss")
    if delta != {"hits": 1-miss, "misses": miss, "writes": miss, "requests": 1, "errors": 0}:
        raise RuntimeError(f"expected {outcome}, got stats delta {delta}")
    return delta


def fixture(source):
    source.mkdir()
    (source / "stable.rs").write_text("pub fn answer() -> u32 { 17 }\n")
    (source / "edited.rs").write_text("pub fn answer() -> u32 { 29 }\n")
    (source / "check.rs").write_text('fn main() { println!("{} {}", stable::answer(), edited::answer()); }\n')


def allocated(path):
    return sum(p.stat().st_blocks * 512 for p in path.rglob('*') if p.is_file())


def cpu_ticks(pid):
    fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
    return int(fields[11])+int(fields[13]), int(fields[12])+int(fields[14])


def validate_socket_path(path):
    raw = os.fsencode(path)
    try:
        raw.decode('utf-8', errors='strict')
    except UnicodeDecodeError as error:
        raise ValueError('sccache socket path must be valid UTF-8; refusing default TCP fallback') from error
    if len(raw) >= 100 or path.exists() or path.is_symlink():
        raise ValueError('private socket path unavailable')


def is_link_compile(argv):
    # With this fixed command line, avoid counting sccache's rustc probes.
    flags = argv[1:]
    emits_link = b'--emit=link' in flags or (b'--emit', b'link') in zip(flags, flags[1:])
    return emits_link and not any(arg == b'--print' or arg.startswith(b'--print=') for arg in flags)


def memory(groups, compiler):
    rows, raced = [], 0
    compiler_path = os.fsencode(compiler)
    for info in common.group_members(groups):
        try:
            proc = Path(f'/proc/{info["pid"]}')
            argv = (proc/'cmdline').read_bytes().split(b'\0')
            compiler_seen = (argv[0] == compiler_path and is_link_compile(argv))
            raw = (proc/'smaps_rollup').read_text()
            if common.process_stat(info['pid'])["start_ticks"] != info["start_ticks"]:
                raise RuntimeError("PID reused during sample")
            rows.append({**info, **common.parse_rollup(raw), "link_compile": compiler_seen})
        except (FileNotFoundError, ProcessLookupError):
            raced += 1  # A transient compiler/client may have exited during the scan.
    return {"processes": rows, "exited_during_sample": raced,
            "pss_kib": sum(row["pss_kib"] for row in rows), "rss_kib": sum(row["rss_kib"] for row in rows)}


async def communicate(args, env, cwd, timeout, server_groups=(), samples=None, stage=None, compiler=None):
    started = time.perf_counter()
    proc = await asyncio.create_subprocess_exec(*args, env=env, cwd=cwd, start_new_session=True,
                     stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
    async def capture():
        out, err = await proc.communicate()
        return out, err, (time.perf_counter()-started)*1000

    task = asyncio.create_task(capture())

    async def collect():
        while not task.done():
            row = await asyncio.to_thread(memory, {*server_groups, proc.pid}, compiler)
            if not set(server_groups) <= {p["pid"] for p in row["processes"]}:
                raise RuntimeError("a private sccache server is missing from memory sampling")
            row.update(stage=stage, elapsed_ms=(time.perf_counter()-started)*1000)
            samples.append(row)
            if row['rss_kib'] * 1024 > MEMORY_LIMIT:
                raise RuntimeError("sampled RSS threshold exceeded")
            await asyncio.wait({task}, timeout=0.01)

    sampler = asyncio.create_task(collect()) if samples is not None else None
    try:
        async def wait():
            if sampler:
                await asyncio.gather(task, sampler)
            return await task
        out, err, wall_ms = await asyncio.wait_for(wait(), timeout)
        if proc.returncode:
            raise RuntimeError(f"{args[0]} exited {proc.returncode}: {err.decode(errors='replace')}")
        return out.decode(), wall_ms
    finally:
        if sampler and not sampler.done():
            sampler.cancel()
            await asyncio.gather(sampler, return_exceptions=True)
        cleaned = await common.finish_cleanup(common.stop_group(proc))
        if not task.done():
            task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        if not cleaned['passed']:
            raise RuntimeError(f"command group did not exit: {cleaned}")


class Cache:
    def __init__(self, directory, socket, args):
        self.directory, self.socket, self.args, self.process = directory, socket, args, None
        self.cache = directory / 'cache'
        self.env = {"PATH": os.defpath, "HOME": str(directory), "TMPDIR": str(directory/'tmp'),
                    "XDG_CONFIG_HOME": str(directory/'config'), "XDG_CACHE_HOME": str(directory/'xdg-cache'),
                    "SCCACHE_DIR": str(self.cache), "SCCACHE_CACHE_SIZE": "64M", "SCCACHE_NO_DAEMON": "1",
                    "SCCACHE_SERVER_UDS": str(socket), "SCCACHE_IDLE_TIMEOUT": "30"}

    async def start(self):
        validate_socket_path(self.socket)
        self.directory.mkdir(mode=0o700)
        self.cache.mkdir()
        (self.directory/'tmp').mkdir()
        with (self.directory/'server.log').open('xb') as log:
            self.process = await asyncio.create_subprocess_exec(str(self.args.sccache), cwd=self.directory,
                       start_new_session=True, env=self.env | {"SCCACHE_START_SERVER": "1"}, stdout=log, stderr=log)
        end = time.monotonic() + 5
        while not self.socket.is_socket():
            if self.process.returncode is not None or time.monotonic() >= end:
                raise RuntimeError('private sccache socket did not become ready')
            await asyncio.sleep(0.02)
        initial = await self.stats()
        common.dump(self.directory/'initial-stats.json', initial)
        # Before the disk LRU initializes, v0.10.0 reports cache_size=null.
        if any(rust_counts(initial).values()) or initial['cache_size'] not in (None, 0) or any(self.cache.iterdir()):
            raise RuntimeError('cache not initially empty')

    async def stats(self):
        if self.process.returncode is not None or not self.socket.is_socket():
            raise RuntimeError('private sccache server exited or lost its socket')
        out, _ = await communicate([str(self.args.sccache), '--show-stats', '--stats-format=json'],
                                    self.env, self.directory, self.args.timeout)
        report = json.loads(out)
        strict = getattr(self.args, 'strict_versions', False)
        version = report.get('version')
        if (not isinstance(version, str) or not version or (strict and version != '0.10.0') or
                (report.get('cache_location'), report.get('max_cache_size')) != (
                    f'Local disk: "{self.cache}"', CACHE_LIMIT)):
            raise RuntimeError('unexpected sccache backend, version or capacity')
        return report

    async def close(self):
        if self.process is None:
            return {'passed': True}
        try:
            if self.process.returncode is None and self.socket.is_socket():
                await communicate([str(self.args.sccache), '--stop-server'], self.env, self.directory, 3)
                await asyncio.wait_for(self.process.wait(), 2)
        finally:
            result = await common.stop_group(self.process)
            if result['passed'] and self.socket.is_socket():
                self.socket.unlink(missing_ok=True)
        result['passed'] &= self.process.returncode == 0
        return result


async def compile_lib(args, cache, caches, source, output, name, outcome, samples, row):
    before = row['before'] = await cache.stats()
    group_ids = [c.process.pid for c in caches]
    start_ticks = [cpu_ticks(pid) for pid in group_ids]
    timing = output / (name + '.time')
    command = ['/usr/bin/time', '-f', '%U %S', '-o', str(timing), str(args.sccache), str(args.rustc),
               f'{name}.rs', '--crate-name', name, '--edition=2021', '--crate-type=rlib', '--emit=link',
               '--out-dir', str(output), '-C', 'codegen-units=1']
    row['command'] = command
    index = len(samples)
    _, row['wall_ms'] = await communicate(command, cache.env, source, args.timeout, group_ids, samples,
                                          f"{row['stage']}/{name}", compiler=args.rustc)
    # Cache writes may lag the compile response; wait for the counter outside compile wall timing.
    end = time.monotonic() + args.timeout
    while True:
        after = row['after'] = await cache.stats()
        counts = rust_counts(after)
        if outcome == 'hit' or counts['writes'] > rust_counts(before)['writes'] or counts['errors'] or time.monotonic() >= end:
            break
        await asyncio.sleep(0.02)
    row.update(check_delta(rust_counts(before), counts, outcome))
    finish_ticks = [cpu_ticks(pid) for pid in group_ids]
    client = list(map(float, timing.read_text().split()))
    hz = os.sysconf('SC_CLK_TCK')
    server = [sum(after[i]-before[i] for before, after in zip(start_ticks, finish_ticks))/hz for i in (0,1)]
    row.update(client_cpu_seconds=client, server_cpu_seconds=server,
               cpu_user_seconds=client[0]+server[0], cpu_system_seconds=client[1]+server[1])
    if len(samples) == index:
        raise RuntimeError('no memory sample during compilation')
    observed = samples[index:]
    row['link_compile_samples'] = sum(any(p['link_compile'] for p in s['processes']) for s in observed)
    row['compiler_memory_covered'] = bool(row['link_compile_samples']) if row['misses'] else None
    for field in ('pss_kib','rss_kib'):
        row['sampled_peak_'+field] = max(s[field] for s in observed)
    if not (output/f'lib{name}.rlib').stat().st_size:
        raise RuntimeError('empty output artifact')


async def run_trial(args, root, sockets, group, trial):
    directory = root / f'{group}-{trial}'
    directory.mkdir()
    source = directory / 'project'
    fixture(source)
    caches = [Cache(directory/f'cache-{i}', sockets/f'{group}-{trial}-{i}.sock', args)
              for i in range(2 if group == 'G0' else 1)]
    samples = []
    result = {'group': group, 'trial': trial, 'builds': [], 'passed': False}
    try:
        for cache in caches:
            await cache.start()
        stages = list(STEPS)
        if group == 'G2':
            stages.append(('b-edited', 1))
        for stage, worker in stages:
            if stage == 'b-edited':
                (source/'edited.rs').write_text('pub fn answer() -> u32 { 43 }\n')
            output = directory/stage
            output.mkdir()
            cache = caches[worker % len(caches)]
            build = {'stage': stage, 'worker': worker, 'libraries': []}
            result['builds'].append(build)
            for name in LIBS:
                outcome = expected(group, stage, name)
                row = {'stage': stage, 'library': name, 'expected': outcome}
                build['libraries'].append(row)
                await compile_lib(args, cache, caches, source, output, name, outcome, samples, row)
            # Always re-link without sccache and execute. Neither enters the compile/cache metrics.
            exe = output/'check'
            await communicate([str(args.rustc), 'check.rs', '--edition=2021', '-C', 'codegen-units=1',
                               '-C', 'strip=symbols', '-o', str(exe),
                               *[f'--extern={name}={output}/lib{name}.rlib' for name in LIBS]],
                              cache.env, source, args.timeout)
            actual, _ = await communicate([str(exe)], cache.env, source, args.timeout)
            build['output'] = actual.strip()
            if build['output'] != ('17 43' if stage == 'b-edited' else '17 29'):
                raise RuntimeError(f'incorrect compiled result: {build["output"]!r}')
            libs = build['libraries']
            build['compile_wall_ms'] = sum(row['wall_ms'] for row in libs)
            for key in ('hits','misses','cpu_user_seconds','cpu_system_seconds'):
                build[key] = sum(row[key] for row in libs)
            build['hit_rate'] = build['hits'] / (build['hits'] + build['misses'])
            build['compiler_misses_covered'] = sum(row['compiler_memory_covered'] is True for row in libs)
            build['memory_is_partial'] = build['compiler_misses_covered'] < build['misses']
            for key in ('sampled_peak_pss_kib','sampled_peak_rss_kib'):
                build[key] = max(row[key] for row in libs)
            build['cache_allocated_bytes'] = sum(allocated(c.cache) for c in caches)
            if allocated(root) > DISK_LIMIT:
                raise RuntimeError('experiment disk budget exceeded')
        result['passed'] = True
    except (Exception, asyncio.CancelledError) as error:
        result['error'] = f'{type(error).__name__}: {error}'
        raise
    finally:
        async def finalize():
            cleanup = await asyncio.gather(*(c.close() for c in caches), return_exceptions=True)
            result['cleanup'] = [x if isinstance(x, dict) else {'passed': False, 'error': repr(x)} for x in cleanup]
            result['passed'] &= all(c['passed'] for c in result['cleanup'])
        try:
            await common.finish_cleanup(finalize())
        except asyncio.CancelledError:
            result.update(passed=False, error='cancelled during cleanup')
            raise
        finally:
            (directory/'memory.jsonl').write_text(''.join(json.dumps(row)+'\n' for row in samples))
            common.dump(directory/'result.json', result)
    if not result['passed']:
        raise RuntimeError(f'{group}-{trial} cleanup failed')
    return result


async def run(args):
    root = args.out_dir
    root.mkdir(mode=0o700)  # Reject existing output directories.
    sockets = Path(tempfile.mkdtemp(prefix='bc-', dir=args.socket_parent))
    meta = {**common.script_provenance(Path(__file__).resolve()), 'benchmark': 'local_sccache_serial_workers',
            'cpu_affinity': sorted(os.sched_getaffinity(0)), 'nice': os.getpriority(os.PRIO_PROCESS, 0),
            'samples_interval_seconds': 0.01, 'sampled_rss_stop_mib': MEMORY_LIMIT // MIB,
            'experiment_disk_check_mib': DISK_LIMIT // MIB, 'timeout_seconds': args.timeout,
            'sample_scope': 'sampled lower bounds for service and active command groups; no checker link; '
                            'memory_is_partial marks a build with any missed compiler invocation not observed',
            'cpu_scope': 'estimate: GNU time compile client tree plus server and reaped-child tick deltas '
                         'through post-compile stats RPCs/cache writes; stats-client CPU excluded',
            'socket_directory': str(sockets), 'trials': [], 'passed': False}
    loop = asyncio.get_running_loop()
    loop.add_signal_handler(signal.SIGTERM, asyncio.current_task().cancel)
    try:
        for tool, path, flag in [('sccache',args.sccache,'--version'),('rustc',args.rustc,'--version')]:
            out, _ = await communicate([str(path), flag], {'PATH':os.defpath,'HOME':str(root)}, root, args.timeout)
            meta[tool] = out.strip()
        meta['strict_versions'] = bool(getattr(args, 'strict_versions', False))
        if meta['strict_versions'] and (
                meta['sccache'] != 'sccache 0.10.0' or not meta['rustc'].startswith('rustc 1.75.0 ')):
            raise RuntimeError('strict version check failed: expected sccache 0.10.0 and Rust 1.75.0')
        arms = ['G0','G1','G2']
        for trial in range(1, args.repeats+1):
            for group in arms:
                result = await asyncio.wait_for(run_trial(args, root, sockets, group, trial), 60)
                meta['trials'].append(result)
                common.dump(root/'results.json', meta)
            arms = arms[1:]+arms[:1]
        meta['passed'] = True
    except (Exception, asyncio.CancelledError) as error:
        meta['error'] = f'{type(error).__name__}: {error}'
        print(meta['error'], file=sys.stderr)
    finally:
        # No recursive deletion; leave any nonempty directory for diagnosis.
        if not any(sockets.iterdir()):
            sockets.rmdir()
        common.dump(root/'results.json', meta)
        loop.remove_signal_handler(signal.SIGTERM)
    print(json.dumps({'passed':meta['passed'], 'cases':len(meta['trials']), 'output':str(root/'results.json')}))
    return 0 if meta['passed'] else 1


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--sccache', type=Path, required=True)
    parser.add_argument('--rustc', type=Path, default=Path('/usr/bin/rustc'))
    parser.add_argument('--out-dir', type=Path, required=True)
    parser.add_argument('--socket-parent', type=Path, required=True)
    parser.add_argument('--repeats', type=int, choices=(1,3), default=3)
    parser.add_argument('--timeout', type=float, default=8)
    parser.add_argument('--strict-versions', action='store_true',
                        help='require exact sccache 0.10.0 and rustc 1.75.0')
    args = parser.parse_args()
    for key in ('sccache','rustc','out_dir','socket_parent'):
        setattr(args, key, getattr(args,key).resolve())
    if not Path('/usr/bin/time').is_file():
        parser.error('GNU /usr/bin/time is required')
    if (sys.platform != 'linux' or len(os.sched_getaffinity(0)) > 2 or
            os.getpriority(os.PRIO_PROCESS, 0) < 10 or not 0 < args.timeout <= 15 or
            not args.socket_parent.is_dir() or not args.out_dir.parent.is_dir()):
        parser.error('requires Linux, <=2 logical CPUs, nice >=10, timeout <=15s, and existing output/socket parents')
    return asyncio.run(run(args))


if __name__ == '__main__':
    sys.exit(main())
