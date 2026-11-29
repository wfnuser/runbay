"""Measure L0 file-mapping PSS with all sandboxed readers resident at the same time.

Usage: python3 scripts/bench/storage_pss.py TARGET_STORAGE_STUDY TEMP_PARENT
Requires Linux procfs and bubblewrap. No model requests.
"""
import json
import mmap
from pathlib import Path
import subprocess
import sys
import tempfile


def worker():
    with open("/data", "rb") as f, mmap.mmap(f.fileno(), 0, access=mmap.ACCESS_READ) as pages:
        checksum = sum(pages[::mmap.PAGESIZE])
        print("ready", flush=True)
        if input() != "sample":
            raise ValueError("expected sample barrier")
        mapped = {}
        active = False
        for line in Path("/proc/self/smaps").read_text().splitlines():
            if "-" in line.split()[0]:
                active = line.endswith(" /data")
            elif active and line.split()[0] in {"Pss:", "Rss:"}:
                mapped[line.split()[0][:-1]] = int(line.split()[1])
        rollup = Path("/proc/self/smaps_rollup").read_text().splitlines()
        total = next(int(line.split()[1]) for line in rollup if line.startswith("Pss:"))
        print(json.dumps([mapped["Pss"], mapped["Rss"], total, checksum]), flush=True)
        sys.stdin.readline()  # Keep this mapping alive until everyone has sampled.


def sample(root, mode, n):
    procs = []
    try:
        for i in range(n):
            data = root / mode / str(i) / "data"
            args = ["bwrap", "--unshare-all", "--die-with-parent", "--ro-bind", "/usr", "/usr",
                    "--symlink", "usr/lib", "/lib", "--symlink", "usr/bin", "/bin",
                    "--proc", "/proc", "--dev", "/dev", "--ro-bind", str(Path(__file__).resolve()), "/probe.py",
                    "--ro-bind", str(data), "/data", "/usr/bin/python3", "-I", "-S", "/probe.py", "--worker"]
            if Path("/lib64").is_dir():
                args[1:1] = ["--symlink", "usr/lib64", "/lib64"]
            procs.append(subprocess.Popen(args, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True))
        for p in procs:
            if p.stdout.readline().strip() != "ready":
                raise RuntimeError("sandbox failed before reaching the sample barrier")
        for p in procs:
            p.stdin.write("sample\n")
            p.stdin.flush()
        rows = [json.loads(p.stdout.readline()) for p in procs]
        if len({r[3] for r in rows}) != 1:
            raise RuntimeError("readers observed different contents")
        return {"case": "memory", "mode": mode, "workers": n, "input_MiB": 4,
                "unique_inodes": len({(root / mode / str(i) / "data").stat().st_ino for i in range(n)}),
                "file_PSS_KiB": sum(r[0] for r in rows), "file_RSS_KiB": sum(r[1] for r in rows),
                "total_process_PSS_KiB": sum(r[2] for r in rows)}
    finally:
        for p in procs:
            p.stdin.close()
        for p in procs:
            try:
                p.wait(timeout=5)
            except subprocess.TimeoutExpired:
                p.kill()
                p.wait()


if __name__ == "__main__":
    if sys.argv[1:] == ["--worker"]:
        worker()
    else:
        binary, parent = sys.argv[1:]
        with tempfile.TemporaryDirectory(dir=parent) as folder:
            root = Path(folder).resolve()
            subprocess.run([binary, "l0", str(root), "50", "4"], check=True)
            for n in (20, 50):
                for mode in ("private", "shared"):
                    print(json.dumps(sample(root, mode, n)), flush=True)
