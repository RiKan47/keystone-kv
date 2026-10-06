#!/usr/bin/env python3
"""Run repeatable local TCP workloads and capture results plus environment."""

import argparse
import datetime
import json
import os
import pathlib
import platform
import subprocess
import tempfile

from walkthrough import server


def environment(root):
    cpu = "unknown"
    if pathlib.Path("/proc/cpuinfo").exists():
        for line in pathlib.Path("/proc/cpuinfo").read_text().splitlines():
            if line.startswith(("model name", "CPU part")):
                cpu = line.split(":", 1)[1].strip()
                break
    return {
        "timestamp_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "source_commit": subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=root, text=True).strip(),
        "working_tree_dirty": bool(subprocess.check_output(["git", "status", "--porcelain"], cwd=root, text=True).strip()),
        "os": platform.system(), "kernel": platform.release(), "architecture": platform.machine(),
        "cpu": cpu, "logical_cpus": os.cpu_count(),
        "available_cpus": len(os.sched_getaffinity(0)) if hasattr(os, "sched_getaffinity") else os.cpu_count(),
        "transport": "loopback TCP; client and server share this host",
        "persistence": "disabled", "replication": "disabled", "pipeline_depth": 1,
        "timing": "per-command round trip; workload throughput includes client connection setup",
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--requests", type=int, default=20000)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--clients", type=int, nargs="+", default=[1, 8, 32])
    parser.add_argument("--output", type=pathlib.Path, default=pathlib.Path("benchmark-results.json"))
    args = parser.parse_args()
    if not 1 <= args.requests <= 1_000_000 or not 1 <= args.repeats <= 20:
        parser.error("requests must be 1..1000000 and repeats 1..20")
    if any(not 1 <= n <= 128 for n in args.clients):
        parser.error("clients must be 1..128")
    root = pathlib.Path(__file__).resolve().parents[1]
    report = {"environment": environment(root), "runs": []}
    with tempfile.TemporaryDirectory(prefix="keystone-benchmark-") as directory:
        binary = pathlib.Path(directory) / "keystone"
        bench = pathlib.Path(directory) / "kvbench"
        for path, package in [(binary, "./cmd/keystone"), (bench, "./cmd/kvbench")]:
            subprocess.run(["go", "build", "-o", str(path), package], cwd=root, check=True)
        for clients in args.clients:
            for repeat in range(args.repeats):
                with server(binary) as address:
                    result = subprocess.check_output([
                        str(bench), "-addr", f"{address[0]}:{address[1]}",
                        "-clients", str(clients), "-requests", str(args.requests),
                    ], text=True, timeout=180)
                    run = json.loads(result)
                    if run["completed"] != args.requests or run["reads"]+run["writes"] != args.requests:
                        raise RuntimeError("benchmark returned incomplete counts")
                    run["repeat"] = repeat+1
                    report["runs"].append(run)
                    print(f"clients={clients} run={repeat+1}: {run['ops_per_second']:.0f} ops/s, p99={run['p99_ms']:.3f} ms")
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2)+"\n")
    print(f"Saved {len(report['runs'])} successful runs to {args.output}")


if __name__ == "__main__":
    main()
