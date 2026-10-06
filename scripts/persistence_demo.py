#!/usr/bin/env python3
"""Demonstrate snapshot recovery, its data-loss window, and corrupt-file refusal."""

import pathlib
import subprocess
import tempfile
import time

from walkthrough import check, client, server


def demonstrate(binary, directory):
    snapshot = pathlib.Path(directory) / "saved.snap"
    options = ("-snapshot", str(snapshot), "-snapshot-interval", "0")
    print("KEYSTONE KV - snapshot recovery")
    print("\n1. Save a checkpoint, then crash before the next checkpoint")
    with server(binary, *options, crash=True) as address:
        with client(address) as stream:
            check(stream, "OK", "SET", "demo:saved", "blue")
            check(stream, "OK", "SET", "demo:expires", "soon", "PX", "200")
            check(stream, "OK", "SAVE")
            check(stream, "OK", "SET", "demo:unsaved", "red")
    print("  Process killed with SIGKILL; shutdown saving cannot run.")
    time.sleep(0.25)
    print("\n2. Restore the last checkpoint, keeping the original expiry deadline")
    with server(binary, *options) as address:
        with client(address) as stream:
            check(stream, "blue", "GET", "demo:saved")
            check(stream, None, "GET", "demo:unsaved")
            check(stream, None, "GET", "demo:expires")
            check(stream, "OK", "SET", "demo:graceful", "green")
    print("  Saved data survives. Unsaved writes are lost. Downtime does not renew TTL.")
    print("\n3. Graceful shutdown saves the final state")
    with server(binary, *options) as address:
        with client(address) as stream:
            check(stream, "green", "GET", "demo:graceful")

    print("\n4. Corrupt snapshots are rejected before accepting clients")
    corrupt = pathlib.Path(directory) / "corrupt.snap"
    data = bytearray(snapshot.read_bytes())
    data[-1] ^= 1
    corrupt.write_bytes(data)
    result = subprocess.run(
        [str(binary), "-addr", "127.0.0.1:0", "-snapshot", str(corrupt)],
        capture_output=True, text=True, timeout=5,
    )
    if result.returncode == 0 or "checksum mismatch" not in result.stderr:
        raise RuntimeError("corrupt snapshot was not rejected")
    print("  Startup refused: snapshot checksum mismatch.")
    print("\nSnapshot demonstrations passed.")


def main():
    root = pathlib.Path(__file__).resolve().parents[1]
    with tempfile.TemporaryDirectory(prefix="keystone-persistence-") as directory:
        binary = pathlib.Path(directory) / "keystone"
        subprocess.run(["go", "build", "-o", str(binary), "./cmd/keystone"], cwd=root, check=True)
        demonstrate(binary, directory)


if __name__ == "__main__":
    main()
