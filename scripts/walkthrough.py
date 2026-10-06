#!/usr/bin/env python3
"""Build a temporary server and demonstrate its behavior, then clean up."""

import concurrent.futures
import contextlib
import pathlib
import re
import selectors
import socket
import subprocess
import tempfile
import time

from demo import encode_command, read_response, send


@contextlib.contextmanager
def server(binary, *options, crash=False):
    process = subprocess.Popen(
        [str(binary), "-addr", "127.0.0.1:0", *options],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        with selectors.DefaultSelector() as selector:
            selector.register(process.stderr, selectors.EVENT_READ)
            if not selector.select(timeout=10):
                raise RuntimeError("server did not start within 10 seconds")
            line = process.stderr.readline()
        match = re.search(r"Keystone listening on 127\.0\.0\.1:(\d+)", line)
        if match is None:
            raise RuntimeError(f"server startup failed: {line.strip()}")
        yield ("127.0.0.1", int(match.group(1)))
    finally:
        if process.poll() is None:
            if crash:
                process.kill()
            else:
                process.terminate()
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()
            raise RuntimeError("server required forced shutdown")
        finally:
            process.stderr.close()
        if process.returncode != (-9 if crash else 0):
            raise RuntimeError(f"server exited with status {process.returncode}")


@contextlib.contextmanager
def client(address):
    with socket.create_connection(address, timeout=3) as connection:
        with connection.makefile("rwb") as stream:
            yield stream


def check(stream, expected, *args, label=""):
    result = send(stream, *args)
    if result != expected:
        raise RuntimeError(f"{args}: got {result!r}, expected {expected!r}")
    prefix = f"{label}: " if label else ""
    print(f"  {prefix}{' '.join(args)} -> {result!r}")


def demonstrate(binary):
    print("KEYSTONE KV - live walkthrough")
    print("Built from this checkout. Temporary server, random loopback port.")
    with server(binary) as address:
        with client(address) as first, client(address) as second:
            print("\n1. Two clients, one keyspace")
            check(first, "OK", "SET", "demo:color", "blue", label="client A")
            check(second, "blue", "GET", "demo:color", label="client B")

            print("\n2. An empty value differs from a missing key")
            check(first, "OK", "SET", "demo:empty", "")
            check(first, "", "GET", "demo:empty")
            check(first, None, "GET", "demo:missing")

            print("\n3. A short-lived key disappears at its deadline")
            check(first, "OK", "SET", "demo:session", "active", "PX", "200")
            deadline = time.monotonic() + 3
            while send(first, "GET", "demo:session") is not None:
                if time.monotonic() >= deadline:
                    raise RuntimeError("key did not expire")
                time.sleep(0.02)
            check(first, None, "GET", "demo:session")
            check(first, -2, "PTTL", "demo:session")
            print("  Expired keys are invisible; reads or background cleanup remove them.")

            print("\n4. Plain SET clears a previous expiration")
            check(first, "OK", "SET", "demo:color", "green", "EX", "60")
            check(first, "OK", "SET", "demo:color", "blue")
            check(first, -1, "PTTL", "demo:color")

            print("\n5. Invalid commands preserve data and keep the connection usable")
            try:
                send(first, "SET", "demo:color", "red", "EX", "0")
            except RuntimeError as error:
                if str(error) != "ERR invalid expiration":
                    raise
                print(f"  SET demo:color red EX 0 -> {error}")
            else:
                raise RuntimeError("invalid expiration was accepted")
            check(first, "blue", "GET", "demo:color")
            check(first, "PONG", "PING")

            print("\n6. Pipeline two commands without waiting between them")
            first.write(encode_command("PING") + encode_command("GET", "demo:color"))
            first.flush()
            replies = [read_response(first), read_response(first)]
            if replies != ["PONG", "blue"]:
                raise RuntimeError(f"unexpected pipeline replies: {replies!r}")
            print(f"  PING + GET demo:color -> {replies!r}, in order")

        print("\n7. Eight concurrent clients write and read separate keys")

        def worker(index):
            with client(address) as stream:
                key, value = f"demo:worker:{index}", str(index)
                if send(stream, "SET", key, value) != "OK" or send(stream, "GET", key) != value:
                    raise RuntimeError(f"client {index} lost its value")

        with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
            list(pool.map(worker, range(8)))
        print("  All eight clients received their own values. This is not a benchmark.")

    print("\n8. Restart starts with an empty store")
    with server(binary) as address:
        with client(address) as stream:
            check(stream, None, "GET", "demo:color")
    print("  Without a snapshot path, stopping the process loses its keys.")
    print("\nAll demonstrations passed. Temporary servers and build removed.")


def main():
    root = pathlib.Path(__file__).resolve().parents[1]
    with tempfile.TemporaryDirectory(prefix="keystone-demo-") as directory:
        binary = pathlib.Path(directory) / "keystone"
        subprocess.run(["go", "build", "-o", str(binary), "./cmd/keystone"], cwd=root, check=True)
        demonstrate(binary)


if __name__ == "__main__":
    main()
