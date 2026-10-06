#!/usr/bin/env python3
"""Exercise the server with RESP2 using only the Python standard library."""

import argparse
import socket
import time


def encode_command(*args):
    encoded = [arg.encode() for arg in args]
    request = f"*{len(encoded)}\r\n".encode()
    for arg in encoded:
        request += f"${len(arg)}\r\n".encode() + arg + b"\r\n"
    return request


def read_response(stream):
    line = stream.readline()
    if not line.endswith(b"\r\n"):
        raise RuntimeError("connection closed or invalid response")
    kind, payload = line[:1], line[1:-2]
    if kind == b"-":
        raise RuntimeError(payload.decode())
    if kind == b"$":
        size = int(payload)
        if size == -1:
            return None
        value = stream.read(size)
        if len(value) != size or stream.read(2) != b"\r\n":
            raise RuntimeError("truncated bulk response")
        return value.decode()
    if kind == b":":
        return int(payload)
    if kind == b"+":
        return payload.decode()
    raise RuntimeError("unexpected response type")


def send(stream, *args):
    stream.write(encode_command(*args))
    stream.flush()
    return read_response(stream)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=6380)
    args = parser.parse_args()
    cases = [
        (("PING",), "PONG"),
        (("SET", "demo:greeting", "hello"), "OK"),
        (("GET", "demo:greeting"), "hello"),
        (("DEL", "demo:greeting"), 1),
        (("GET", "demo:greeting"), None),
    ]
    with socket.create_connection((args.host, args.port), timeout=3) as conn:
        with conn.makefile("rwb") as stream:
            for command, expected in cases:
                result = send(stream, *command)
                if result != expected:
                    raise RuntimeError(f"{command}: got {result!r}, expected {expected!r}")
                print(f"{' '.join(command)} -> {result!r}")

            result = send(stream, "SET", "demo:expires", "soon", "PX", "200")
            if result != "OK":
                raise RuntimeError(f"expiring SET failed: {result!r}")
            deadline = time.monotonic() + 3
            while send(stream, "GET", "demo:expires") is not None:
                if time.monotonic() >= deadline:
                    raise RuntimeError("key did not expire")
                time.sleep(0.02)
            print("SET demo:expires soon PX 200 -> expired key is missing")


if __name__ == "__main__":
    main()
