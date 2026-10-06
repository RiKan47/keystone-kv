#!/usr/bin/env python3
"""Show replica catch-up, read-only behavior, disconnect, and full resync."""

import json
from contextlib import ExitStack
import pathlib
import socket
import subprocess
import tempfile
import time

from demo import send
from walkthrough import check, client, server


def wait_for(stream, command, expected, timeout=10):
    deadline = time.monotonic() + timeout
    while send(stream, *command) != expected:
        if time.monotonic() >= deadline:
            raise RuntimeError(f"timed out waiting for {command} -> {expected!r}")
        time.sleep(0.02)


def info(stream):
    return json.loads(send(stream, "INFO"))


def wait_state(stream, field, expected):
    deadline = time.monotonic() + 10
    while info(stream)[field] != expected:
        if time.monotonic() >= deadline:
            raise RuntimeError(f"timed out waiting for {field}={expected!r}")
        time.sleep(0.02)


def demonstrate(binary):
    print("KEYSTONE KV - asynchronous replication")
    with server(binary, "-replication-addr", "127.0.0.1:0") as leader:
        with client(leader) as upstream:
            endpoint = info(upstream)["replication_address"]
            check(upstream, "OK", "SET", "demo:initial", "snapshot")
        with server(binary, "-follow", endpoint) as replica:
            with client(replica) as downstream, client(leader) as upstream:
                print("\n1. Initial snapshot and ordered changes")
                wait_state(downstream, "ready", True)
                check(downstream, "snapshot", "GET", "demo:initial")
                check(upstream, "OK", "SET", "demo:streamed", "blue")
                wait_for(downstream, ("GET", "demo:streamed"), "blue")
                check(downstream, "blue", "GET", "demo:streamed")
                check(upstream, 1, "DEL", "demo:streamed", "demo:streamed")
                wait_for(downstream, ("GET", "demo:streamed"), None)
                check(downstream, None, "GET", "demo:streamed")

                print("\n2. Followers reject writes")
                try:
                    send(downstream, "SET", "demo:initial", "divergent")
                except RuntimeError as error:
                    if str(error) != "ERR replica is read-only":
                        raise
                    print(f"  Follower SET -> {error}")
                else:
                    raise RuntimeError("follower accepted a write")

                print("\n3. Absolute expiry is preserved")
                check(upstream, "OK", "SET", "demo:expiry", "short", "PX", "400")
                wait_for(downstream, ("GET", "demo:expiry"), "short")
                wait_for(downstream, ("GET", "demo:expiry"), None)
                check(downstream, -2, "PTTL", "demo:expiry")

    demonstrate_reconnect(binary)
    demonstrate_checkpoint_recovery(binary)
    print("\nReplication demonstrations passed. No quorum or failover is implied.")


def demonstrate_reconnect(binary):
    # Reserve an endpoint then let the leader bind it. These are temporary local
    # demo processes; a bind failure is reported rather than killing another process.
    with socket.socket() as reservation:
        reservation.bind(("127.0.0.1", 0))
        endpoint = f"127.0.0.1:{reservation.getsockname()[1]}"
    with ExitStack() as outer:
        leader_stack = ExitStack()
        outer.callback(leader_stack.close)
        leader = leader_stack.enter_context(server(binary, "-replication-addr", endpoint))
        replica = outer.enter_context(server(binary, "-follow", endpoint))
        with client(leader) as upstream, client(replica) as downstream:
            print("\n4. Disconnected followers retain potentially stale data")
            check(upstream, "OK", "SET", "demo:stale", "old")
            wait_for(downstream, ("GET", "demo:stale"), "old")
            leader_stack.close()
            wait_state(downstream, "connected", False)
            check(downstream, "old", "GET", "demo:stale")
            print("  INFO reports connected=false; reads still use the old copy.")

            print("\n5. Reconnect replaces the complete keyspace")
            with server(binary, "-replication-addr", endpoint) as restarted:
                with client(restarted) as new_upstream:
                    check(new_upstream, "OK", "SET", "demo:new", "fresh")
                    wait_for(downstream, ("GET", "demo:new"), "fresh")
                    wait_state(downstream, "connected", True)
                    check(downstream, None, "GET", "demo:stale")
                    check(downstream, "fresh", "GET", "demo:new")
                    print("  A fresh snapshot removes keys absent from the restarted source.")


def demonstrate_checkpoint_recovery(binary):
    with socket.socket() as reservation:
        reservation.bind(("127.0.0.1", 0))
        endpoint = f"127.0.0.1:{reservation.getsockname()[1]}"
    with tempfile.TemporaryDirectory(prefix="keystone-replica-recovery-") as directory, ExitStack() as outer:
        options = ("-replication-addr", endpoint, "-snapshot", str(pathlib.Path(directory) / "leader.snap"), "-snapshot-interval", "0")
        leader_stack = ExitStack()
        outer.callback(leader_stack.close)
        leader = leader_stack.enter_context(server(binary, *options, crash=True))
        replica = outer.enter_context(server(binary, "-follow", endpoint))
        with client(leader) as upstream, client(replica) as downstream:
            print("\n6. Replication does not make uncheckpointed writes durable")
            check(upstream, "OK", "SET", "demo:checkpointed", "saved")
            check(upstream, "OK", "SAVE")
            check(upstream, "OK", "SET", "demo:replicated-only", "unsaved")
            wait_for(downstream, ("GET", "demo:replicated-only"), "unsaved")
            check(downstream, "unsaved", "GET", "demo:replicated-only")
            leader_stack.close()
            wait_state(downstream, "connected", False)
            with server(binary, *options) as recovered:
                with client(recovered) as recovered_upstream:
                    check(recovered_upstream, "saved", "GET", "demo:checkpointed")
                    check(recovered_upstream, None, "GET", "demo:replicated-only")
                wait_state(downstream, "connected", True)
                check(downstream, "saved", "GET", "demo:checkpointed")
                check(downstream, None, "GET", "demo:replicated-only")
                print("  Resynchronization replaces the follower with the recovered checkpoint.")


def main():
    root = pathlib.Path(__file__).resolve().parents[1]
    with tempfile.TemporaryDirectory(prefix="keystone-replication-") as directory:
        binary = pathlib.Path(directory) / "keystone"
        subprocess.run(["go", "build", "-o", str(binary), "./cmd/keystone"], cwd=root, check=True)
        demonstrate(binary)


if __name__ == "__main__":
    main()
