#!/usr/bin/env python3
"""Fills the disk of one node of three, and checks that nothing acknowledged is lost.

Linux only, and it needs sudo: the node's disk is a small file system in memory. The node must
stop by itself, with an error, once it cannot store an entry; the other two must go on; and with
more room the node must come back with every write that was acknowledged.

    python3 scripts/full_disk.py target/release/node
"""
import http.client
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
import types

from measure_freezes import HTTP_PORT, Cluster

FULL = 3
VALUE = "x" * 65536


def request(i, method, path, body=None):
    """The JSON answer of node `i`, or None if there was none."""
    connection = http.client.HTTPConnection("127.0.0.1", HTTP_PORT + i, timeout=5)
    try:
        connection.request(method, path, body, {"Content-Type": "application/json"})
        return json.loads(connection.getresponse().read())
    except (OSError, http.client.HTTPException, ValueError):
        return None
    finally:
        connection.close()


def write(cluster, key):
    """Writes one value through whichever node takes it. True once it is acknowledged."""
    body = json.dumps({"value": key + VALUE})
    for i in cluster.ids:
        answer = request(i, "PUT", f"/kv/{key}", body)
        if answer and answer.get("applied"):
            return True
    return False


def write_until(cluster, acknowledged, condition, seconds, what):
    end = time.monotonic() + seconds
    while not condition():
        if time.monotonic() > end:
            sys.exit(f"timed out waiting until {what}")
        key = f"key-{len(acknowledged)}"
        if write(cluster, key):
            acknowledged.append(key)


def main():
    if len(sys.argv) != 2:
        sys.exit(__doc__)
    directory = tempfile.mkdtemp(prefix="quorum-full-disk-")
    disk = os.path.join(directory, f"node{FULL}")
    os.mkdir(disk)
    size = f"uid={os.getuid()},size="
    subprocess.run(["sudo", "mount", "-t", "tmpfs", "-o", size + "8m", "quorum", disk], check=True)
    options = types.SimpleNamespace(snapshot_threshold=10000, election_timeout_ms=1000)
    # Every node must answer from its own copy, or the check at the end would only ask the leader.
    cluster = Cluster(
        os.path.abspath(sys.argv[1]), 3, directory, options, reads="QUORUM_FOLLOWER_READS"
    )
    try:
        cluster.wait(lambda all: any(h["role"] == "Leader" for h in all), 60, "a leader is elected")
        acknowledged = []
        node = cluster.processes[FULL]
        write_until(cluster, acknowledged, lambda: node.poll() is not None, 60, "the disk is full")
        with open(cluster.logs[FULL], errors="replace") as log:
            text = log.read()
        assert node.returncode != 0, "the node with the full disk ended as if all were well"
        assert "halting node" in text, text[-3000:]
        at_stop = len(acknowledged)
        assert at_stop > 50, f"only {at_stop} writes before the disk was full"

        enough = at_stop + 50
        write_until(cluster, acknowledged, lambda: len(acknowledged) >= enough, 60, "two nodes go on")

        subprocess.run(["sudo", "mount", "-o", "remount," + size + "64m", disk], check=True)
        cluster.start(FULL)
        cluster.wait(
            lambda all: len({h["last_applied"] for h in all}) == 1, 60, "the node has caught up"
        )
        for i in cluster.ids:
            for key in acknowledged:
                answer = request(i, "GET", f"/kv/{key}")
                assert answer and answer["value"] == key + VALUE, f"node {i} lost {key}"
        print(
            f"ok: the node stopped after {at_stop} writes, the others took {enough - at_stop} more, "
            f"and all {len(acknowledged)} are on every node"
        )
    finally:
        cluster.stop()
        subprocess.run(["sudo", "umount", disk], check=False)
        shutil.rmtree(directory, ignore_errors=True)


if __name__ == "__main__":
    main()
