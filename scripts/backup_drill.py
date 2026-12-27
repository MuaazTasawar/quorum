#!/usr/bin/env python3
"""Rehearses the loss of a cluster: backup under load, everything deleted, restore, check.

Starts three nodes on this machine, fills them, and keeps writing while a backup is downloaded.
Then the nodes are killed and their data deleted, a new cluster is restored from the backup, and
every write acknowledged before the backup was asked for must be there, on every node. Also
reports how long each part took and how long the slowest write waited meanwhile.

    python3 scripts/backup_drill.py target/release/node --megabytes 1000
"""
import argparse
import http.client
import json
import os
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import types

from measure_freezes import HTTP_PORT, Cluster

VALUE = 65536


def value(key):
    return (key + "-") * (VALUE // (len(key) + 1))


class Client:
    """Requests to one node over one connection."""

    def __init__(self, node):
        self.connection = http.client.HTTPConnection("127.0.0.1", HTTP_PORT + node, timeout=30)

    def request(self, method, path, body=None):
        self.connection.request(method, path, body, {"Content-Type": "application/json"})
        return json.loads(self.connection.getresponse().read())

    def write(self, key):
        answer = self.request("PUT", f"/kv/{key}", json.dumps({"value": value(key)}))
        if not answer.get("applied"):
            sys.exit(f"{key} was not written: {answer}")


def in_parallel(work, items, threads=8):
    failed = []

    def one(part):
        try:
            work(part)
        except BaseException as error:  # SystemExit would only end this thread
            failed.append(error)

    running = [threading.Thread(target=one, args=(items[i::threads],)) for i in range(threads)]
    for thread in running:
        thread.start()
    for thread in running:
        thread.join()
    if failed:
        sys.exit(f"failed: {failed[0]!r}")


class Writer(threading.Thread):
    """Writes one value after another and remembers which were acknowledged when."""

    def __init__(self, leader):
        super().__init__(daemon=True)
        self.client = Client(leader)
        self.done = []
        self.stopping = threading.Event()

    def run(self):
        while not self.stopping.is_set():
            key = f"live-{len(self.done)}"
            started = time.monotonic()
            self.client.write(key)
            self.done.append((key, started, time.monotonic()))

    def slowest(self, since, until):
        return max((e - s for _, s, e in self.done if e >= since and s <= until), default=0) * 1000


def leader_of(cluster):
    health = cluster.wait(
        lambda all: any(h["role"] == "Leader" for h in all) and all_agree(all),
        120,
        "a leader is elected and known to all",
    )
    return next(i for i, h in health.items() if h["role"] == "Leader")


def all_agree(health):
    return len({h["leader_hint"] for h in health}) == 1


def download(node, path):
    """Saves a backup as `curl --fail --output` would. Returns the log index it reaches."""
    connection = http.client.HTTPConnection("127.0.0.1", HTTP_PORT + node, timeout=600)
    connection.request("GET", "/admin/backup")
    answer = connection.getresponse()
    if answer.status != 200:
        sys.exit(f"no backup: {answer.status} {answer.read()}")
    with open(path, "wb") as file:
        shutil.copyfileobj(answer, file, 1 << 20)
    if os.path.getsize(path) != int(answer.headers["Content-Length"]):
        sys.exit("the download was cut off")
    return int(answer.headers["Quorum-Backup-Index"])


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("node", help="path of the node binary")
    parser.add_argument("--megabytes", type=int, default=500, help="how much data to back up")
    parser.add_argument("--directory", help="where to keep the data (default: temp)")
    given = parser.parse_args()
    binary = os.path.abspath(given.node)
    directory = tempfile.mkdtemp(prefix="quorum-backup-", dir=given.directory)
    options = types.SimpleNamespace(snapshot_threshold=2000, election_timeout_ms=1000)
    # Every node answers from its own copy, so that each is checked at the end.
    cluster = Cluster(binary, 3, directory, options, reads="QUORUM_FOLLOWER_READS")
    try:
        leader = leader_of(cluster)
        stored = [f"stored-{n}" for n in range(given.megabytes * 1_000_000 // VALUE)]
        in_parallel(lambda keys: [c.write(k) for c in [Client(leader)] for k in keys], stored)
        writer = Writer(leader)
        writer.start()
        time.sleep(10)
        asked = time.monotonic()
        file = os.path.join(directory, "saved.snap")
        index = download(leader, file)
        got = time.monotonic()
        time.sleep(2)
        writer.stopping.set()
        writer.join()
        cluster.check_running()
        size = os.path.getsize(file) / 1e6
        promised = stored + [k for k, _, end in writer.done if end < asked]
        print(f"backup of {size:.0f} MB, to index {index}: {got - asked:.1f} s")
        print(
            f"slowest of the 64 KB writes: {writer.slowest(asked - 10, asked):.0f} ms in the 10 s "
            f"before it, {writer.slowest(asked, got):.0f} ms during it"
        )

        cluster.stop()
        for i in cluster.ids:
            shutil.rmtree(os.path.join(directory, f"node{i}"))
        subprocess.run([binary, "check-backup", file], check=True)
        started = time.monotonic()
        for i in cluster.ids:
            subprocess.run(
                [binary, "restore", file],
                env=cluster.environment(i),
                check=True,
                stdout=subprocess.DEVNULL,
            )
        restored = time.monotonic()
        for i in cluster.ids:
            cluster.start(i)
        leader = leader_of(cluster)
        Client(leader).write("after")
        up = time.monotonic()
        print(f"restored on 3 nodes in {restored - started:.1f} s, writable {up - restored:.1f} s later")

        def check(node):
            def keys(part):
                client = Client(node)
                for key in part:
                    if client.request("GET", f"/kv/{key}")["value"] != value(key):
                        sys.exit(f"node {node} lost {key}")

            return keys

        for i in cluster.ids:
            in_parallel(check(i), promised + ["after"])
        print(f"ok: all {len(promised)} writes acknowledged before the backup are on every node")
    finally:
        cluster.stop()
        shutil.rmtree(directory, ignore_errors=True)


if __name__ == "__main__":
    main()
