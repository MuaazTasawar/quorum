#!/usr/bin/env python3
"""Upgrades a cluster of an older build node by node, under load and with crashes, and checks it.

Three nodes of the old build are filled and written to without a pause. Then, each time with a
node killed in between:

 1. every node is replaced by the new build, held at the old cluster version, the leader last
 2. one goes back to the old build and forward again; a new node of the old build joins and leaves
 3. the version is released, and the cluster raises it by itself
 4. the old build, started on a node of the upgraded cluster, must stop and damage nothing; a new
    node of the old build must be refused

At the end every node must have every write that was acknowledged, and the same number of keys.

    python3 scripts/upgrade_drill.py ../old/target/release/node target/release/node
"""
import argparse
import json
import os
import random
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import types

from measure_freezes import HTTP_PORT, RAFT_PORT, Cluster
from more_than_memory import Client, all_applied, check, count

PER_WRITE = 10


class MixedCluster(Cluster):
    """Every node with a build of its own."""

    def __init__(self, old, new, data, directory, options):
        self.old, self.new = old, new
        self.builds = {i: old for i in range(1, 5)}
        self.data = {i: data for i in range(1, 5)}
        if data == "mixed":
            self.data = {1: "memory", 2: "disk", 3: "disk", 4: "memory"}
        self.held = True
        self.joining = None
        super().__init__(old, 3, directory, options, reads="QUORUM_FOLLOWER_READS")

    def environment(self, i):
        env = dict(
            super().environment(i),
            QUORUM_DATA=self.data[i],
            QUORUM_JOIN="true" if i == self.joining else "false",
            RUST_LOG="info",
            NO_COLOR="1",
        )
        if self.held:
            env["QUORUM_MAX_CLUSTER_VERSION"] = "0"
        return env

    def start(self, i):
        self.binary = self.builds[i]
        super().start(i)

    def halt(self, i, kill=False):
        process = self.processes.pop(i)
        process.kill() if kill else process.terminate()
        process.wait(60)

    def restart(self, i, build=None, kill=False):
        self.halt(i, kill)
        self.builds[i] = build or self.builds[i]
        self.start(i)
        self.level()

    def level(self):
        def close(all):
            applied = [h["last_applied"] for h in all]
            return max(applied) - min(applied) < 200 and any(h["role"] == "Leader" for h in all)

        return self.wait(close, 120, "the nodes are level again")

    def crash(self):
        i = random.choice(list(self.ids))
        self.restart(i, kill=True)
        return i

    def leader(self):
        return next(i for i, h in self.level().items() if h["role"] == "Leader")

    def last_words(self, i):
        with open(self.logs[i], errors="replace") as log:
            lines = [line for line in log.read().splitlines() if line.strip()]
        return next((l for l in reversed(lines) if "ERROR" in l or l.startswith("Error")), lines[-1])


class Load(threading.Thread):
    """Writes until told to stop. A write that fails is tried again until it is acknowledged."""

    def __init__(self, first):
        super().__init__(daemon=True)
        self.next, self.done, self.slowest = first, [], 0
        self.stopping = threading.Event()
        self.failed = None

    def run(self):
        client = Client()
        try:
            while not self.stopping.is_set():
                numbers = range(self.next, self.next + PER_WRITE)
                started = time.monotonic()
                client.write(numbers, 1000)
                self.slowest = max(self.slowest, time.monotonic() - started)
                self.done.extend(numbers)
                self.next += PER_WRITE
                time.sleep(0.01)
        except BaseException as error:
            self.failed = error


def change_members(cluster, method, path="", body=None):
    """Asks the leader, again if it has just changed. Returns the status and the answer."""
    for _ in range(20):
        try:
            client = Client(cluster.leader(), timeout=120)
            status, answer = client.once(method, "/admin/members" + path, body and json.dumps(body))
        except (OSError, ValueError) as error:
            status, answer = 0, str(error)
        if status in (200, 409) and "in progress" not in str(answer):
            if status == 409 or answer["applied"]:
                return status, answer
        time.sleep(1)
    sys.exit(f"{method} members{path}: {status} {answer}")


def add_old_node(cluster):
    """Starts node 4 with the old build and asks for it to be added."""
    cluster.joining, cluster.builds[4] = 4, cluster.old
    cluster.logs[4] = os.path.join(cluster.directory, "node4.log")
    cluster.start(4)
    time.sleep(3)
    return change_members(cluster, "POST", "", {"id": 4, "addr": f"127.0.0.1:{RAFT_PORT + 4}"})


def drop_node_4(cluster):
    if 4 in cluster.processes:
        cluster.halt(4, kill=True)
    shutil.rmtree(os.path.join(cluster.directory, "node4"), ignore_errors=True)


def versions(cluster):
    return {i: (cluster.health(i) or {}).get("cluster_version") for i in cluster.ids}


def say(started, text):
    print(f"[{time.monotonic() - started:5.0f} s] {text}", flush=True)


def drill(cluster, given, started):
    cluster.level()
    loads = [Load(n * 10_000_000) for n in range(4)]
    for load in loads:
        load.start()
    time.sleep(given.pause)
    say(started, "the old build runs, under load")

    first = cluster.leader()
    for i in [i for i in cluster.ids if i != first] + [first]:
        cluster.restart(i, cluster.new, kill=random.random() < 0.5)
        crashed = cluster.crash()
        time.sleep(given.pause)
        say(started, f"node {i} upgraded, then node {crashed} killed; leader: {cluster.leader()}")
    if set(versions(cluster).values()) != {0}:
        sys.exit(f"the version was not held back: {versions(cluster)}")

    back = random.choice(list(cluster.ids))
    cluster.restart(back, cluster.old)
    time.sleep(given.pause)
    cluster.restart(back, cluster.new, kill=True)
    say(started, f"node {back} went back to the old build, and forward again")
    status, answer = add_old_node(cluster)
    if status != 200:
        sys.exit(f"a node of the old build could not join before the version was raised: {answer}")
    change_members(cluster, "DELETE", "/4")
    drop_node_4(cluster)
    say(started, "a new node of the old build joined and left")

    cluster.held = False
    for i in cluster.ids:
        if set(versions(cluster).values()) != {0}:
            sys.exit(f"raised although a node does not agree: {versions(cluster)}")
        cluster.restart(i)
    released = time.monotonic()
    raised = cluster.wait(raised_everywhere, 60, "the version is raised")
    version = raised[1]["cluster_version"]
    say(started, f"cluster version {version}, {time.monotonic() - released:.1f} s after the last node")
    cluster.crash()

    for i in cluster.ids:
        # The first only has the entry in its log; the others are to have a snapshot with it.
        if i != 1:
            taken = {n: h["snapshots_taken"] for n, h in cluster.level().items()}
            cluster.wait(
                lambda health: all(h["snapshots_taken"] > taken[h["node_id"]] + 1 for h in health),
                300,
                "every node has a snapshot of the new version",
            )
        cluster.halt(i)
        cluster.builds[i] = cluster.old
        cluster.start(i)
        try:
            code = cluster.processes[i].wait(60)
        except subprocess.TimeoutExpired:
            sys.exit(f"the old build runs as node {i} of an upgraded cluster")
        if code == 0:
            sys.exit(f"the old build ended as node {i} without an error")
        say(started, f"the old build stopped as node {i}: {cluster.last_words(i)[:300]}")
        cluster.builds[i] = cluster.new
        cluster.start(i)
        cluster.level()
    status, answer = add_old_node(cluster)
    if status != 409 or "older version" not in str(answer):
        sys.exit(f"a new node of the old build was not refused: {status} {answer}")
    drop_node_4(cluster)
    say(started, f"a new node of the old build was refused: {answer}")
    if given.old_bench:
        nodes = ",".join(f"{i}=127.0.0.1:{HTTP_PORT + i}" for i in cluster.ids)
        command = [given.old_bench, "--nodes", nodes, "--json", "--duration", "10s"]
        report = json.loads(subprocess.run(command, capture_output=True, check=True).stdout)
        if not report["writes"]["per_second"]:
            sys.exit(f"the old client library wrote nothing: {report}")
        say(started, "the client library of the old build reads and writes")

    for load in loads:
        load.stopping.set()
    for load in loads:
        load.join(700)
        if load.failed or load.is_alive():
            sys.exit(f"a writer failed: {load.failed!r}")
    written = [n for load in loads for n in load.done]
    for again in range(2):
        cluster.wait(all_applied, 120, "every node has applied everything")
        for i in cluster.ids:
            check(cluster, i, written, 1000)
        counts = [count(i) for i in cluster.ids]
        if len(set(counts)) != 1 or counts[0] < len(written):
            sys.exit(f"{len(written)} keys written, on the nodes: {counts}")
        if set(versions(cluster).values()) != {version}:
            sys.exit(f"cluster versions: {versions(cluster)}")
        if not again:
            for i in cluster.ids:
                cluster.halt(i, kill=True)
            for i in cluster.ids:
                cluster.start(i)
            cluster.level()
    slowest = max(load.slowest for load in loads)
    say(started, f"{len(written)} keys written, the slowest write took {slowest:.1f} s")
    print("ok: nothing was lost")


def raised_everywhere(health):
    known = {(h["cluster_version"], h["supported_cluster_version"]) for h in health}
    return len(known) == 1 and all(now == newest for now, newest in known)


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("old", help="path of the older node binary")
    parser.add_argument("new", help="path of the newer one")
    parser.add_argument("--data", choices=["memory", "disk", "mixed"], default="mixed")
    parser.add_argument("--pause", type=float, default=5, help="seconds of load between two steps")
    parser.add_argument("--old-bench", help="path of the older bench binary, to try its client")
    parser.add_argument("--seed", type=int, default=random.randrange(1 << 30))
    parser.add_argument("--directory", help="where to keep the data (default: temp)")
    given = parser.parse_args()
    print(f"seed {given.seed}, data: {given.data}")
    random.seed(given.seed)
    directory = tempfile.mkdtemp(prefix="quorum-upgrade-", dir=given.directory)
    options = types.SimpleNamespace(snapshot_threshold=500, election_timeout_ms=1000)
    old, new = os.path.abspath(given.old), os.path.abspath(given.new)
    cluster = MixedCluster(old, new, given.data, directory, options)
    done = False
    try:
        drill(cluster, given, time.monotonic())
        done = True
    finally:
        cluster.stop()
        if done:
            shutil.rmtree(directory, ignore_errors=True)
        else:
            print(f"logs and data are in {directory}", file=sys.stderr)


if __name__ == "__main__":
    main()
