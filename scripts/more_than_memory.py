#!/usr/bin/env python3
"""Fills a cluster with more data than its nodes have memory, while they are killed and restarted.

Linux only, and it needs sudo: every node runs in a control group that limits its memory, file
cache included. The nodes keep their keys and values on the disk (QUORUM_DATA=disk). Afterwards
every node must have every write that was acknowledged; a killed node must be back quickly; a new
node that replaces one whose disk was lost must get everything; and a backup must restore.

    python3 scripts/more_than_memory.py target/release/node --megabytes 3000 --memory 1000
"""
import argparse
import http.client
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

from backup_drill import download, in_parallel
from measure_freezes import HTTP_PORT, RAFT_PORT, Cluster

GROUPS = "/sys/fs/cgroup"
PER_WRITE = 100


def sudo(command, text=None):
    done = subprocess.run(["sudo", "sh", "-c", command], input=text, text=True, capture_output=True)
    if done.returncode:
        sys.exit(f"{command}: {done.stderr}")
    return done.stdout


class LimitedCluster(Cluster):
    """Every node with its data on the disk, and in a control group of its own."""

    joining = None

    def environment(self, i):
        return dict(
            super().environment(i),
            QUORUM_JOIN="true" if i == self.joining else "false",
            QUORUM_DATA="disk",
            QUORUM_DISK_CACHE_BYTES=str(self.options.cache << 20),
            QUORUM_CATCH_UP_TIMEOUT_MS="600000",
            RUST_LOG="info",
        )

    def start(self, i):
        group = f"{GROUPS}/quorum-{i}"
        limit = self.options.memory << 20
        sudo(f"mkdir -p {group}; echo {limit} > {group}/memory.max; echo 0 > {group}/memory.swap.max")
        super().start(i)
        sudo(f"echo {self.processes[i].pid} > {group}/cgroup.procs")

    def kill(self, i):
        self.processes[i].kill()
        self.processes[i].wait()

    def replace(self, lost, new):
        """Removes a node that is gone from the cluster and starts another. Returns the thread that
        waits until the new one is a member."""
        change_members("DELETE", f"/{lost}", None, self.ids)
        del self.processes[lost]
        self.ids = [i for i in self.ids if i != lost] + [new]
        self.logs[new] = os.path.join(self.directory, f"node{new}.log")
        self.joining = new
        self.start(new)
        body = json.dumps({"id": new, "addr": f"127.0.0.1:{RAFT_PORT + new}"})
        thread = threading.Thread(target=change_members, args=("POST", "", body, self.ids), daemon=True)
        thread.start()
        return thread

    def resident_mb(self, i):
        with open(f"/proc/{self.processes[i].pid}/status") as status:
            fields = dict(line.split(":", 1) for line in status)
        return int(fields["VmHWM"].split()[0]) // 1024


def change_members(method, path, body, ids):
    """Asks one node after another until the leader has made the change."""
    answer = None
    for i in list(ids) * 30:
        client = Client(i, timeout=1900)
        try:
            status, answer = client.once(method, "/admin/members" + path, body)
            if status == 200 and answer["applied"]:
                return
        except (OSError, http.client.HTTPException, ValueError) as error:
            answer = error
        time.sleep(1)
    print(f"{method} members{path}: {answer}", file=sys.stderr)


def name(n):
    # Scattered over the whole range, so that every write touches another part of the file.
    return f"{(n * 2654435761) % 2**32:08x}-{n}"


def value(n, size):
    return (f"{n}:" * (size // len(f"{n}:") + 1))[:size]


class Client:
    """Requests to whichever node takes them, again and again until one does."""

    def __init__(self, node=1, nodes=(1, 2, 3), timeout=20):
        self.node, self.nodes, self.timeout = node, nodes, timeout
        self.connection = None

    def once(self, method, path, body=None):
        if self.connection is None:
            port = HTTP_PORT + self.node
            self.connection = http.client.HTTPConnection("127.0.0.1", port, timeout=self.timeout)
        self.connection.request(method, path, body, {"Content-Type": "application/json"})
        answer = self.connection.getresponse()
        return answer.status, json.loads(answer.read())

    def read(self, path):
        """A node whose disk is busy may not answer in time: then again, a few times."""
        for _ in range(20):
            status, answer = self.once("GET", path)
            if status != 504 and status != 503:
                break
            time.sleep(1)
        return answer

    def write(self, numbers, size):
        writes = [{"key": name(n), "value": value(n, size)} for n in numbers]
        body = json.dumps({"writes": writes})
        end = time.monotonic() + 600
        while time.monotonic() < end:
            try:
                status, answer = self.once("POST", "/transactions", body)
                if status == 200 and answer.get("applied"):
                    return
            except (OSError, http.client.HTTPException, ValueError):
                self.connection = None
            self.node = random.choice(self.nodes)
            self.connection = None
            time.sleep(0.05)
        sys.exit("no node took a write for ten minutes")


def caught_up(all):
    return len({h["commit_index"] for h in all}) == 1 and all_applied(all)


def all_applied(all):
    return len({h["last_applied"] for h in all}) == 1


class Killer(threading.Thread):
    """Kills one node after another and starts it again. Waits until it has caught up before the
    next: with two of three missing or far behind, no cluster can go on."""

    def __init__(self, cluster, seconds):
        super().__init__(daemon=True)
        self.cluster, self.seconds = cluster, seconds
        self.stopping = threading.Event()
        self.kills = 0
        self.back_after = []
        self.failed = None
        self.down = None

    def nearly_level(self):
        health = [self.cluster.health(i) for i in self.cluster.ids]
        if not all(health):
            return False
        applied = [h["last_applied"] for h in health]
        return max(applied) - min(applied) < 100

    def run(self):
        try:
            while not self.stopping.wait(self.seconds):
                i = random.choice(self.cluster.ids)
                self.down = i
                self.cluster.kill(i)
                self.kills += 1
                time.sleep(2)
                started = time.monotonic()
                self.cluster.start(i)
                while not self.cluster.health(i):
                    if self.cluster.processes[i].poll() is not None:
                        raise RuntimeError(f"node {i} did not start again")
                    time.sleep(0.05)
                self.down = None
                self.back_after.append(time.monotonic() - started)
                while not self.stopping.is_set() and not self.nearly_level():
                    self.cluster.check_running()
                    time.sleep(1)
        except BaseException as error:
            self.failed = error


def check(cluster, i, numbers, size):
    """Reads keys from node `i` itself. Returns how long each read took, in ms."""
    took = []

    def read(part):
        client = Client(i)
        for n in part:
            started = time.perf_counter()
            answer = client.read(f"/kv/{name(n)}")
            took.append((time.perf_counter() - started) * 1000)
            if answer.get("value") != value(n, size):
                sys.exit(f"node {i} lost {name(n)}: {str(answer)[:200]}")

    in_parallel(read, numbers)
    took.sort()
    return f"median {took[len(took) // 2]:.1f} ms, p99 {took[int(len(took) * 0.99)]:.1f} ms"


def count(i):
    """The number of keys on node `i`, page by page."""
    client, found, after = Client(i), 0, ""
    while True:
        page = client.read(f"/kv?limit=200&values=false{after}")
        if "keys" not in page:
            sys.exit(f"no page from node {i}: {page}")
        found += len(page["keys"])
        if not page.get("next"):
            return found
        after = "&after=" + page["next"]


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("node", help="path of the node binary")
    parser.add_argument("--megabytes", type=int, default=3000, help="how much data")
    parser.add_argument("--memory", type=int, default=1000, help="megabytes for every node")
    parser.add_argument("--cache", type=int, default=64, help="QUORUM_DISK_CACHE_BYTES, in MB")
    parser.add_argument("--value-size", type=int, default=4096)
    parser.add_argument("--kill-every", type=float, default=30, help="seconds; 0: never")
    parser.add_argument("--directory", help="where to keep the data (default: temp)")
    parser.add_argument("--keep", action="store_true", help="do not delete the logs and the data")
    given = parser.parse_args()
    binary = os.path.abspath(given.node)
    directory = tempfile.mkdtemp(prefix="quorum-large-", dir=given.directory)
    options = types.SimpleNamespace(
        snapshot_threshold=10000, election_timeout_ms=1000, memory=given.memory, cache=given.cache
    )
    size = given.value_size
    cluster = LimitedCluster(binary, 3, directory, options, reads="QUORUM_FOLLOWER_READS")
    try:
        cluster.wait(lambda all: any(h["role"] == "Leader" for h in all), 60, "a leader is elected")
        total = given.megabytes * 1_000_000 // size
        batches = [range(n, min(n + PER_WRITE, total)) for n in range(0, total, PER_WRITE)]
        killer = Killer(cluster, given.kill_every or 1e9)
        killer.start()
        started = time.monotonic()
        slowest, done = [], []

        def load(part):
            client, worst = Client(), 0
            for batch in part:
                if killer.failed:
                    return
                cluster.check_running(killer.down)
                begun = time.monotonic()
                client.write(batch, size)
                worst = max(worst, time.monotonic() - begun)
                done.append(len(batch))
                if len(done) % 1000 == 0:
                    print(f"  {sum(done)} keys after {time.monotonic() - started:.0f} s")
            slowest.append(worst)

        in_parallel(load, batches)
        took = time.monotonic() - started
        killer.stopping.set()
        killer.join()
        if killer.failed:
            raise killer.failed
        health = cluster.wait(caught_up, 1200, "every node has applied everything")
        print(
            f"{total} keys, {given.megabytes} MB in {took:.0f} s ({given.megabytes / took:.0f} MB/s); "
            f"{killer.kills} nodes killed; the slowest write of {PER_WRITE} keys took {max(slowest):.1f} s"
        )
        if killer.back_after:
            print(f"a killed node answered again after at most {max(killer.back_after):.1f} s")
        files = [h["data_file_bytes"] / 1e6 for h in health.values()]
        print("data files, MB:", *(f"{f:.0f}" for f in files))
        print("most memory of the running processes, MB:", *(cluster.resident_mb(i) for i in cluster.ids))
        for i in cluster.ids:
            if count(i) != total:
                sys.exit(f"node {i} has {count(i)} keys instead of {total}")
            sample = random.sample(range(total), min(total, 20000))
            print(f"node {i}: all {total} keys; 20000 random reads: {check(cluster, i, sample, size)}")

        # One node loses its disk and is replaced by a new one, under load. (Never under the same id:
        # it would have forgotten what it confirmed and whom it voted for.)
        lost = next(i for i, h in health.items() if h["role"] != "Leader")
        cluster.kill(lost)
        shutil.rmtree(os.path.join(directory, f"node{lost}"))
        started = time.monotonic()
        lost, joined = 4, cluster.replace(lost, 4)
        extra, client, worst = total, Client(cluster.ids[0], cluster.ids[:2]), 0
        while joined.is_alive():
            begun = time.monotonic()
            client.write(range(extra, extra + 10), size)
            worst = max(worst, time.monotonic() - begun)
            extra += 10
            cluster.check_running()
            if time.monotonic() - started > 3600:
                sys.exit("the new node did not get its data within an hour")
            # All nodes share one disk here. Without a pause, clients take most of what it can do.
            time.sleep(0.1)
        cluster.wait(caught_up, 1200, "the new node has everything")
        print(
            f"a new node in place of a lost one: complete after {time.monotonic() - started:.0f} s; "
            f"{extra - total} keys written meanwhile, the slowest write took {worst:.1f} s"
        )
        if count(lost) != extra:
            sys.exit(f"node {lost} has {count(lost)} keys instead of {extra}")
        print(f"node {lost}:", check(cluster, lost, random.sample(range(extra), 5000), size))

        leader = next(i for i in cluster.ids if cluster.health(i)["role"] == "Leader")
        started = time.monotonic()
        file = os.path.join(directory, "saved.snap")
        download(leader, file)
        print(f"backup of {os.path.getsize(file) / 1e6:.0f} MB: {time.monotonic() - started:.0f} s")
        print("most memory, MB:", *(cluster.resident_mb(i) for i in cluster.ids))
        cluster.check_running()
        cluster.stop()
        for i in cluster.ids:
            shutil.rmtree(os.path.join(directory, f"node{i}"))
        started = time.monotonic()
        cluster.joining = None
        for i in cluster.ids:
            environment = cluster.environment(i)
            subprocess.run([binary, "restore", file], env=environment, check=True, stdout=subprocess.DEVNULL)
            cluster.start(i)
        cluster.wait(caught_up, 900, "the restored nodes are up")
        print(f"restored on three nodes: {time.monotonic() - started:.0f} s")
        for i in cluster.ids:
            check(cluster, i, random.sample(range(extra), 2000), size)
        if count(4) != extra:
            sys.exit(f"{count(4)} keys after the restore instead of {extra}")
        print("ok: nothing was lost")
    except BaseException:
        for i in cluster.ids:
            with open(cluster.logs[i], errors="replace") as log:
                print(f"--- node {i}\n" + log.read()[-1500:], file=sys.stderr)
        raise
    finally:
        cluster.stop()
        if not given.keep:
            shutil.rmtree(directory, ignore_errors=True)
        sudo(f"rmdir {GROUPS}/quorum-* || true")


if __name__ == "__main__":
    main()
