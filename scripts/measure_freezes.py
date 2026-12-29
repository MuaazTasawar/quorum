#!/usr/bin/env python3
"""Measures how long nodes stop answering while they are under write load.

Starts a cluster on this machine for each build given, writes large values so that every node
keeps taking snapshots and trimming its log, and meanwhile sends every node one small read after
another. With QUORUM_LOCAL_READS the event loop answers those at once (the leader from memory, a
follower by naming the leader), without a quorum round or a disk access, so a read that takes long has waited for a busy event loop (or for the CPU).

The builds take turns, and every other round runs in the opposite order, so that a machine that
gets slower or faster over time does not favour one of them.

    python scripts/measure_freezes.py --bench target/release/bench \\
        before=../old/target/release/node after=target/release/node

Fails if a node dies, never trims its log, or ends up without the writes the others have. Slow
answers are only reported, as they depend on the machine.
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

HTTP_PORT = 19100
RAFT_PORT = 19200


class Cluster:
    def __init__(self, binary, nodes, directory, options, reads="QUORUM_LOCAL_READS"):
        self.binary = binary
        self.directory = directory
        self.options = options
        self.reads = reads
        self.ids = range(1, nodes + 1)
        self.processes = {}
        self.logs = {i: os.path.join(directory, f"node{i}.log") for i in self.ids}
        for i in self.ids:
            self.start(i)

    def environment(self, i):
        peers = ",".join(f"{p}=127.0.0.1:{RAFT_PORT + p}" for p in self.ids if p != i)
        env = dict(
            os.environ,
            QUORUM_NODE_ID=str(i),
            QUORUM_LISTEN_ADDR=f"127.0.0.1:{RAFT_PORT + i}",
            QUORUM_METRICS_ADDR=f"127.0.0.1:{HTTP_PORT + i}",
            QUORUM_PEERS=peers,
            QUORUM_STORAGE_DIR=os.path.join(self.directory, f"node{i}"),
            QUORUM_SNAPSHOT_THRESHOLD=str(self.options.snapshot_threshold),
            QUORUM_ELECTION_TIMEOUT_MS=str(self.options.election_timeout_ms),
            RUST_LOG="warn",
        )
        env[self.reads] = "true"
        return env

    def start(self, i):
        env = self.environment(i)
        with open(self.logs[i], "ab") as log:
            self.processes[i] = subprocess.Popen([self.binary], env=env, stdout=log, stderr=log)

    def health(self, i):
        connection = http.client.HTTPConnection("127.0.0.1", HTTP_PORT + i, timeout=5)
        try:
            connection.request("GET", "/health")
            return json.loads(connection.getresponse().read())
        except (OSError, http.client.HTTPException, ValueError):
            return None
        finally:
            connection.close()

    def check_running(self, but=None):
        for i, process in list(self.processes.items()):
            if i != but and process.poll() is not None:
                with open(self.logs[i], errors="replace") as log:
                    sys.exit(f"node {i} exited with {process.returncode}:\n{log.read()[-3000:]}")

    def wait(self, condition, seconds, what):
        """Waits until `condition` holds for the health of all nodes, and returns that."""
        end = time.monotonic() + seconds
        while time.monotonic() < end:
            self.check_running()
            health = {i: self.health(i) for i in self.ids}
            if all(health.values()) and condition(health.values()):
                return health
            time.sleep(0.2)
        sys.exit(f"timed out waiting until {what}: {health}")

    def stop(self):
        for process in self.processes.values():
            process.kill()
        for process in self.processes.values():
            process.wait()


def probe(port, stop, took):
    """Sends one read after another and records how long each took, in ms."""
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=30)
    while not stop.is_set():
        started = time.perf_counter()
        try:
            connection.request("GET", "/kv/probe")
            connection.getresponse().read()
        except (OSError, http.client.HTTPException):
            connection.close()
        took.append((time.perf_counter() - started) * 1000)
        time.sleep(0.01)
    connection.close()


def run(binary, options):
    directory = tempfile.mkdtemp(prefix="quorum-freezes-", dir=options.directory)
    cluster = Cluster(binary, options.nodes, directory, options)
    try:
        cluster.wait(lambda all: any(h["role"] == "Leader" for h in all), 60, "a leader is elected")
        elections = sum(h["leader_elections_won"] for h in map(cluster.health, cluster.ids))
        stop = threading.Event()
        took = {i: [] for i in cluster.ids}
        probes = [
            threading.Thread(target=probe, args=(HTTP_PORT + i, stop, took[i]), daemon=True)
            for i in cluster.ids
        ]
        for thread in probes:
            thread.start()
        nodes = ",".join(f"{i}=127.0.0.1:{HTTP_PORT + i}" for i in cluster.ids)
        bench = subprocess.run(
            [options.bench, "--nodes", nodes, "--json", "--duration", f"{options.seconds}s"]
            + ["--workload", "write", "--concurrency", "16", "--keys", "300"]
            + ["--value-size", str(options.value_size)],
            capture_output=True,
            text=True,
            timeout=options.seconds + 120,
        )
        stop.set()
        for thread in probes:
            thread.join(35)
        cluster.check_running()
        if bench.returncode:
            sys.exit(f"the bench tool failed:\n{bench.stderr[-3000:]}")
        report = json.loads(bench.stdout)
        health = cluster.wait(
            lambda all: len({h["last_applied"] for h in all}) == 1 and all_trimmed(all),
            60,
            "every node has trimmed its log and applied the same entries",
        )
        reads = sorted(ms for node in took.values() for ms in node)
        return {
            "longest": reads[-1],
            "p99": reads[int(len(reads) * 0.99)],
            "over_100": sum(ms > 100 for ms in reads),
            "over_300": sum(ms > 300 for ms in reads),
            "over_1000": sum(ms > 1000 for ms in reads),
            "reads": len(reads),
            "writes": report["writes"]["per_second"],
            "write_max": report["writes"]["max_ms"],
            "unknown": report["errors"]["outcome_unknown"],
            "elections": sum(h["leader_elections_won"] for h in health.values()) - elections,
            "snapshots": min(h["snapshots_taken"] for h in health.values()),
        }
    finally:
        cluster.stop()
        shutil.rmtree(directory, ignore_errors=True)


def all_trimmed(health):
    return all(h["log_base"] > 0 for h in health)


COLUMNS = [
    ("Longest read, ms", "longest", max),
    ("Read p99, ms", "p99", max),
    ("Reads over 100 ms", "over_100", sum),
    ("over 300 ms", "over_300", sum),
    ("over 1 s", "over_1000", sum),
    ("Reads", "reads", sum),
    ("Writes/s", "writes", lambda values: sum(values) / len(values)),
    ("Longest write, ms", "write_max", max),
    ("Unknown outcomes", "unknown", sum),
    ("Elections", "elections", sum),
    ("Snapshots per node", "snapshots", min),
]


def table(results):
    lines = [
        "| Build | Round | " + " | ".join(title for title, _, _ in COLUMNS) + " |",
        "|---|---|" + "---:|" * len(COLUMNS),
    ]
    for name, rounds in results.items():
        for number, result in enumerate(rounds, 1):
            cells = " | ".join(f"{result[key]:.0f}" for _, key, _ in COLUMNS)
            lines.append(f"| {name} | {number} | {cells} |")
    for name, rounds in results.items():
        cells = " | ".join(f"**{f([r[key] for r in rounds]):.0f}**" for _, key, f in COLUMNS)
        lines.append(f"| **{name}** | all | {cells} |")
    return "\n".join(lines)


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("builds", nargs="+", metavar="NAME=NODE_BINARY")
    parser.add_argument("--bench", required=True, help="path of the bench binary")
    parser.add_argument("--nodes", type=int, default=5)
    parser.add_argument("--rounds", type=int, default=4)
    parser.add_argument("--seconds", type=int, default=40, help="length of each run")
    parser.add_argument("--value-size", type=int, default=65536)
    parser.add_argument("--snapshot-threshold", type=int, default=1500)
    parser.add_argument("--election-timeout-ms", type=int, default=1000)
    parser.add_argument("--directory", help="where the nodes keep their data (default: temp)")
    parser.add_argument("--summary", help="file to add the table to, as Markdown")
    options = parser.parse_args()

    options.bench = os.path.abspath(options.bench)
    builds = [build.partition("=")[::2] for build in options.builds]
    for name, binary in builds:
        if not name or not binary:
            parser.error("builds are given as NAME=NODE_BINARY")
    results = {name: [] for name, _ in builds}
    for number in range(options.rounds):
        for name, binary in builds if number % 2 == 0 else reversed(builds):
            result = run(os.path.abspath(binary), options)
            results[name].append(result)
            print(f"round {number + 1}, {name}: {json.dumps(result)}", flush=True)
    text = table(results)
    print(text)
    if options.summary:
        with open(options.summary, "a", encoding="utf-8") as summary:
            summary.write(
                f"### Answers from {options.nodes} nodes under write load\n\n{text}\n\n"
                "In the rows for all rounds: the longest and the p99 are the worst round's, writes/s is "
                "the mean, snapshots the fewest, the others are sums.\n"
            )


if __name__ == "__main__":
    main()
