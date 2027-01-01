#!/usr/bin/env python3
"""Runs a cluster for days under load and faults, and looks for what only time shows.

Runs where scripts/machines_trial.py runs, on five nodes: `aws_machines.py run --endure 48`.

    python3 scripts/endurance.py nodes.json --hours 48
    python3 scripts/endurance.py nodes.json --rehearse      # everything once, about half an hour

- Every key has one owner that writes it in a client session and sends a write again until it has
  an answer, so its value is known at any moment. Readers compare what any node says with that.
- Others move money between accounts, whose sum must never change, or write keys that expire.
- Every few minutes something breaks: power, process, network, a zone, most of the nodes.
- Every hour the writers pause, every node must hold exactly what was written, and the speed is
  measured. Every three hours a backup is taken under load and checked.
- Nodes 4 and 5 are cut off and frozen, but never restarted: memory that grows shows there.

Every minute is noted in endurance.jsonl. The first wrong answer ends the run and leaves the
nodes as they are.
"""
import argparse
import collections
import concurrent.futures
import hashlib
import http.client
import json
import os
import pathlib
import random
import statistics
import subprocess
import sys
import threading
import time

import machines_trial as trial
from machines_trial import RELEASE, WORK, say

KEYS = 100_000
VALUE_BYTES = 500
WRITERS, READERS, MOVERS = 16, 8, 4
WRITES_PER_SECOND, READS_PER_SECOND = 100, 150
ACCOUNTS, MONEY = 20, 1000
TTL_SECONDS = 30
NEVER_RESTARTED = (4, 5)
MOST = (1, 2, 3)
ON_DISK = (1, 3, 5)  # QUORUM_DATA=disk; the others hold everything in memory
JSON = {"Content-Type": "application/json"}

PORTS = "for p in 7000 8000; do for d in sport dport; do "
PORTS += "sudo iptables {0} INPUT ! -i lo -p tcp --$d $p -j DROP; "
PORTS += "sudo iptables {0} OUTPUT ! -o lo -p tcp --$d $p -j DROP; done; done"
DEVICE = "$(ip route show default | awk '{print $5; exit}')"

SAMPLE = """p=$(systemctl show -p MainPID --value quorum)
echo pid $p
sudo awk '/^(VmRSS|VmHWM|Threads)/{print tolower($1), $2}' /proc/$p/status | tr -d :
echo files $(sudo ls /proc/$p/fd | wc -l)
echo cpu $(awk '{print $14 + $15}' /proc/$p/stat)
echo data $(sudo du -sk /var/lib/quorum 2>/dev/null | cut -f1)
echo disk $(df -k --output=used / | tail -1)
echo free $(awk '/MemAvailable/{print $2}' /proc/meminfo)
"""
METRICS = (
    "quorum_client_sessions quorum_keys quorum_keys_expiring quorum_log_base_index "
    "quorum_last_log_index quorum_snapshots_taken_total quorum_elections_started_total "
    "quorum_peer_messages_dropped_total"
).split()


def key_name(k):
    return f"own/{k:06}"


def path_of(k):
    return "/kv/" + key_name(k).replace("/", "%2F")


def value(k, n):
    """The value of the n-th write of key k: recognisable, and not the same bytes all over."""
    digest = hashlib.sha256(f"{k} {n}".encode()).hexdigest()
    return f"{n} {digest * (VALUE_BYTES // 64 + 1)}"[:VALUE_BYTES]


class Wrong(Exception):
    """The cluster gave an answer that cannot be right."""


class Client:
    """One connection at a time, moving on to another node when one does not answer."""

    def __init__(self, run, node=None):
        self.run = run
        self.ids = list(run.cluster.nodes)
        self.node = node or random.choice(self.ids)
        self.connection = None
        self.session = None
        self.seq = 0

    def once(self, method, path, body=None, headers=None, timeout=4):
        """Returns the status and the answer, or None if there was none."""
        headers = {**JSON, **(headers or {}), "Authorization": "Bearer " + self.run.cluster.token}
        try:
            self.connection = self.connection or self.run.cluster.connect(self.node, timeout)
            self.connection.request(method, path, body, headers)
            answer = self.connection.getresponse()
            text = answer.read()
            if answer.headers.get_content_type() != "application/json":
                return answer.status, {"text": text.decode(errors="replace")[:200]}
            return answer.status, json.loads(text)
        except (OSError, http.client.HTTPException, ValueError):
            self.close()
            return None

    def close(self):
        if self.connection:
            self.connection.close()
        self.connection = None

    def elsewhere(self, hint=None):
        self.close()
        others = [i for i in self.ids if i != self.node]
        self.node = hint if hint in others else random.choice(others)

    def until_answered(self, method, path, body=None, headers=None):
        """Sends a request again until it is answered for good."""
        while not self.run.over.is_set():
            got = self.once(method, path, body, headers)
            hint = None
            if got:
                status, answer = got
                if status == 200 and (answer.get("applied") or "client_id" in answer):
                    return status, answer
                if status == 409 and "failed_check" in answer:
                    return status, answer
                if 400 <= status < 500 and status not in (408, 429):
                    raise Wrong(f"{method} {path} on node {self.node}: {status} {answer}")
                hint = answer.get("leader_hint")
            self.run.count("again")
            if hint is None or hint == self.node:
                time.sleep(0.1)
            self.elsewhere(hint)
        raise SystemExit

    def write(self, method, path, body, headers=None):
        """One write in this client's session: made exactly once, however often it is sent."""
        if self.session is None:
            self.session = self.until_answered("POST", "/sessions")[1]["client_id"]
        self.seq += 1
        numbers = {
            "Quorum-Client-Id": str(self.session),
            "Quorum-Seq": str(self.seq),
            "Quorum-First-Unanswered": str(self.seq),
        }
        started = time.monotonic()
        answer = self.until_answered(method, path, body, {**numbers, **(headers or {})})
        self.run.written(time.monotonic() - started)
        return answer

    def read(self, path):
        """A linearizable answer from any node."""
        while not self.run.over.is_set():
            started = time.monotonic()
            got = self.once("GET", path)
            if got and got[0] == 200 and got[1].get("answered"):
                self.run.latencies["read"].append(time.monotonic() - started)
                return got[1]
            if got and got[0] in (400, 401, 403, 404):
                raise Wrong(f"GET {path} on node {self.node}: {got}")
            time.sleep(0.05)
            self.elsewhere()
        raise SystemExit


class Run:
    def __init__(self, cluster, options):
        self.cluster = cluster
        self.options = options
        self.random = random.Random(options.seed)
        self.over = threading.Event()
        self.paused = threading.Event()
        self.lock = threading.Lock()
        self.busy = 0
        self.problems = []
        self.sent = [0] * KEYS  # the write of each key that was sent last
        self.done = [0] * KEYS  # ... and that was acknowledged last
        self.counts = collections.Counter()
        self.latencies = {"write": [], "read": []}
        self.last_write = time.monotonic()
        self.gap = 0.0
        self.doing, self.begun = "start", 0
        self.started = time.time()
        self.pids = {}
        self.notes = open("endurance.jsonl", "w", buffering=1)

    # ---- the load ---------------------------------------------------------------

    def count(self, what, n=1):
        with self.lock:
            self.counts[what] += n

    def written(self, seconds):
        with self.lock:
            now = time.monotonic()
            self.gap = max(self.gap, now - self.last_write)
            self.last_write = now
            self.counts["writes"] += 1
        self.latencies["write"].append(seconds)

    def thread(self, step, number, per_second):
        """Calls `step` at a steady pace, except while the writers are paused."""

        def work():
            client = Client(self)
            pause = 1 / per_second
            try:
                while not self.over.is_set():
                    with self.lock:
                        go = not self.paused.is_set()
                        self.busy += go
                    if go:
                        started = time.monotonic()
                        try:
                            step(client, number)
                        finally:
                            with self.lock:
                                self.busy -= 1
                        time.sleep(max(0.0, pause - (time.monotonic() - started)))
                    else:
                        time.sleep(0.1)
            except SystemExit:
                pass
            except Exception as e:  # anything unexpected ends the run
                self.problems.append(f"{step.__name__} {number}: {type(e).__name__}: {e}")

        threading.Thread(target=work, daemon=True).start()

    def put(self, client, k):
        n = self.sent[k] = self.sent[k] + 1
        client.write("PUT", path_of(k), json.dumps({"value": value(k, n)}))
        self.done[k] = n

    def writer(self, client, w):
        self.put(client, random.randrange(KEYS // WRITERS) * WRITERS + w)

    def reader(self, client, _r):
        if random.random() < 0.02:
            client.elsewhere()
        if random.random() < 0.01:
            return self.look_at_page(client)
        k = random.randrange(KEYS)
        least = self.done[k]
        answer = client.read(path_of(k))
        self.compare(client.node, k, answer.get("value"), least, self.sent[k])
        self.count("reads")

    def compare(self, node, k, found, least, most):
        n = int(found.split(" ", 1)[0]) if found else 0
        if not least <= n <= most or (n and found != value(k, n)):
            raise Wrong(
                f"node {node}: {key_name(k)} is {str(found)[:60]!r}, not write {least} to {most}"
            )

    def look_at_page(self, client):
        first = random.randrange(KEYS - 50)
        least = self.done[first + 1 : first + 51]
        page = client.read(f"/kv?prefix=own/&limit=50&after={key_name(first)}")
        for i, item in enumerate(page["keys"]):
            k = first + 1 + i
            if item["key"] != key_name(k):
                raise Wrong(f"node {client.node}: {item['key']} is listed in place of {key_name(k)}")
            self.compare(client.node, k, item["value"], least[i], self.sent[k])
        self.count("pages")

    def balances(self, client):
        page = client.read("/kv?prefix=account/")
        money = {item["key"]: int(item["value"]) for item in page["keys"]}
        if len(money) != ACCOUNTS or sum(money.values()) != ACCOUNTS * MONEY:
            raise Wrong(f"node {client.node}: the accounts hold {money}")
        return money

    def mover(self, client, _m):
        money = self.balances(client)
        a, b = random.sample(sorted(money), 2)
        amount = random.randint(0, money[a])
        checks = [{"key": k, "value": str(money[k])} for k in (a, b)]
        writes = [
            {"key": a, "value": str(money[a] - amount)},
            {"key": b, "value": str(money[b] + amount)},
        ]
        body = json.dumps({"checks": checks, "writes": writes})
        status, _ = client.write("POST", "/transactions", body)
        self.count("moves" if status == 200 else "refused")

    def lender(self, client, _l):
        self.count("expiring")
        name = f"/kv/ttl%2F{self.counts['expiring']}"
        headers = {"Quorum-Ttl-Ms": str(TTL_SECONDS * 1000)}
        client.write("PUT", name, json.dumps({"value": "x" * 100}), headers)

    def fill(self):
        """Writes every key once, so that the amount of data stays the same from then on."""

        def part(w):
            client = Client(self)
            for k in range(w, KEYS, 64):
                self.put(client, k)

        accounts = [{"key": f"account/{a:02}", "value": str(MONEY)} for a in range(ACCOUNTS)]
        Client(self).write("POST", "/transactions", json.dumps({"writes": accounts}))
        with concurrent.futures.ThreadPoolExecutor(64) as pool:
            list(pool.map(part, range(64)))

    def start_load(self):
        for w in range(WRITERS):
            self.thread(self.writer, w, WRITES_PER_SECOND / WRITERS)
        for r in range(READERS):
            self.thread(self.reader, r, READS_PER_SECOND / READERS)
        for m in range(MOVERS):
            self.thread(self.mover, m, 2)
        self.thread(self.lender, 0, 5)

    def begin(self, what):
        self.begun += 1
        self.doing = what

    # ---- what is noted ------------------------------------------------------------

    def note(self, kind, **what):
        hours = round((time.time() - self.started) / 3600, 4)
        self.notes.write(json.dumps({"kind": kind, "hours": hours, **what}) + "\n")

    def look_at(self, node):
        try:
            lines = node.ssh(SAMPLE, check=False, timeout=20).splitlines()
            found = {a: int(b) for a, b in (line.split() for line in lines if line.count(" ") == 1)}
        except (subprocess.TimeoutExpired, ValueError):
            found = {}
        connection = self.cluster.connect(node.id, 5)
        try:
            token = {"Authorization": "Bearer " + self.cluster.token}
            connection.request("GET", "/metrics", headers=token)
            for line in connection.getresponse().read().decode().splitlines():
                name, _, number = line.rpartition(" ")
                if name in METRICS:
                    found[name.removeprefix("quorum_")] = float(number)
        except (OSError, http.client.HTTPException, ValueError):
            pass
        finally:
            connection.close()
        return found

    def sampler(self):
        try:
            while not self.over.is_set():
                began = time.monotonic()
                doing, begun = self.doing, self.begun
                taken, self.latencies = self.latencies, {"write": [], "read": []}
                with self.lock:
                    counts, self.counts = self.counts, collections.Counter(
                        expiring=self.counts["expiring"]
                    )
                with concurrent.futures.ThreadPoolExecutor(5) as pool:
                    nodes = dict(zip(self.cluster.nodes, pool.map(self.look_at, self.cluster.nodes.values())))
                for i in NEVER_RESTARTED:
                    pid = nodes[i].get("pid")
                    if pid is not None and self.pids.setdefault(i, pid) != pid:
                        self.problems.append(f"node {i} started again by itself")
                quiet = doing == "nothing" and begun == self.begun
                ms = {k: spread(v) for k, v in taken.items()}
                self.note("minute", quiet=quiet, doing=doing, counts=counts, ms=ms, nodes=nodes)
                self.over.wait(max(0.0, 60 - (time.monotonic() - began)))
        except Exception as e:
            self.problems.append(f"sampler: {type(e).__name__}: {e}")

    def wait(self, seconds):
        """Lets time pass, but not after something went wrong."""
        end = time.monotonic() + seconds
        while True:
            if self.problems:
                sys.exit("FAILED: " + "; ".join(self.problems[:5]))
            left = end - time.monotonic()
            if left <= 0:
                return
            time.sleep(min(left, 0.5))

    # ---- what breaks -----------------------------------------------------------------

    def some(self, ids):
        """The leader half of the time, if it is one of `ids`."""
        leader = self.cluster.wait(self.cluster.leader, 60, "there is a leader")
        return leader if leader in ids and self.random.random() < 0.5 else self.random.choice(ids)

    def at_once(self, ids, act):
        with concurrent.futures.ThreadPoolExecutor(len(ids)) as pool:
            return list(pool.map(lambda i: act(self.cluster.nodes[i]), ids))

    def power(self):
        i = self.some(MOST)
        self.cluster.nodes[i].reset(stay_down=False)
        self.wait(15)
        return [i]

    def kill(self):
        i = self.some(MOST)
        self.cluster.nodes[i].ssh("sudo systemctl kill -s KILL quorum")
        self.wait(5)
        return [i]

    def restart(self):
        i = self.some(MOST)
        self.cluster.nodes[i].ssh("sudo systemctl restart quorum")
        self.wait(5)
        return [i]

    def cut_off(self, ids):
        self.at_once(ids, lambda n: n.ssh(PORTS.format("-A")))
        self.wait(60)
        self.at_once(ids, lambda n: n.ssh(PORTS.format("-D")))
        return ids

    def cut(self):
        return self.cut_off([self.some(list(self.cluster.nodes))])

    def zone(self):
        zones = sorted({n.zone for n in self.cluster.nodes.values()})
        zone = self.random.choice(zones)
        return self.cut_off([n.id for n in self.cluster.nodes.values() if n.zone == zone])

    def freeze(self):
        i = self.some(list(self.cluster.nodes))
        self.cluster.nodes[i].ssh("sudo systemctl kill -s STOP quorum")
        self.wait(20)
        self.cluster.nodes[i].ssh("sudo systemctl kill -s CONT quorum")
        return [i]

    def slow(self):
        """A bad network: 40 ms more on the way, and one packet in fifty is lost."""
        i = self.some(list(self.cluster.nodes))
        node = self.cluster.nodes[i]
        node.ssh(f"sudo tc qdisc add dev {DEVICE} root netem delay 40ms 10ms loss 2%")
        self.wait(120)
        node.ssh(f"sudo tc qdisc del dev {DEVICE} root")
        return [i]

    def most(self):
        """Most of the nodes lose their power: nothing may be acknowledged until they are back."""
        self.at_once(MOST, lambda n: n.reset(stay_down=True))
        self.wait(12)
        before = self.last_write
        self.wait(20)
        if self.last_write != before:
            sys.exit("FAILED: a write was acknowledged without a majority")
        for i in MOST:
            node = self.cluster.nodes[i]
            on = lambda: node.ssh("echo on", check=False).strip() == "on"
            self.cluster.wait(on, 180, f"machine {i} is on")
        on = "sudo systemctl enable quorum 2>/dev/null; sudo systemctl start quorum"
        self.at_once(MOST, lambda n: n.ssh(on))
        return list(MOST)

    def fault(self, name):
        with self.lock:
            self.gap, self.last_write = 0.0, time.monotonic()
        self.begin(name)
        led = self.cluster.leader()
        ids = getattr(self, name)()
        healed = time.monotonic()
        everyone = lambda: all(trial.caught_up(self.cluster, i) for i in self.cluster.nodes)
        self.cluster.wait(everyone, 300, f"every node has caught up after {name}")
        back = round(time.monotonic() - healed, 1)
        self.wait(10)
        with self.lock:
            gap = round(max(self.gap, time.monotonic() - self.last_write), 1)
        self.doing = "nothing"
        self.note("fault", name=name, ids=ids, led=led in ids, gap_s=gap, back_s=back)
        if name != "most" and gap > 60:
            sys.exit(f"FAILED: no write for {gap} s though most nodes were there ({name} {ids})")
        return ids, led in ids, gap, back

    # ---- what is checked ---------------------------------------------------------------

    def audit(self):
        """The writers pause; every node must hold exactly what was written, and nothing else."""
        self.begin("audit")
        began = time.monotonic()
        self.paused.set()
        self.cluster.wait(lambda: self.busy == 0 or self.problems, 120, "the writers have paused")
        self.wait(TTL_SECONDS + 5)
        self.cluster.wait_equal(120)

        def one(node):
            client = Client(self, node.id)

            def page(path):
                for _ in range(100):
                    got = client.once("GET", path, timeout=20)
                    if got and got[0] == 200 and got[1]["answered"]:
                        return got[1]
                    time.sleep(0.2)
                raise Wrong(f"node {node.id} does not answer {path}: {got}")

            k, after = 0, ""
            while after is not None:
                got = page(f"/kv?prefix=own/&limit=1000{after and '&after=' + after}")
                for item in got["keys"]:
                    if k >= KEYS or item["key"] != key_name(k):
                        raise Wrong(f"node {node.id} has {item['key']} in place {k}")
                    self.compare(node.id, k, item["value"], self.done[k], self.done[k])
                    k += 1
                after = got["next"]
            if k != KEYS:
                raise Wrong(f"node {node.id} has {k} keys of {KEYS}")
            if left := page("/kv?prefix=ttl/&values=false")["keys"]:
                raise Wrong(f"node {node.id} still has keys that expired: {left[:3]}")
            accounts = page("/kv?prefix=account/")["keys"]
            client.close()
            return {a["key"]: a["value"] for a in accounts}

        with concurrent.futures.ThreadPoolExecutor(len(self.cluster.nodes)) as pool:
            accounts = list(pool.map(one, self.cluster.nodes.values()))
        held = sum(map(int, accounts[0].values()))
        if any(a != accounts[0] for a in accounts) or held != ACCOUNTS * MONEY:
            raise Wrong(f"the accounts differ: {accounts}")
        took = round(time.monotonic() - began, 1)
        self.doing = "speed"
        any_node = ["--read-from-any-node"]
        speeds = {}
        for kind, more in (("write", ["--session"]), ("read", any_node)):
            options = ["--workload", kind, "--concurrency", "64", "--duration", "20s", *more]
            result = trial.bench(self.cluster, *options)[kind + "s"]
            speeds[kind] = {k: round(result[k], 2) for k in ("per_second", "p50_ms", "p99_ms")}
        self.note("audit", seconds=took, writes=sum(self.done), speeds=speeds)
        self.paused.clear()
        self.doing = "nothing"
        return took, speeds

    def backup(self):
        """Taken from the leader while everything goes on, then read as a restore would."""
        self.begin("backup")
        path = WORK / "backup"
        for _ in range(5):
            leader = self.cluster.wait(self.cluster.leader, 60, "there is a leader")
            connection = self.cluster.connect(leader, 300)
            token = {"Authorization": "Bearer " + self.cluster.token}
            connection.request("GET", "/admin/backup", headers=token)
            answer = connection.getresponse()
            if answer.status == 200:
                break
            connection.close()
            self.wait(5)
        else:
            sys.exit(f"FAILED: no backup: {answer.status}")
        with open(path, "wb") as file:
            while part := answer.read(1 << 20):
                file.write(part)
        connection.close()
        check = [str(RELEASE / "node"), "check-backup", str(path)]
        done = subprocess.run(check, capture_output=True, text=True)
        size = path.stat().st_size
        path.unlink()
        if done.returncode:
            sys.exit(f"FAILED: the backup is damaged: {done.stdout} {done.stderr}")
        self.note("backup", bytes=size)
        self.doing = "nothing"
        say(f"  backup of {size / 1e6:.0f} MB, checked")


def spread(seconds):
    if not seconds:
        return None
    s = sorted(seconds)
    at = lambda share: round(s[min(len(s) - 1, int(len(s) * share))] * 1000, 2)
    return {"p50": at(0.5), "p99": at(0.99), "max": at(1)}


# How often each breaks, compared with the others.
FAULTS = {"power": 4, "kill": 4, "restart": 2, "cut": 4, "zone": 2, "freeze": 2, "slow": 2, "most": 1}


def tell(kind, found):
    ids, led, gap, back = found
    who = f"nodes {ids}" + (", the leader among them" if led else "")
    say(f"  {kind}, {who}: at most {gap} s without a write, all caught up {back} s after")


def tell_audit(run, found):
    took, speeds = found
    w, r = speeds["write"], speeds["read"]
    say(
        f"hour {(time.time() - run.started) / 3600:.1f}: all {sum(run.done)} writes right on every "
        f"node ({took} s); {w['per_second']:.0f} writes/s, p99 {w['p99_ms']} ms; "
        f"{r['per_second']:.0f} reads/s, p99 {r['p99_ms']} ms"
    )


def rehearse(run):
    tell_audit(run, run.audit())
    for name in FAULTS:
        run.wait(20)
        tell(name, run.fault(name))
    run.backup()
    tell_audit(run, run.audit())


def endure(run):
    end = time.monotonic() + run.options.hours * 3600
    hour = 0
    while time.monotonic() < end:
        began = time.monotonic()
        tell_audit(run, run.audit())
        if hour % 3 == 1:
            run.backup()
        # The end of every hour is quiet, to compare one hour with another.
        while time.monotonic() < min(end, began + 2900):
            run.wait(run.random.randint(120, 420))
            tell(name := run.random.choices(*zip(*FAULTS.items()))[0], run.fault(name))
        run.wait(max(0, min(end, began + 3600) - time.monotonic()))
        report(compact=True)
        hour += 1
    tell_audit(run, run.audit())


def report(compact=False):
    """Compares the hours near the start with the last ones."""
    notes = [json.loads(line) for line in open("endurance.jsonl")]
    last = notes[-1]["hours"]
    window = max(1.0, last / 8)
    # The first hours fill caches and sessions, which is not a leak.
    start = min(4.0, last / 4)
    spans = [(start, start + window), (last - window, last)]
    minutes = [n for n in notes if n["kind"] == "minute"]

    def middle(numbers):
        numbers = [n for n in numbers if n is not None]
        return statistics.median(numbers) if numbers else float("nan")

    def both(pick, among=minutes):
        return [middle(pick(n) for n in among if a <= n["hours"] <= b) for a, b in spans]

    if compact:
        now = minutes[-1]["nodes"]
        for what, unit, name in (("vmrss", 1024, "memory"), ("data", 1024, "data"), ("disk", 1 << 20, "disk")):
            each = [f"{now[i][what] / unit:.1f}" if what in now[i] else "-" for i in sorted(now)]
            say(f"  {name}, {'GB' if unit > 1024 else 'MB'}: " + ", ".join(each))
        return
    say(f"hours {spans[0][0]:.1f}-{spans[0][1]:.1f} against {spans[1][0]:.1f}-{spans[1][1]:.1f}, medians:")
    ids = sorted(minutes[-1]["nodes"])
    for what in ("vmrss", "files", "threads", "data", "disk", "client_sessions", "keys"):
        found = [both(lambda n: n["nodes"][i].get(what)) for i in ids]
        say(f"  {what}: " + ", ".join(f"node {i} {a:.0f} -> {b:.0f}" for i, (a, b) in zip(ids, found)))
    quiet = [n for n in minutes if n["quiet"]]
    for kind in ("write", "read"):
        for at in ("p50", "p99"):
            a, b = both(lambda n: (n["ms"][kind] or {}).get(at), quiet)
            say(f"  {kind} {at}, quiet minutes: {a:.2f} -> {b:.2f} ms")
    audits = [n for n in notes if n["kind"] == "audit"]
    for kind in ("write", "read"):
        a, b = both(lambda n: n["speeds"][kind]["per_second"], audits)
        say(f"  {kind}s per second, 64 clients: {a:.0f} -> {b:.0f}")
    faults = [n for n in notes if n["kind"] == "fault"]
    for name in FAULTS:
        some = [f for f in faults if f["name"] == name]
        if some:
            gaps, backs = [f["gap_s"] for f in some], [f["back_s"] for f in some]
            say(
                f"  {name} x{len(some)}: without a write median {middle(gaps)} s, at most "
                f"{max(gaps)} s; caught up in at most {max(backs)} s"
            )
    total = collections.Counter()
    for n in minutes:
        total.update({k: v for k, v in n["counts"].items() if k != "expiring"})
    say("  " + ", ".join(f"{v} {k}" for k, v in sorted(total.items())))


def evidence(cluster):
    """What the nodes logged, kept here for whoever looks into a failure."""
    for i, node in cluster.nodes.items():
        try:
            log = node.ssh("sudo journalctl -u quorum --since -3h --no-pager", check=False)
            pathlib.Path(f"node{i}.log").write_text(log)
        except subprocess.TimeoutExpired:
            pass


def main():
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("nodes")
    parser.add_argument("--hours", type=float, default=48)
    parser.add_argument("--rehearse", action="store_true", help="everything once")
    parser.add_argument("--seed", type=int, default=1)
    options = parser.parse_args()
    listed = json.loads(pathlib.Path(options.nodes).read_text())
    cluster = trial.Cluster([trial.Node(n) for n in listed])
    if len(cluster.nodes) != 5:
        sys.exit("this needs five nodes")

    def settings(i):
        kind = "disk" if i in ON_DISK else "memory"
        return {"DATA": kind, "SESSION_TIMEOUT_SECS": 3600, "AUTH_PROTECT_OBSERVABILITY": "false"}

    # The system's own updates restart services, and sometimes the machine.
    updates = "apt-daily.timer apt-daily-upgrade.timer unattended-upgrades.service"
    for node in cluster.nodes.values():
        node.ssh(f"sudo systemctl disable --now {updates}", check=False)
    trial.install(cluster, "admin", settings)
    run = Run(cluster, options)
    threading.Thread(target=run.sampler, daemon=True).start()
    try:
        run.fill()
        say(f"{KEYS} keys written")
        run.doing = "nothing"
        run.start_load()
        run.wait(60)
        rehearse(run) if options.rehearse else endure(run)
        run.wait(65)  # one more sample
    except BaseException as e:
        run.over.set()
        say(f"{type(e).__name__}: {e}; so far wrong: {run.problems}")
        evidence(cluster)
        report()
        sys.exit(1)
    run.over.set()
    report()
    say(f"ok; the nodes sent {trial.traffic(cluster) / 1e9:.1f} GB since their machines' last start")


if __name__ == "__main__":
    main()
    os._exit(0)
