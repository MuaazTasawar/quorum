#!/usr/bin/env python3
"""Installs Quorum on real machines, measures it, breaks them, and checks that nothing is lost.

Runs on a Linux machine of its own that can reach the nodes by ssh as a user with sudo; see
scripts/aws_machines.py, which makes them all and starts this. The nodes use HTTPS, API tokens
and mutual TLS between them.

    python3 scripts/machines_trial.py nodes.json [speed crash client zone cut restart]

nodes.json: [{"name": "node1", "zone": "a", "private": "10.0.0.1"}, ...]

While a test breaks something, clients write one new key after another. A test passes only if in
the end every node itself holds every write that was acknowledged.
"""
import concurrent.futures
import http.client
import json
import os
import pathlib
import secrets
import ssl
import subprocess
import sys
import threading
import time

SOURCE = pathlib.Path(__file__).resolve().parent.parent
RELEASE = SOURCE / "target" / "release"
WORK = pathlib.Path("trial-files")
WRITERS = 8
CUT_SECONDS = 60
TESTS = ("speed", "crash", "client", "zone", "cut", "restart")

UNIT = """[Unit]
Description=Quorum node
After=network-online.target
Wants=network-online.target
StartLimitIntervalSec=0
[Service]
EnvironmentFile=/etc/quorum/env
ExecStart=/usr/local/bin/quorum-node
StateDirectory=quorum
Restart=on-failure
RestartSec=1
LimitNOFILE=65536
[Install]
WantedBy=multi-user.target
"""


def say(text):
    print(f"[{time.strftime('%H:%M:%S')}] {text}", flush=True)


class Node:
    def __init__(self, listed):
        self.id = int(listed["name"].removeprefix("node"))
        self.zone = listed["zone"]
        self.ip = listed["private"]

    def ssh(self, command, data=None, check=True, timeout=60):
        options = ["-o", "StrictHostKeyChecking=accept-new", "-o", "ConnectTimeout=4"]
        options += ["-o", "ServerAliveInterval=2", "-o", "ServerAliveCountMax=2"]
        done = subprocess.run(
            ["ssh", *options, self.ip, command], input=data, capture_output=True, timeout=timeout
        )
        if check and done.returncode:
            sys.exit(f"node {self.id}: {command}: {done.stderr.decode(errors='replace')}")
        return done.stdout.decode(errors="replace")

    def reset(self, stay_down):
        """The machine restarts at once, as if its power had failed: nothing is written out."""
        if stay_down:
            self.ssh("sudo systemctl disable quorum 2>/dev/null; sync")
        go = "sudo sh -c 'echo 1 > /proc/sys/kernel/sysrq; echo b > /proc/sysrq-trigger'"
        try:
            self.ssh(go, check=False, timeout=8)
        except subprocess.TimeoutExpired:
            pass


class Cluster:
    def __init__(self, nodes):
        self.nodes = {n.id: n for n in nodes}
        self.context = None
        self.token = ""

    def connect(self, i, timeout=5):
        return http.client.HTTPSConnection(
            self.nodes[i].ip, 8000, timeout=timeout, context=self.context
        )

    def health(self, i):
        connection = self.connect(i, 2)
        try:
            connection.request("GET", "/health")
            return json.loads(connection.getresponse().read())
        except (OSError, http.client.HTTPException, ValueError):
            return None
        finally:
            connection.close()

    def healths(self):
        with concurrent.futures.ThreadPoolExecutor(len(self.nodes)) as pool:
            return dict(zip(self.nodes, pool.map(self.health, self.nodes)))

    def leader(self, among=None):
        """The leader of the newest term among the nodes that answer."""
        found = [h for i, h in self.healths().items() if h and (among is None or i in among)]
        leaders = [h for h in found if h["role"] == "Leader"]
        return max(leaders, key=lambda h: h["current_term"])["node_id"] if leaders else None

    def wait(self, condition, seconds, what):
        end = time.monotonic() + seconds
        while True:
            found = condition()
            if found:
                return found
            if time.monotonic() > end:
                sys.exit(f"FAILED: timed out waiting until {what}: {self.healths()}")
            time.sleep(0.2)

    def wait_equal(self, seconds, what="every node has applied the same entries"):
        def equal():
            all = list(self.healths().values())
            return all[0] and len({h and h["last_applied"] for h in all}) == 1

        self.wait(equal, seconds, what)


class Load:
    """Clients that write one new key after another, and note what was acknowledged and when."""

    def __init__(self, cluster, name, per_second=200):
        self.cluster = cluster
        self.name = name
        self.pause = WRITERS / per_second
        self.stopped = threading.Event()
        self.acknowledged = [[] for _ in range(WRITERS)]
        self.times = [[] for _ in range(WRITERS)]
        self.failures = [0] * WRITERS
        self.threads = [threading.Thread(target=self.write, args=(w,), daemon=True) for w in range(WRITERS)]
        for thread in self.threads:
            thread.start()

    def write(self, w):
        ids = list(self.cluster.nodes)
        target = ids[w % len(ids)]
        connection, n = None, 0
        headers = {"Content-Type": "application/json"}
        headers["Authorization"] = "Bearer " + self.cluster.token
        while not self.stopped.is_set():
            key = f"{self.name}-{w}-{n}"
            hint = None
            try:
                connection = connection or self.cluster.connect(target, 2)
                connection.request("PUT", f"/kv/{key}", json.dumps({"value": key}), headers)
                answer = json.loads(connection.getresponse().read())
                if answer.get("applied"):
                    self.acknowledged[w].append(key)
                    self.times[w].append(time.monotonic())
                    n += 1
                    time.sleep(self.pause)
                    continue
                hint = answer.get("leader_hint")
            except (OSError, http.client.HTTPException, ValueError):
                pass
            # Whether it was applied may be unknown, so the key is not used again.
            n += 1
            self.failures[w] += 1
            if connection:
                connection.close()
            connection = None
            target = hint if hint in ids and hint != target else ids[(ids.index(target) + 1) % len(ids)]
            time.sleep(0.05)

    def count(self):
        return sum(map(len, self.acknowledged))

    def stop(self):
        self.stopped.set()
        for thread in self.threads:
            thread.join()

    def longest_gap(self, start, end):
        """The longest time without any acknowledged write, in seconds."""
        at = [start] + [t for t in sorted(sum(self.times, [])) if start < t < end] + [end]
        return max(b - a for a, b in zip(at, at[1:]))

    def check(self):
        """Every node must answer every acknowledged key from its own copy."""
        self.cluster.wait_equal(120)
        keys = sum(self.acknowledged, [])

        def part(job):
            i, w = job
            missing = []
            connection = self.cluster.connect(i, 10)
            headers = {"Authorization": "Bearer " + self.cluster.token}
            for key in keys[w::4]:
                for attempt in range(5):
                    connection.request("GET", f"/kv/{key}", headers=headers)
                    answer = json.loads(connection.getresponse().read())
                    if answer.get("answered"):
                        break
                    time.sleep(0.5)
                if answer.get("value") != key:
                    missing.append((i, key, answer))
            connection.close()
            return missing

        jobs = [(i, w) for i in self.cluster.nodes for w in range(4)]
        with concurrent.futures.ThreadPoolExecutor(len(jobs)) as pool:
            missing = sum(pool.map(part, jobs), [])
        if missing:
            sys.exit(f"FAILED: {len(missing)} acknowledged writes are missing: {missing[:5]}")
        say(f"  all {len(keys)} acknowledged writes are on all {len(self.cluster.nodes)} nodes")
        return len(keys)


def install(cluster, role="write", more=lambda i: {}):
    """`role` is that of the API token; `more` gives a node further settings."""
    nodes = list(cluster.nodes.values())
    say("building")
    cargo = os.path.expanduser("~/.cargo/bin/cargo")
    build = [cargo, "build", "-q", "--release", "--locked"]
    build += ["-p", "node", "-p", "bench", "-p", "certgen"]
    subprocess.run(build, cwd=SOURCE, check=True)
    WORK.mkdir(exist_ok=True)
    certs = WORK / "certs"
    if not certs.exists():
        certgen = str(RELEASE / "certgen")
        subprocess.run([certgen, "ca", "--out", certs], check=True, capture_output=True)
        for n in nodes:
            node = ["node", "--id", str(n.id), "--ca-dir", str(certs), "--ip", n.ip]
            subprocess.run([certgen, *node], check=True, capture_output=True)
        (WORK / "tokens").write_text(f"{role} {secrets.token_hex(32)}\n")
    cluster.token = (WORK / "tokens").read_text().split()[1]
    cluster.context = ssl.create_default_context(cafile=certs / "ca.pem")

    def one(n):
        others = [f"{p.id}={p.ip}:7000" for p in nodes if p.id != n.id]
        env = {
            "NODE_ID": n.id,
            "PEERS": ",".join(others),
            "STORAGE_DIR": "/var/lib/quorum",
            "FOLLOWER_READS": "true",
            "TOKENS_FILE": "/etc/quorum/tokens",
            "TLS_CERT_FILE": "/etc/quorum/node.pem",
            "TLS_KEY_FILE": "/etc/quorum/node.key",
            "PEER_TLS_CA_FILE": "/etc/quorum/ca.pem",
            "PEER_TLS_CERT_FILE": "/etc/quorum/node.pem",
            "PEER_TLS_KEY_FILE": "/etc/quorum/node.key",
            **more(n.id),
        }
        n.ssh("sudo systemctl stop quorum 2>/dev/null; sudo mkdir -p /etc/quorum", check=False)
        n.ssh("sudo rm -rf /var/lib/quorum")
        files = {
            "/usr/local/bin/quorum-node": (RELEASE / "node").read_bytes(),
            "/etc/quorum/env": "".join(f"QUORUM_{k}={v}\n" for k, v in env.items()).encode(),
            "/etc/quorum/tokens": (WORK / "tokens").read_bytes(),
            "/etc/quorum/ca.pem": (certs / "ca.pem").read_bytes(),
            "/etc/quorum/node.pem": (certs / f"node{n.id}.pem").read_bytes(),
            "/etc/quorum/node.key": (certs / f"node{n.id}.key").read_bytes(),
            "/etc/systemd/system/quorum.service": UNIT.encode(),
        }
        for path, data in files.items():
            mode = "755" if path.endswith("quorum-node") else "600"
            n.ssh(f"sudo tee {path} > /dev/null && sudo chmod {mode} {path}", data)
        n.ssh("sudo systemctl daemon-reload; sudo systemctl enable quorum 2>/dev/null; sync")

    with concurrent.futures.ThreadPoolExecutor(len(nodes)) as pool:
        list(pool.map(one, nodes))
        list(pool.map(lambda n: n.ssh("sudo systemctl start quorum"), nodes))
    cluster.wait(cluster.leader, 60, "a leader is elected")
    cluster.wait_equal(60)
    say(f"{len(nodes)} nodes are running")


def speed(cluster, report):
    nodes = list(cluster.nodes.values())
    pings = {}
    for a in nodes:
        for b in nodes:
            if a.id < b.id:
                line = a.ssh(f"ping -q -c 20 -i 0.05 {b.ip} | tail -1")
                pings[f"{a.id}-{b.id}"] = {
                    "same_zone": a.zone == b.zone,
                    "average_ms": float(line.split("/")[4]),
                }
    for same in (True, False):
        some = [p["average_ms"] for p in pings.values() if p["same_zone"] == same]
        if some:
            where = "the same zone" if same else "different zones"
            say(f"  ping in {where}: {min(some):.2f} to {max(some):.2f} ms")
    synced = "dd if=/dev/zero of=/var/tmp/d bs=4k count=500 oflag=dsync 2>&1 | tail -1; rm /var/tmp/d"
    seconds = {n.id: float(n.ssh(synced).split(", ")[-2].split()[0]) for n in nodes}
    syncs = {i: s * 1000 / 500 for i, s in seconds.items()}
    say("  one 4 KB write to disk: " + ", ".join(f"{ms:.2f} ms" for ms in syncs.values()))
    report["pings"], report["disk_ms"], report["runs"] = pings, syncs, []
    runs = [["--workload", "write", "--concurrency", c] for c in ("1", "16", "64", "256")]
    runs += [["--workload", "read", "--concurrency", c] for c in ("1", "16", "64")]
    runs += [["--workload", "read", "--concurrency", "64", "--read-from-any-node"]]
    runs += [["--workload", "mixed", "--read-percent", "90", "--concurrency", "64"]]
    for run in runs:
        result = bench(cluster, *run, "--duration", "20s")
        report["runs"].append(result)
        any_node = ", any node" if result["read_from_any_node"] else ""
        for kind in ("writes", "reads"):
            r = result[kind]
            if r["count"]:
                say(
                    f"  {result['workload']}{any_node}, {result['concurrency']} clients: {kind} "
                    f"{r['per_second']:.0f}/s, p50 {r['p50_ms']:.2f}, p99 {r['p99_ms']:.2f}, "
                    f"max {r['max_ms']:.0f} ms"
                )
        if any(result["errors"].values()):
            say(f"  errors: {result['errors']}")
    say(f"  leader in {cluster.nodes[cluster.leader()].zone}")


def bench(cluster, *options):
    nodes = ",".join(f"{n.id}={n.ip}:8000" for n in cluster.nodes.values())
    command = [str(RELEASE / "bench"), "--nodes", nodes, "--json", "--ca", str(WORK / "certs/ca.pem")]
    env = dict(os.environ, QUORUM_TOKEN=cluster.token)
    done = subprocess.run(command + list(options), env=env, capture_output=True, text=True)
    if done.returncode:
        sys.exit(f"FAILED: bench {' '.join(options)}: {done.stderr[-3000:]}")
    return json.loads(done.stdout)


def broken(cluster, load, ids, act, others_lead=False):
    """Does `act` to the nodes `ids`; returns how long no write was acknowledged."""
    started = time.monotonic()
    act()
    others = [i for i in cluster.nodes if i not in ids]
    if others_lead:
        cluster.wait(lambda: cluster.leader(others), 60, "the other nodes have a leader")
    before = load.count()
    cluster.wait(lambda: load.count() > before + 200, 60, "writes go on")
    return round(load.longest_gap(started, time.monotonic()), 2)


def crash(cluster, report):
    """The leader's machine loses its power, five times."""
    load, report["crashes"] = Load(cluster, "crash"), []
    for _ in range(5):
        time.sleep(3)
        leader = cluster.wait(cluster.leader, 30, "there is a leader")
        at = time.monotonic()
        act = lambda: cluster.nodes[leader].reset(stay_down=False)
        gap = broken(cluster, load, [leader], act, others_lead=True)
        cluster.wait(lambda: caught_up(cluster, leader), 180, f"node {leader} is back")
        back = round(time.monotonic() - at, 1)
        say(f"  node {leader} (leader) reset: no writes for {gap} s, back and caught up after {back} s")
        report["crashes"].append({"node": leader, "gap_s": gap, "back_s": back})
    load.stop()
    report["crash_writes"], report["crash_failures"] = load.check(), sum(load.failures)


def client(cluster, report):
    """How long the leader's machine losing its power stalls users of the client library."""
    script = "case $1 in "
    for n in cluster.nodes.values():
        script += f"{n.id}) ip={n.ip};; "
    # In the background: the bench tool takes the end of the command for the moment of the kill,
    # and ssh takes seconds to notice that the machine is gone.
    script += "esac; timeout 9 ssh $ip "
    script += "\"sudo sh -c 'echo 1 > /proc/sys/kernel/sysrq; echo b > /proc/sysrq-trigger'\" "
    script += "> /dev/null 2>&1 &"
    (WORK / "reset.sh").write_text(script)
    report["client"] = []
    for _ in range(5):
        cluster.wait(cluster.leader, 60, "there is a leader")
        cluster.wait_equal(120)
        kill = ["--kill-after", "5s", "--kill-cmd", f"sh {WORK}/reset.sh {{id}}"]
        result = bench(cluster, "--concurrency", "16", "--duration", "25s", *kill)
        stall = result["failover"]["longest_gap_ms"] / 1000
        say(
            f"  node {result['failover']['leader']} (leader) reset: the client library wrote "
            f"nothing for {stall:.2f} s; {result['errors']}"
        )
        report["client"].append({"gap_s": round(stall, 2), "errors": result["errors"]})


def caught_up(cluster, i):
    all = cluster.healths()
    ahead = max((h["commit_index"] for h in all.values() if h), default=0)
    return all[i] and all[i]["last_applied"] >= ahead - 50


def zone(cluster, report):
    """Every machine in the leader's zone loses its power, and stays off for a while."""
    report["zones"] = []
    zones = {}
    for n in cluster.nodes.values():
        zones.setdefault(n.zone, []).append(n.id)
    load = Load(cluster, "zone")
    for name, ids in zones.items():
        time.sleep(3)

        def act():
            with concurrent.futures.ThreadPoolExecutor(len(ids)) as pool:
                list(pool.map(lambda i: cluster.nodes[i].reset(stay_down=True), ids))

        led = cluster.wait(cluster.leader, 30, "there is a leader") in ids
        gap = broken(cluster, load, ids, act, others_lead=True)
        before = load.count()
        time.sleep(30)
        meanwhile = load.count() - before
        for i in ids:
            on = lambda: cluster.nodes[i].ssh("echo on", check=False).strip() == "on"
            cluster.wait(on, 120, f"machine {i} is on")
            cluster.nodes[i].ssh("sudo systemctl enable quorum 2>/dev/null; sudo systemctl start quorum")
        at = time.monotonic()
        cluster.wait(lambda: all(caught_up(cluster, i) for i in ids), 180, f"nodes {ids} are back")
        back = round(time.monotonic() - at, 1)
        had = "with the leader" if led else "without the leader"
        say(
            f"  zone {name}, nodes {ids}, {had}, off: no writes for {gap} s, {meanwhile} writes in "
            f"30 s without it, caught up {back} s after starting"
        )
        report["zones"].append({"nodes": ids, "led": led, "gap_s": gap, "caught_up_s": back})
    load.stop()
    report["zone_writes"], report["zone_failures"] = load.check(), sum(load.failures)


def cut(cluster, report):
    """The network drops everything a node sends and is sent, though the node itself runs on."""
    report["cuts"] = []
    load = Load(cluster, "cut")
    for what in ("leader", "follower"):
        time.sleep(3)
        leader = cluster.wait(cluster.leader, 30, "there is a leader")
        i = leader if what == "leader" else next(i for i in cluster.nodes if i != leader)
        node = cluster.nodes[i]
        rule = "for p in 7000 8000; do for d in sport dport; do "
        rule += "sudo iptables {0} INPUT ! -i lo -p tcp --$d $p -j DROP; "
        rule += "sudo iptables {0} OUTPUT ! -o lo -p tcp --$d $p -j DROP; done; done"
        gap = broken(cluster, load, [i], lambda: node.ssh(rule.format("-A")), what == "leader")
        # From the inside: it must neither take writes nor answer reads.
        call = "curl -s -m 8 --cacert /dev/stdin -H 'Authorization: Bearer {}' https://localhost:8000/kv/{} {}"
        ca = (WORK / "certs/ca.pem").read_bytes()
        body = "-X PUT -H 'Content-Type: application/json' -d '{\"value\":\"alone\"}'"
        wrote = node.ssh(call.format(cluster.token, "alone", body), ca, check=False)
        read = node.ssh(call.format(cluster.token, load.acknowledged[0][0], ""), ca, check=False)
        if '"applied":true' in wrote or '"answered":true' in read:
            sys.exit(f"FAILED: node {i} answered on its own: {wrote} {read}")
        time.sleep(CUT_SECONDS)
        terms = {h["current_term"] for j, h in cluster.healths().items() if h and j != i}
        node.ssh(rule.format("-D"))
        at = time.monotonic()
        cluster.wait(lambda: caught_up(cluster, i), 120, f"node {i} is back")
        back = round(time.monotonic() - at, 1)
        time.sleep(5)
        after = {h["current_term"] for h in cluster.healths().values() if h}
        disturbed = after != terms
        say(
            f"  {what} (node {i}) cut off: no writes for {gap} s, it answered nothing on its own "
            f"({wrote[:60]!r}), caught up {back} s after the repair, "
            + ("a NEW ELECTION followed" if disturbed else "no election followed")
        )
        report["cuts"].append(
            {"what": what, "gap_s": gap, "caught_up_s": back, "election_after": disturbed}
        )
    load.stop()
    report["cut_writes"], report["cut_failures"] = load.check(), sum(load.failures)


def restart(cluster, report):
    """A rolling restart under load, the leader last, as for an upgrade."""
    load, report["restarts"] = Load(cluster, "restart"), []
    time.sleep(3)
    leader = cluster.wait(cluster.leader, 30, "there is a leader")
    for i in [i for i in cluster.nodes if i != leader] + [leader]:
        gap = broken(cluster, load, [i], lambda: cluster.nodes[i].ssh("sudo systemctl restart quorum"))
        cluster.wait(lambda: caught_up(cluster, i), 60, f"node {i} is back")
        role = "leader" if i == leader else "follower"
        say(f"  node {i} ({role}) restarted: longest time without a write {gap} s")
        report["restarts"].append({"node": i, "role": role, "gap_s": gap})
    load.stop()
    report["restart_writes"], report["restart_failures"] = load.check(), sum(load.failures)


def traffic(cluster):
    """Bytes each machine has sent since it started."""
    command = "cat /sys/class/net/e*/statistics/tx_bytes"
    return sum(int(n.ssh(command).split()[0]) for n in cluster.nodes.values())


def main():
    if len(sys.argv) < 2 or any(t not in TESTS for t in sys.argv[2:]):
        sys.exit(__doc__)
    listed = json.loads(pathlib.Path(sys.argv[1]).read_text())
    cluster = Cluster([Node(n) for n in listed])
    report = {"nodes": {n.id: n.zone for n in cluster.nodes.values()}}
    install(cluster)
    for name in sys.argv[2:] or TESTS:
        say(name)
        globals()[name](cluster, report)
        pathlib.Path("trial.json").write_text(json.dumps(report, indent=1))
    say(f"ok; the nodes sent {traffic(cluster) / 1e9:.1f} GB since their last start")


if __name__ == "__main__":
    main()
