#!/usr/bin/env python3
"""Tries a release package the way somebody who downloaded it would, on any system.

Unpacks it, makes certificates and tokens, runs three nodes with HTTPS and mutual TLS, writes, kills
the leader, reads everything back from the new one, puts a new node in the place of the lost one as
docs/operations.md says, and takes, checks and restores a backup. Uses nothing but the programs in
the package and Python's own library.

    python3 scripts/try_package.py dist/quorum-1.0.0-linux-x86_64.tar.gz
"""
import http.client
import json
import os
import pathlib
import secrets
import shutil
import ssl
import subprocess
import sys
import tempfile
import time

RAFT, API = 7000, 8000
KEYS = 200


class Package:
    def __init__(self, archive, work):
        shutil.unpack_archive(archive, work)
        (self.directory,) = pathlib.Path(work).glob("quorum-*")
        self.work = pathlib.Path(work)
        self.tokens = {role: secrets.token_hex(32) for role in ("read", "write", "admin")}
        self.processes = {}

    def program(self, name):
        return str(self.directory / (name + (".exe" if os.name == "nt" else "")))

    def run(self, name, *arguments, env=None):
        """Runs a program that ends by itself and returns what it printed."""
        done = subprocess.run(
            [self.program(name), *arguments],
            cwd=self.work, env=env, capture_output=True, text=True, encoding="utf-8", timeout=120,
        )  # fmt: skip
        if done.returncode:
            sys.exit(f"{name} {arguments} ended with {done.returncode}:\n{done.stdout}{done.stderr}")
        return done.stdout

    def prepare(self):
        self.run("quorum-certgen", "cluster", "--nodes", "4", "--out", "certs")
        lines = "".join(f"{role} {token}\n" for role, token in self.tokens.items())
        (self.work / "tokens.txt").write_text(lines)
        (self.work / "tokens.txt").chmod(0o600)
        self.trust = ssl.create_default_context(cafile=str(self.work / "certs" / "ca.pem"))

    def settings(self, i, data="data", joins=()):
        """`joins`: the members of a running cluster that this node is to be added to."""
        certs = self.work / "certs"
        return dict(
            os.environ,
            QUORUM_NODE_ID=str(i),
            QUORUM_LISTEN_ADDR=f"127.0.0.1:{RAFT + i}",
            QUORUM_METRICS_ADDR=f"127.0.0.1:{API + i}",
            QUORUM_PEERS=",".join(f"{p}=127.0.0.1:{RAFT + p}" for p in joins or (1, 2, 3) if p != i),
            QUORUM_STORAGE_DIR=str(self.work / data / str(i)),
            QUORUM_TOKENS_FILE=str(self.work / "tokens.txt"),
            QUORUM_TLS_CERT_FILE=str(certs / f"node{i}.pem"),
            QUORUM_TLS_KEY_FILE=str(certs / f"node{i}.key"),
            QUORUM_PEER_TLS_CA_FILE=str(certs / "ca.pem"),
            QUORUM_PEER_TLS_CERT_FILE=str(certs / f"node{i}.pem"),
            QUORUM_PEER_TLS_KEY_FILE=str(certs / f"node{i}.key"),
            QUORUM_JOIN="true" if joins else "false",
            # One node keeps its data on the disk, so that this is tried too.
            QUORUM_DATA="disk" if i == 1 else "memory",
        )

    def start(self, i, data="data", joins=()):
        with open(self.work / f"node{i}.log", "ab") as log:
            self.processes[i] = subprocess.Popen(
                [self.program("quorum-node")], env=self.settings(i, data, joins), stdout=log,
                stderr=log,
            )

    def stop(self, i):
        process = self.processes.pop(i)
        process.kill()
        process.wait()

    def request(
        self, i, method, path, body=None, role="write", kind="application/octet-stream"
    ):
        connection = http.client.HTTPSConnection(
            "127.0.0.1", API + i, timeout=10, context=self.trust
        )
        try:
            headers = {"Authorization": "Bearer " + self.tokens[role]}
            if body is not None:
                headers["Content-Type"] = kind
            connection.request(method, path, body, headers)
            answer = connection.getresponse()
            return answer.status, answer.read()
        finally:
            connection.close()

    def leader(self):
        """The node that leads, once it has shown that it can: a write went through."""
        end = time.monotonic() + 60
        while time.monotonic() < end:
            for i, process in self.processes.items():
                if process.poll() is not None:
                    log = (self.work / f"node{i}.log").read_text(errors="replace")
                    sys.exit(f"node {i} ended with {process.returncode}:\n{log[-3000:]}")
                try:
                    status, answer = self.request(i, "PUT", "/kv/ready", b"yes")
                    if status == 200 and json.loads(answer)["applied"]:
                        return i
                except OSError:
                    pass
            time.sleep(0.3)
        sys.exit("no node became the leader within a minute")

    def change_members(self, method, path, body=None):
        """Asks the leader until the change is made: a new one is not ready for it at once."""
        end = time.monotonic() + 60
        while time.monotonic() < end:
            leader = self.leader()
            status, answer = self.request(
                leader, method, "/admin/members" + path, body, "admin", "application/json"
            )
            if status == 200 and json.loads(answer)["applied"]:
                return json.loads(answer)["members"]
            time.sleep(0.5)
        sys.exit(f"{method} members{path}: {status} {answer}")

    def check_keys(self, leader):
        for n in range(KEYS):
            status, answer = self.request(leader, "GET", f"/kv/key-{n}", role="read")
            if status != 200 or json.loads(answer)["value"] != f"value {n}":
                sys.exit(f"key-{n} is wrong on node {leader}: {status} {answer}")


def main():
    if len(sys.argv) != 2:
        sys.exit(__doc__)
    work = tempfile.mkdtemp(prefix="quorum-package-")
    package = Package(sys.argv[1], work)
    try:
        version = package.run("quorum-node", "--version").strip()
        for tool in ("quorum-certgen", "quorum-chaos", "quorum-bench"):
            package.run(tool, "--help")
        for file in ("LICENSE", "README.txt", "THIRD_PARTY_LICENSES.txt"):
            if not (package.directory / file).stat().st_size:
                sys.exit(f"{file} is empty")
        package.prepare()
        for i in (1, 2, 3):
            package.start(i)
        first = package.leader()
        print(f"{version}: node {first} leads", flush=True)
        for n in range(KEYS):
            status, answer = package.request(first, "PUT", f"/kv/key-{n}", f"value {n}".encode())
            if status != 200 or not json.loads(answer)["applied"]:
                sys.exit(f"key-{n} was not written: {status} {answer}")
        ca = str(package.work / "certs" / "ca.pem")
        print(package.run("quorum-chaos", "status", "--https", "--ca", ca).strip(), flush=True)
        nodes = ",".join(f"{i}=127.0.0.1:{API + i}" for i in (1, 2, 3))
        token = dict(os.environ, QUORUM_TOKEN=package.tokens["write"])
        short = ("--nodes", nodes, "--ca", ca, "--duration", "2s", "--warmup", "1s")
        package.run("quorum-bench", *short, env=token)

        package.stop(first)
        second = package.leader()
        package.check_keys(second)
        print(f"node {first} killed: node {second} leads and has every key", flush=True)

        package.change_members("DELETE", f"/{first}")
        package.start(4, joins=tuple(package.processes))
        joining = json.dumps({"id": 4, "addr": f"127.0.0.1:{RAFT + 4}"})
        members = package.change_members("POST", "", joining)
        if first in members or 4 not in members or len(members) != 3:
            sys.exit(f"the members are {members}")
        package.stop(next(i for i in (1, 2, 3) if i in package.processes and i != second))
        second = package.leader()
        package.check_keys(second)
        print(f"node 4 took the place of node {first}; with another one killed, nothing is lost")

        status, backup = package.request(second, "GET", "/admin/backup", role="admin")
        if status != 200:
            sys.exit(f"no backup: {status} {backup}")
        (package.work / "quorum.snap").write_bytes(backup)
        print(package.run("quorum-node", "check-backup", "quorum.snap").strip(), flush=True)
        for i in list(package.processes):
            package.stop(i)
        for i in (1, 2, 3):
            settings = package.settings(i, "restored")
            package.run("quorum-node", "restore", "quorum.snap", env=settings)
        for i in (1, 2, 3):
            package.start(i, "restored")
        package.check_keys(package.leader())
        print("a new cluster restored from the backup has every key: ok", flush=True)
    finally:
        for i in list(package.processes):
            package.stop(i)
        shutil.rmtree(work, ignore_errors=True)


if __name__ == "__main__":
    main()
