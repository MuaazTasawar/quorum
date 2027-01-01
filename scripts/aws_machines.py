#!/usr/bin/env python3
"""Runs Quorum on real machines: creates them on AWS, starts the trial, deletes them again.

One machine per node, spread over the region's availability zones, and one more that builds
Quorum, sends the load and breaks things (scripts/machines_trial.py). THIS COSTS MONEY: about
$0.60 an hour for the default six machines, plus traffic between the zones. Every machine deletes
itself after --hours, even if this computer is switched off. Everything is tagged project=quorum,
and `down` deletes what `up` made and nothing else.

Needs the AWS CLI, signed in, and ssh.

    python scripts/aws_machines.py up --profile quorum
    python scripts/aws_machines.py run        # sends the source, starts the trial in the background
    python scripts/aws_machines.py run --endure 48   # days of load and faults instead (about $30)
    python scripts/aws_machines.py results    # what the trial has printed so far
    python scripts/aws_machines.py allow      # after this computer's internet address changed
    python scripts/aws_machines.py down
"""
import argparse
import datetime
import json
import os
import pathlib
import subprocess
import sys
import time
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parent.parent
STATE = ROOT / "target" / "aws-machines"
KEY = STATE / "key"
NAME = "quorum-machines"
TAGS = [{"Key": "project", "Value": "quorum"}, {"Key": "Name", "Value": NAME}]
UBUNTU = "099720109477"  # Canonical's account

# The limit is a date on the disk, not a countdown: it must outlive the resets of the trial.
USER_DATA = """#!/bin/bash
cat > /etc/systemd/system/limit.service <<'END'
[Service]
Type=oneshot
ExecStart=/usr/bin/systemctl poweroff
END
cat > /etc/systemd/system/limit.timer <<'END'
[Timer]
OnCalendar={until}
Persistent=true
[Install]
WantedBy=timers.target
END
systemctl daemon-reload
systemctl enable --now limit.timer
sync
{more}
touch /home/ubuntu/ready
sync
"""

BUILD_TOOLS = """export DEBIAN_FRONTEND=noninteractive
apt-get update -qq && apt-get install -y -qq build-essential pkg-config libssl-dev
sudo -u ubuntu bash -c 'curl -sSf https://sh.rustup.rs | sh -s -- -y --profile minimal'
"""


def load():
    path = STATE / "state.json"
    if not path.exists():
        sys.exit("no machines: run `up` first")
    return json.loads(path.read_text())


def save(state):
    (STATE / "state.json").write_text(json.dumps(state, indent=1))


def aws(state, *args, check=True):
    command = ["aws", "ec2", *args, "--region", state["region"], "--output", "json"]
    if state["profile"]:
        command += ["--profile", state["profile"]]
    done = subprocess.run(
        command, capture_output=True, text=True, env=dict(os.environ, AWS_PAGER="")
    )
    if done.returncode:
        if check:
            raise RuntimeError(f"aws ec2 {args[0]}: {done.stderr.strip()}")
        return None
    return json.loads(done.stdout) if done.stdout.strip() else {}


def tags_for(kind):
    return json.dumps({"ResourceType": kind, "Tags": TAGS})


def ssh_command(address):
    known = STATE / "known_hosts"
    return [
        "ssh", "-i", KEY.as_posix(), "-o", "StrictHostKeyChecking=accept-new",
        "-o", f"UserKnownHostsFile={known.as_posix()}", "-o", "ConnectTimeout=8",
        "-o", "ServerAliveInterval=15", f"ubuntu@{address}",
    ]  # fmt: skip


def ssh(address, command, data=None, check=True):
    done = subprocess.run(ssh_command(address) + [command], input=data, capture_output=True)
    if check and done.returncode:
        sys.exit(f"ssh {address}: {done.stderr.decode(errors='replace').strip()}")
    return done.stdout.decode(errors="replace") if done.returncode == 0 else None


def up(options):
    state = {"region": options.region, "profile": options.profile, "machines": []}
    others = aws(
        state, "describe-instances", "--filters", "Name=tag:project,Values=quorum",
        "Name=instance-state-name,Values=pending,running,stopping,stopped",
    )  # fmt: skip
    if others["Reservations"]:
        sys.exit("there are machines tagged project=quorum already: delete them first")
    STATE.mkdir(parents=True, exist_ok=True)
    for old in STATE.iterdir():
        old.unlink()
    save(state)
    subprocess.run(
        ["ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-C", NAME, "-f", KEY.as_posix()],
        check=True,
    )
    try:
        create(state, options)
    except (RuntimeError, KeyboardInterrupt) as e:
        print(f"{e}\ndeleting what was made")
        down(options)
        sys.exit(1)
    for machine in state["machines"]:
        for _ in range(60):
            if ssh(machine["public"], "test -f ready", check=False) is not None:
                break
            time.sleep(5)
        else:
            sys.exit(f"{machine['name']} did not become ready; run `down`")
        print(f"{machine['name']}: {machine['zone']}, {machine['private']}, ready")


def allow(state):
    """Lets this computer, and no other, reach the machines by ssh."""
    with urllib.request.urlopen("https://checkip.amazonaws.com", timeout=20) as answer:
        me = answer.read().decode().strip() + "/32"
    group = state["group"]
    rules = aws(state, "describe-security-groups", "--group-ids", group)["SecurityGroups"][0]
    allowed = [r["CidrIp"] for p in rules["IpPermissions"] for r in p["IpRanges"]]
    ssh_port = ["--group-id", group, "--protocol", "tcp", "--port", "22", "--cidr"]
    for other in allowed:
        if other != me:
            aws(state, "revoke-security-group-ingress", *ssh_port, other)
    if me not in allowed:
        aws(state, "authorize-security-group-ingress", *ssh_port, me)


def create(state, options):
    public = (STATE / "key.pub").read_text().strip()
    aws(
        state, "import-key-pair", "--key-name", NAME, "--public-key-material",
        "fileb://" + (STATE / "key.pub").as_posix(), "--tag-specifications", tags_for("key-pair"),
    )  # fmt: skip
    state["key"] = NAME
    save(state)
    subnets = aws(state, "describe-subnets", "--filters", "Name=default-for-az,Values=true")
    subnets = sorted(subnets["Subnets"], key=lambda s: s["AvailabilityZone"])
    group = aws(
        state, "create-security-group", "--group-name", NAME, "--vpc-id", subnets[0]["VpcId"],
        "--description", "Quorum on real machines", "--tag-specifications",
        tags_for("security-group"),
    )["GroupId"]  # fmt: skip
    state["group"] = group
    save(state)
    allow(state)
    aws(
        state, "authorize-security-group-ingress", "--group-id", group, "--protocol", "all",
        "--source-group", group,
    )  # fmt: skip
    images = aws(
        state, "describe-images", "--owners", UBUNTU, "--filters", "Name=state,Values=available",
        "Name=name,Values=ubuntu/images/hvm-ssd-gp3/ubuntu-noble-24.04-amd64-server-*",
    )["Images"]  # fmt: skip
    image = max(images, key=lambda i: i["CreationDate"])
    until = datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(hours=options.hours)
    until = until.strftime("%Y-%m-%d %H:%M:%S UTC")
    wanted = [(f"node{i}", options.node_type, i - 1) for i in range(1, options.nodes + 1)]
    wanted.append(("driver", options.driver_type, len(subnets) - 1))
    for name, kind, place in wanted:
        subnet = subnets[place % len(subnets)]
        data = STATE / "user-data"
        script = USER_DATA.format(until=until, more=BUILD_TOOLS if name == "driver" else "")
        data.write_text(script, newline="\n")
        disk = {"VolumeSize": options.disk, "VolumeType": "gp3", "DeleteOnTermination": True}
        made = aws(
            state, "run-instances", "--image-id", image["ImageId"], "--instance-type", kind,
            "--key-name", NAME, "--security-group-ids", group, "--subnet-id", subnet["SubnetId"],
            "--associate-public-ip-address", "--instance-initiated-shutdown-behavior", "terminate",
            "--metadata-options", "HttpTokens=required", "--user-data", "file://" + data.as_posix(),
            "--block-device-mappings",
            json.dumps([{"DeviceName": image["RootDeviceName"], "Ebs": disk}]),
            "--tag-specifications", tags_for("instance"), tags_for("volume"),
        )["Instances"][0]  # fmt: skip
        machine = {"name": name, "id": made["InstanceId"], "zone": subnet["AvailabilityZone"]}
        machine["private"] = made["PrivateIpAddress"]
        state["machines"].append(machine)
        save(state)
    ids = [m["id"] for m in state["machines"]]
    aws(state, "wait", "instance-running", "--instance-ids", *ids)
    running = aws(state, "describe-instances", "--instance-ids", *ids)["Reservations"]
    addresses = {i["InstanceId"]: i["PublicIpAddress"] for r in running for i in r["Instances"]}
    for machine in state["machines"]:
        machine["public"] = addresses[machine["id"]]
    save(state)
    print(f"{len(ids)} machines, which delete themselves at {until}; key {public.split()[0]}")


def run(options):
    state = load()
    nodes = [m for m in state["machines"] if m["name"] != "driver"]
    driver = next(m["public"] for m in state["machines"] if m["name"] == "driver")
    # The driver gets a key of its own; this computer's never leaves it.
    ssh(driver, "test -f .ssh/id_ed25519 || ssh-keygen -q -t ed25519 -N '' -f .ssh/id_ed25519")
    key = ssh(driver, "cat .ssh/id_ed25519.pub").strip()
    for node in nodes:
        add = f"grep -qF '{key}' .ssh/authorized_keys || echo '{key}' >> .ssh/authorized_keys; sync"
        ssh(node["public"], add)
    files = subprocess.run(
        ["git", "ls-files", "-z", "--cached", "--others", "--exclude-standard"],
        cwd=ROOT, capture_output=True, check=True,
    ).stdout  # fmt: skip
    tar = ["tar", "-czf", "-", "--null", "-T", "-"]
    archive = subprocess.run(tar, cwd=ROOT, input=files, capture_output=True, check=True).stdout
    ssh(driver, "mkdir -p quorum && tar xzm -C quorum", archive)  # m: or cargo keeps old builds
    keep = ("name", "zone", "private")
    listed = json.dumps([{k: n[k] for k in keep} for n in nodes]).encode()
    ssh(driver, "cat > nodes.json", listed)
    trial = "python3 -u quorum/scripts/machines_trial.py nodes.json " + " ".join(options.tests)
    if options.rehearse or options.endure:
        how = "--rehearse" if options.rehearse else f"--hours {options.endure}"
        trial = f"python3 -u quorum/scripts/endurance.py nodes.json {how}"
    # The console keeps the results for a while after the machine is gone.
    keep_running = f"{trial} > trial.txt 2>&1; sudo tee /dev/console < trial.txt > /dev/null"
    ssh(driver, "rm -f done; nohup sh -c '" + keep_running + "; touch done' > /dev/null 2>&1 < /dev/null &")
    print("started; see `results`")


def results(_options):
    state = load()
    driver = next(m["public"] for m in state["machines"] if m["name"] == "driver")
    print(ssh(driver, "cat trial.txt; test -f done && echo FINISHED || echo STILL RUNNING"))
    report = ssh(driver, "cat trial.json", check=False)
    if report:
        (STATE / "trial.json").write_text(report)


def down(_options):
    state = load()
    made = [m["id"] for m in state["machines"]]
    # Some may have deleted themselves already.
    there = aws(state, "describe-instances", "--filters", "Name=tag:project,Values=quorum")
    there = {i["InstanceId"] for r in there["Reservations"] for i in r["Instances"]}
    ids = [i for i in made if i in there]
    if ids:
        aws(state, "terminate-instances", "--instance-ids", *ids)
        aws(state, "wait", "instance-terminated", "--instance-ids", *ids)
    if state.get("group"):
        aws(state, "delete-security-group", "--group-id", state["group"])
    if state.get("key"):
        aws(state, "delete-key-pair", "--key-name", state["key"])
    for name in ("state.json", "key", "key.pub"):
        (STATE / name).unlink(missing_ok=True)
    print(f"deleted {len(ids)} machines, their disks, the key and the firewall rules")


def main():
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    commands = parser.add_subparsers(required=True)
    p = commands.add_parser("up")
    p.add_argument("--region", default="eu-north-1")
    p.add_argument("--profile", default="")
    p.add_argument("--nodes", type=int, default=5)
    p.add_argument("--hours", type=float, default=3, help="every machine deletes itself after this")
    p.add_argument("--disk", type=int, default=20, help="gigabytes for every machine")
    p.add_argument("--node-type", default="c7i-flex.large")
    p.add_argument("--driver-type", default="m7i-flex.large")
    p.set_defaults(action=up)
    p = commands.add_parser("run")
    p.add_argument("tests", nargs="*", help="only these tests (default: all)")
    p.add_argument("--endure", type=float, metavar="HOURS", help="scripts/endurance.py instead")
    p.add_argument("--rehearse", action="store_true", help="the same, everything once")
    p.set_defaults(action=run)
    commands.add_parser("results").set_defaults(action=results)
    commands.add_parser("allow").set_defaults(action=lambda _: allow(load()))
    commands.add_parser("down").set_defaults(action=down)
    options = parser.parse_args()
    options.action(options)


if __name__ == "__main__":
    main()
