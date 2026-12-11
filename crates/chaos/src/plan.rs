//! What each fault means as operating-system commands, per backend and platform.
//!
//! Everything here is pure: a plan is a list of steps, built without touching the system,
//! so every platform's commands are tested on every platform. Running a plan (or printing
//! it, for `--dry-run`) is the executor's job.

use crate::cluster::{Backend, ClusterSpec, NodeSpec};
use anyhow::{bail, Context};
use std::fmt;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Platform {
    Windows,
    Linux,
    MacOs,
    Other,
}

impl Platform {
    pub fn current() -> Self {
        if cfg!(target_os = "windows") {
            Platform::Windows
        } else if cfg!(target_os = "linux") {
            Platform::Linux
        } else if cfg!(target_os = "macos") {
            Platform::MacOs
        } else {
            Platform::Other
        }
    }

    fn is_unix(self) -> bool {
        matches!(self, Platform::Linux | Platform::MacOs | Platform::Other)
    }
}

/// One command to run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Cmd {
    pub program: String,
    pub args: Vec<String>,
}

impl Cmd {
    pub fn new(program: &str, args: &[&str]) -> Self {
        Self {
            program: program.to_string(),
            args: args.iter().map(|a| a.to_string()).collect(),
        }
    }
}

impl fmt::Display for Cmd {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.program)?;
        for arg in &self.args {
            if arg.is_empty() || arg.contains(|c: char| c.is_whitespace() || c == '"') {
                write!(f, " \"{}\"", arg.replace('"', "\\\""))?;
            } else {
                write!(f, " {arg}")?;
            }
        }
        Ok(())
    }
}

/// Which process a step acts on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Process {
    Pid(u32),
    /// The process listening on this TCP port: found at run time.
    ListeningOn(u16),
}

/// One step of a plan.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Step {
    Run(Cmd),
    /// Send a signal-like action to a local process, found first if need be.
    Signal {
        process: Process,
        action: Signal,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Signal {
    Kill,
    Stop,
    Continue,
}

/// The faults the CLI can cause, and their undoing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fault {
    Kill,
    Pause,
    Resume,
    Restart,
    Partition,
    Heal,
}

/// How to act on a node: by its id in the cluster, or (local backend) by a process id.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Target {
    Node(u32),
    Pid(u32),
}

/// The plan for `fault` on `target`, and a note on what it does and does not cover.
pub fn plan(
    cluster: &ClusterSpec,
    platform: Platform,
    fault: Fault,
    target: Target,
) -> anyhow::Result<(Vec<Step>, Option<&'static str>)> {
    if let Target::Pid(pid) = target {
        if cluster.backend == Backend::Docker {
            bail!(
                "--pid is for local processes; with the docker backend name the node with --node"
            );
        }
        return local_process_plan(platform, fault, Process::Pid(pid)).map(|s| (s, None));
    }
    let Target::Node(id) = target else {
        unreachable!()
    };
    let node = cluster.node(id)?;
    match cluster.backend {
        Backend::Docker => docker_plan(cluster, node, fault),
        Backend::Local => match fault {
            Fault::Partition | Fault::Heal => local_firewall_plan(platform, fault, node),
            Fault::Restart => bail!(
                "a local node cannot be restarted from here: start it again with the same \
                 settings and storage directory (it recovers its log and rejoins)"
            ),
            _ => local_process_plan(platform, fault, Process::ListeningOn(node.raft_port))
                .map(|s| (s, None)),
        },
    }
}

fn docker_plan(
    cluster: &ClusterSpec,
    node: &NodeSpec,
    fault: Fault,
) -> anyhow::Result<(Vec<Step>, Option<&'static str>)> {
    let container = node.container.as_deref().context("no container name")?;
    let run = |args: &[&str]| Step::Run(Cmd::new("docker", args));
    Ok(match fault {
        Fault::Kill => (vec![run(&["kill", container])], None),
        Fault::Pause => (
            vec![run(&["pause", container])],
            Some("the container is frozen, as if the node hung: its connections stay open but nothing answers"),
        ),
        Fault::Resume => (vec![run(&["unpause", container])], None),
        Fault::Restart => (vec![run(&["start", container])], None),
        Fault::Partition => {
            let network = cluster.network()?;
            (
                vec![run(&["network", "disconnect", network, container])],
                Some("the container is off the cluster network in both directions; its published API port is unreachable too until heal"),
            )
        }
        Fault::Heal => {
            let network = cluster.network()?;
            // Reconnecting loses the service-name alias the other nodes dial it by, so it
            // is given back explicitly.
            let mut args = vec!["network", "connect"];
            if let Some(alias) = node.alias.as_deref() {
                args.extend(["--alias", alias]);
            }
            args.extend([network, container]);
            (vec![run(&args)], None)
        }
    })
}

fn local_process_plan(
    platform: Platform,
    fault: Fault,
    process: Process,
) -> anyhow::Result<Vec<Step>> {
    let action = match fault {
        Fault::Kill => Signal::Kill,
        Fault::Pause | Fault::Resume if platform == Platform::Windows => bail!(
            "pausing a process is not supported on Windows; use the docker backend \
             (--cluster compose) for pause and resume"
        ),
        Fault::Pause => Signal::Stop,
        Fault::Resume => Signal::Continue,
        _ => unreachable!("handled by the caller"),
    };
    Ok(vec![Step::Signal { process, action }])
}

/// The firewall rule name for a node, so heal removes exactly what partition added.
fn rule_name(node: &NodeSpec) -> String {
    format!("quorum-chaos-node{}", node.id)
}

fn local_firewall_plan(
    platform: Platform,
    fault: Fault,
    node: &NodeSpec,
) -> anyhow::Result<(Vec<Step>, Option<&'static str>)> {
    let port = node.raft_port.to_string();
    let name = rule_name(node);
    match platform {
        Platform::Linux => {
            // Drops new connections to the node's Raft port and every packet the node sends
            // from it, so connections other nodes opened to it die too. The node's own
            // outgoing connections (to the other nodes' ports) are not touched.
            let flag = if fault == Fault::Partition {
                "-I"
            } else {
                "-D"
            };
            let rule = |chain: &str, dir: &str| {
                Step::Run(Cmd::new(
                    "iptables",
                    &[
                        flag,
                        chain,
                        "-p",
                        "tcp",
                        dir,
                        &port,
                        "-m",
                        "comment",
                        "--comment",
                        &name,
                        "-j",
                        "DROP",
                    ],
                ))
            };
            Ok((
                vec![rule("INPUT", "--dport"), rule("OUTPUT", "--sport")],
                (fault == Fault::Partition).then_some(
                    "needs root (sudo). Blocks the node's Raft port in both directions; connections the \
                     node itself opens to other nodes' ports still work, so this is a one-sided partition \
                     when every node shares one host. The docker backend isolates a node completely.",
                ),
            ))
        }
        Platform::Windows => {
            let step = if fault == Fault::Partition {
                Cmd::new(
                    "netsh",
                    &[
                        "advfirewall",
                        "firewall",
                        "add",
                        "rule",
                        &format!("name={name}"),
                        "dir=in",
                        "action=block",
                        "protocol=TCP",
                        &format!("localport={port}"),
                    ],
                )
            } else {
                Cmd::new(
                    "netsh",
                    &[
                        "advfirewall",
                        "firewall",
                        "delete",
                        "rule",
                        &format!("name={name}"),
                    ],
                )
            };
            Ok((
                vec![Step::Run(step)],
                (fault == Fault::Partition).then_some(
                    "needs an Administrator terminal. Windows Firewall does NOT filter loopback \
                     (127.0.0.1) traffic, so this only partitions nodes that reach each other over a \
                     real network address. The docker backend works on one machine.",
                ),
            ))
        }
        Platform::MacOs | Platform::Other => bail!(
            "local partitions are only supported on Linux (iptables) and Windows (netsh); \
             use the docker backend (--cluster compose) on this platform"
        ),
    }
}

/// The command that finds the process listening on `port`, and how to read its output.
pub fn pid_lookup(platform: Platform, port: u16) -> Cmd {
    if platform.is_unix() {
        Cmd::new(
            "lsof",
            &["-nP", &format!("-iTCP:{port}"), "-sTCP:LISTEN", "-t"],
        )
    } else {
        Cmd::new("netstat", &["-ano", "-p", "TCP"])
    }
}

/// Reads the process id out of the lookup command's output.
pub fn parse_pid(platform: Platform, port: u16, output: &str) -> anyhow::Result<u32> {
    let pids: Vec<u32> = if platform.is_unix() {
        output
            .lines()
            .filter_map(|l| l.trim().parse().ok())
            .collect()
    } else {
        // "  TCP    127.0.0.1:7002    0.0.0.0:0    LISTENING    4242"
        output
            .lines()
            .filter_map(|line| {
                let cols: Vec<&str> = line.split_whitespace().collect();
                let [proto, local, _, state, pid] = cols.as_slice() else {
                    return None;
                };
                let local_port = local.rsplit(':').next()?.parse::<u16>().ok()?;
                (proto.eq_ignore_ascii_case("TCP") && *state == "LISTENING" && local_port == port)
                    .then(|| pid.parse().ok())
                    .flatten()
            })
            .collect()
    };
    let mut unique = pids.clone();
    unique.sort_unstable();
    unique.dedup();
    match unique.as_slice() {
        [pid] => Ok(*pid),
        [] => bail!("no process is listening on port {port}: is the node running?"),
        many => bail!("several processes listen on port {port} ({many:?}); use --pid"),
    }
}

/// The command for a signal on a known process.
pub fn signal_cmd(platform: Platform, pid: &str, action: Signal) -> Cmd {
    match (platform, action) {
        (Platform::Windows, Signal::Kill) => Cmd::new("taskkill", &["/F", "/PID", pid]),
        (_, Signal::Kill) => Cmd::new("kill", &["-KILL", pid]),
        (_, Signal::Stop) => Cmd::new("kill", &["-STOP", pid]),
        (_, Signal::Continue) => Cmd::new("kill", &["-CONT", pid]),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cmds(steps: &[Step]) -> Vec<String> {
        steps
            .iter()
            .map(|s| match s {
                Step::Run(c) => c.to_string(),
                Step::Signal { process, action } => format!("{action:?} {process:?}"),
            })
            .collect()
    }

    fn compose() -> ClusterSpec {
        ClusterSpec::compose(5)
    }

    #[test]
    fn docker_faults_are_the_same_on_every_platform() {
        for platform in [Platform::Windows, Platform::Linux, Platform::MacOs] {
            let p = |fault| {
                cmds(
                    &plan(&compose(), platform, fault, Target::Node(2))
                        .unwrap()
                        .0,
                )
            };
            assert_eq!(p(Fault::Kill), ["docker kill quorum-node2"]);
            assert_eq!(p(Fault::Restart), ["docker start quorum-node2"]);
            assert_eq!(p(Fault::Pause), ["docker pause quorum-node2"]);
            assert_eq!(p(Fault::Resume), ["docker unpause quorum-node2"]);
            assert_eq!(
                p(Fault::Partition),
                ["docker network disconnect quorum-net quorum-node2"]
            );
            assert_eq!(
                p(Fault::Heal),
                ["docker network connect --alias node2 quorum-net quorum-node2"],
                "the alias the other nodes dial must come back"
            );
        }
    }

    #[test]
    fn docker_needs_a_node_not_a_pid() {
        assert!(plan(&compose(), Platform::Linux, Fault::Kill, Target::Pid(1)).is_err());
        assert!(plan(&compose(), Platform::Linux, Fault::Kill, Target::Node(6)).is_err());
    }

    #[test]
    fn local_kill_and_pause_find_the_process_by_its_raft_port() {
        let local = ClusterSpec::local(3);
        let (steps, _) = plan(&local, Platform::Linux, Fault::Kill, Target::Node(3)).unwrap();
        assert_eq!(
            steps,
            [Step::Signal {
                process: Process::ListeningOn(7003),
                action: Signal::Kill
            }]
        );
        let (steps, _) = plan(&local, Platform::MacOs, Fault::Pause, Target::Pid(42)).unwrap();
        assert_eq!(
            steps,
            [Step::Signal {
                process: Process::Pid(42),
                action: Signal::Stop
            }]
        );
    }

    #[test]
    fn unsupported_combinations_say_what_to_use_instead() {
        let local = ClusterSpec::local(3);
        let error = |platform, fault| {
            plan(&local, platform, fault, Target::Node(1))
                .unwrap_err()
                .to_string()
        };
        assert!(error(Platform::Windows, Fault::Pause).contains("docker backend"));
        assert!(error(Platform::MacOs, Fault::Partition).contains("docker backend"));
        assert!(error(Platform::Linux, Fault::Restart).contains("start it again"));
    }

    #[test]
    fn a_linux_partition_and_its_heal_are_exact_inverses() {
        let local = ClusterSpec::local(3);
        let (cut, note) = plan(&local, Platform::Linux, Fault::Partition, Target::Node(2)).unwrap();
        let (heal, _) = plan(&local, Platform::Linux, Fault::Heal, Target::Node(2)).unwrap();
        assert_eq!(
            cmds(&cut),
            [
                "iptables -I INPUT -p tcp --dport 7002 -m comment --comment quorum-chaos-node2 -j DROP",
                "iptables -I OUTPUT -p tcp --sport 7002 -m comment --comment quorum-chaos-node2 -j DROP",
            ]
        );
        assert_eq!(
            cmds(&heal),
            cmds(&cut)
                .iter()
                .map(|c| c.replace(" -I ", " -D "))
                .collect::<Vec<_>>()
        );
        assert!(note.unwrap().contains("root"));
    }

    #[test]
    fn a_windows_partition_is_a_named_rule_and_warns_about_loopback() {
        let local = ClusterSpec::local(3);
        let (cut, note) =
            plan(&local, Platform::Windows, Fault::Partition, Target::Node(1)).unwrap();
        assert_eq!(
            cmds(&cut),
            ["netsh advfirewall firewall add rule name=quorum-chaos-node1 dir=in action=block protocol=TCP localport=7001"]
        );
        assert!(note.unwrap().contains("loopback"));
        let (heal, _) = plan(&local, Platform::Windows, Fault::Heal, Target::Node(1)).unwrap();
        assert_eq!(
            cmds(&heal),
            ["netsh advfirewall firewall delete rule name=quorum-chaos-node1"]
        );
    }

    #[test]
    fn signals_map_to_each_platforms_tool() {
        assert_eq!(
            signal_cmd(Platform::Windows, "9", Signal::Kill).to_string(),
            "taskkill /F /PID 9"
        );
        assert_eq!(
            signal_cmd(Platform::Linux, "9", Signal::Kill).to_string(),
            "kill -KILL 9"
        );
        assert_eq!(
            signal_cmd(Platform::MacOs, "9", Signal::Stop).to_string(),
            "kill -STOP 9"
        );
        assert_eq!(
            signal_cmd(Platform::Linux, "9", Signal::Continue).to_string(),
            "kill -CONT 9"
        );
    }

    #[test]
    fn the_pid_is_read_from_lsof_or_netstat() {
        assert_eq!(
            pid_lookup(Platform::Linux, 7002).to_string(),
            "lsof -nP -iTCP:7002 -sTCP:LISTEN -t"
        );
        assert_eq!(parse_pid(Platform::Linux, 7002, "4242\n").unwrap(), 4242);
        let netstat = "\nActive Connections\n\n  Proto  Local Address          Foreign Address        State           PID\n  \
            TCP    0.0.0.0:135            0.0.0.0:0              LISTENING       1000\n  \
            TCP    127.0.0.1:7002         0.0.0.0:0              LISTENING       4242\n  \
            TCP    127.0.0.1:7002         127.0.0.1:50000        ESTABLISHED     4242\n  \
            TCP    127.0.0.1:17002        0.0.0.0:0              LISTENING       5555\n  \
            TCP    [::]:7002              [::]:0                 LISTENING       4242\n";
        assert_eq!(parse_pid(Platform::Windows, 7002, netstat).unwrap(), 4242);
        assert!(parse_pid(Platform::Windows, 7009, netstat)
            .unwrap_err()
            .to_string()
            .contains("is the node running"));
        assert!(parse_pid(Platform::Linux, 1, "1\n2\n")
            .unwrap_err()
            .to_string()
            .contains("--pid"));
    }

    #[test]
    fn arguments_with_spaces_are_quoted_when_shown() {
        assert_eq!(
            Cmd::new("echo", &["a b", "c", ""]).to_string(),
            "echo \"a b\" c \"\""
        );
    }
}
