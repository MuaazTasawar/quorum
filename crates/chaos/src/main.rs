//! Failure injection for a running Quorum cluster, on Linux, macOS and Windows, for local
//! processes or Docker containers, at any cluster size.
//!
//! ```text
//! chaos --cluster compose status
//! chaos --cluster compose partition --node 2
//! chaos --cluster local:5 kill --node 4 --dry-run
//! ```

mod cluster;
mod plan;
mod run;
mod status;

use clap::{Args, Parser, Subcommand};
use cluster::ClusterSpec;
use plan::{Fault, Platform, Target};
use std::time::Duration;

#[derive(Parser)]
#[command(
    name = "chaos",
    about = "Failure injection for a running Quorum cluster"
)]
struct Cli {
    /// The cluster: `local:N` (API on 800i, Raft on 700i), `compose:N` (the Docker Compose
    /// cluster), or a JSON file describing the nodes.
    #[arg(
        long,
        global = true,
        env = "QUORUM_CHAOS_CLUSTER",
        default_value = "local:3"
    )]
    cluster: String,

    /// Show the commands without running them.
    #[arg(long, global = true)]
    dry_run: bool,

    #[command(subcommand)]
    command: Command,
}

#[derive(Args)]
struct Which {
    /// The node, by its id in the cluster.
    #[arg(long, conflicts_with = "pid", required_unless_present = "pid")]
    node: Option<u32>,
    /// A local process id instead (local nodes only).
    #[arg(long)]
    pid: Option<u32>,
}

impl Which {
    fn target(&self) -> Target {
        match (self.node, self.pid) {
            (Some(node), _) => Target::Node(node),
            (None, Some(pid)) => Target::Pid(pid),
            (None, None) => unreachable!("clap requires one"),
        }
    }
}

#[derive(Subcommand)]
enum Command {
    /// Every node's role, term and progress, and whether the cluster is healthy.
    Status {
        /// Talk HTTPS (nodes started with QUORUM_TLS_CERT_FILE / QUORUM_TLS_KEY_FILE).
        #[arg(long)]
        https: bool,
        /// A private CA certificate to trust for HTTPS (for example certs/ca.pem from certgen).
        #[arg(long)]
        ca: Option<String>,
        /// An API token, for nodes that protect /health.
        #[arg(long, env = "QUORUM_TOKEN", hide_env_values = true)]
        token: Option<String>,
        /// How long to wait for each node, in milliseconds.
        #[arg(long, default_value_t = 2000)]
        timeout_ms: u64,
    },
    /// Kill a node outright (SIGKILL / taskkill / docker kill).
    Kill(Which),
    /// Freeze a node without killing it (SIGSTOP / docker pause): a hung process.
    Pause(Which),
    /// Unfreeze a paused node.
    Resume(Which),
    /// Start a killed container again (Docker backend).
    Restart {
        #[arg(long)]
        node: u32,
    },
    /// Cut a node off from the others.
    Partition {
        #[arg(long)]
        node: u32,
    },
    /// Undo a partition, for one node or every node.
    Heal {
        #[arg(long, conflicts_with = "all", required_unless_present = "all")]
        node: Option<u32>,
        #[arg(long)]
        all: bool,
    },
}

fn main() {
    let cli = Cli::parse();
    if let Err(error) = run_cli(cli) {
        eprintln!("error: {error:#}");
        std::process::exit(1);
    }
}

fn run_cli(cli: Cli) -> anyhow::Result<()> {
    let cluster = ClusterSpec::resolve(&cli.cluster)?;
    let platform = Platform::current();
    let (fault, targets) = match cli.command {
        Command::Status {
            https,
            ca,
            token,
            timeout_ms,
        } => {
            let ca_pem = ca
                .map(|path| {
                    std::fs::read(&path).map_err(|e| anyhow::anyhow!("cannot read {path}: {e}"))
                })
                .transpose()?;
            let access = status::Access {
                https: https || ca_pem.is_some(),
                ca_pem,
                token,
                timeout: Duration::from_millis(timeout_ms),
            };
            let rows = status::collect(&cluster, &access)?;
            for line in status::table(&rows) {
                println!("{line}");
            }
            println!();
            for line in status::assess(&rows) {
                println!("{line}");
            }
            return Ok(());
        }
        Command::Kill(which) => (Fault::Kill, vec![which.target()]),
        Command::Pause(which) => (Fault::Pause, vec![which.target()]),
        Command::Resume(which) => (Fault::Resume, vec![which.target()]),
        Command::Restart { node } => (Fault::Restart, vec![Target::Node(node)]),
        Command::Partition { node } => (Fault::Partition, vec![Target::Node(node)]),
        Command::Heal {
            node: Some(node), ..
        } => (Fault::Heal, vec![Target::Node(node)]),
        Command::Heal { node: None, .. } => (
            Fault::Heal,
            cluster.nodes.iter().map(|n| Target::Node(n.id)).collect(),
        ),
    };
    let heal_all = fault == Fault::Heal && targets.len() > 1;
    for target in targets {
        let (steps, note) = plan::plan(&cluster, platform, fault, target)?;
        match run::execute(&steps, platform, &mut run::System, cli.dry_run) {
            Ok(done) => done.iter().for_each(|line| println!("{line}")),
            // Healing everything also visits nodes that were never cut off; their "rule not
            // found" is expected, not a failure.
            Err(error) if heal_all => println!("{}", heal_all_skip(target, &format!("{error:#}"))),
            Err(error) => return Err(error),
        }
        if let Some(note) = note {
            println!("note: {note}");
        }
    }
    Ok(())
}

/// The line for a node that `heal --all` could not heal. Most of them were simply never cut
/// off, and each backend says so in its own words; anything else is a real failure and is
/// shown in full.
fn heal_all_skip(target: Target, error: &str) -> String {
    const NOT_CUT_OFF: [&str; 3] = [
        "already exists in network",  // docker network connect: still connected
        "No rules match",             // netsh: no firewall rule to delete
        "does a matching rule exist", // iptables -D: no such rule
    ];
    let Target::Node(id) = target else {
        return format!("could not heal: {error}");
    };
    if NOT_CUT_OFF.iter().any(|marker| error.contains(marker)) {
        format!("node {id}: not cut off, nothing to undo")
    } else {
        format!("node {id}: could not heal: {error}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn heal_all_names_nodes_that_were_never_cut_off_briefly_and_keeps_real_errors() {
        let docker = "`docker network connect --alias node1 quorum-net quorum-node1` failed (exit code: 1): \
                      Error response from daemon: endpoint with name quorum-node1 already exists in network quorum-net";
        assert_eq!(
            heal_all_skip(Target::Node(1), docker),
            "node 1: not cut off, nothing to undo"
        );
        assert_eq!(
            heal_all_skip(Target::Node(2), "No rules match the specified criteria."),
            "node 2: not cut off, nothing to undo"
        );
        let daemon_down = "Cannot connect to the Docker daemon";
        assert_eq!(
            heal_all_skip(Target::Node(3), daemon_down),
            format!("node 3: could not heal: {daemon_down}")
        );
    }
}
