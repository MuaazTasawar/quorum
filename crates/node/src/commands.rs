//! What the `node` program does besides running a node: looking into a backup, and restoring one.

use crate::config::NodeConfig;
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use storage::{inspect_backup, restore_backup, BackupContents};

const USAGE: &str = "\
Usage:
  quorum-node                      Run a node. All settings come from QUORUM_... environment
                                   variables.
  quorum-node check-backup <FILE>  Check a backup from GET /admin/backup and say what is in it.
  quorum-node restore <FILE>       Fill this node's empty storage directory from a backup. Uses the
                                   same environment variables as running the node. Do this for every
                                   node of the new cluster, with the same file, before starting any
                                   of them.
  quorum-node --version
  quorum-node --help

Built from source, the program is target/release/node.";

#[derive(Debug, PartialEq, Eq)]
pub enum Command {
    CheckBackup(PathBuf),
    Restore(PathBuf),
    Version,
    Help,
}

/// Reads the program's arguments. `None`: there are none, so run a node.
pub fn parse(mut args: impl Iterator<Item = OsString>) -> anyhow::Result<Option<Command>> {
    let Some(name) = args.next() else {
        return Ok(None);
    };
    let mut file = || {
        args.next()
            .map(PathBuf::from)
            .ok_or_else(|| anyhow::anyhow!("which file? Give the backup's path\n\n{USAGE}"))
    };
    let command = match name.to_str() {
        Some("check-backup") => Command::CheckBackup(file()?),
        Some("restore") => Command::Restore(file()?),
        Some("--version" | "-V") => Command::Version,
        Some("--help" | "-h" | "help") => Command::Help,
        _ => anyhow::bail!("unknown command {name:?}\n\n{USAGE}"),
    };
    if let Some(extra) = args.next() {
        anyhow::bail!("unexpected argument {extra:?}\n\n{USAGE}");
    }
    Ok(Some(command))
}

pub fn run(command: Command) -> anyhow::Result<()> {
    match command {
        Command::Help => println!("{USAGE}"),
        Command::Version => println!("quorum-node {}", env!("CARGO_PKG_VERSION")),
        Command::CheckBackup(path) => {
            let contents = inspect_backup(&path)
                .map_err(|e| anyhow::anyhow!("{}: not a usable backup: {e}", path.display()))?;
            println!("{} is a complete backup.", path.display());
            describe(&contents);
        }
        Command::Restore(path) => restore(&path, &NodeConfig::from_env()?)?,
    }
    Ok(())
}

fn describe(contents: &BackupContents) {
    let metadata = &contents.metadata;
    println!("  keys:            {}", contents.keys);
    println!("  client sessions: {}", contents.sessions);
    println!("  size:            {} bytes", contents.file_bytes);
    println!(
        "  position:        index {}, term {}",
        metadata.last_included_index, metadata.last_included_term
    );
    let members: Vec<String> = metadata.membership.ids().map(|id| id.to_string()).collect();
    println!(
        "  taken from:      a cluster of nodes {}",
        members.join(", ")
    );
}

fn restore(path: &Path, config: &NodeConfig) -> anyhow::Result<()> {
    if config.join {
        anyhow::bail!(
            "QUORUM_JOIN is set: a node that joins a running cluster is sent the data by it and \
             must start empty. Restore only the nodes the new cluster starts with"
        );
    }
    let members = config.base_membership();
    let ids: Vec<String> = members.ids().map(|id| id.to_string()).collect();
    let alone = members.len() == 1;
    let contents = restore_backup(path, &config.storage_dir, members)?;
    println!(
        "Restored {} into {} for node {}.",
        path.display(),
        config.storage_dir.display(),
        config.id
    );
    describe(&contents);
    println!("  new cluster:     nodes {}", ids.join(", "));
    if alone {
        println!(
            "QUORUM_PEERS is not set, so this node is a cluster of its own. Start it, then add \
             others with POST /admin/members."
        );
    } else {
        println!(
            "Restore the same file on every one of these nodes before you start any of them, and \
             make sure the old cluster is stopped."
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parsed(args: &[&str]) -> anyhow::Result<Option<Command>> {
        parse(args.iter().map(OsString::from))
    }

    #[test]
    fn no_arguments_run_a_node_and_each_command_is_understood() {
        assert_eq!(parsed(&[]).unwrap(), None);
        for (args, expected) in [
            (
                &["check-backup", "a b.snap"][..],
                Command::CheckBackup("a b.snap".into()),
            ),
            (&["restore", "x"], Command::Restore("x".into())),
            (&["--version"], Command::Version),
            (&["--help"], Command::Help),
        ] {
            assert_eq!(parsed(args).unwrap(), Some(expected));
        }
    }

    #[test]
    fn a_mistyped_command_never_runs_a_node() {
        for args in [
            &["restor", "x"][..],
            &["restore"],
            &["check-backup"],
            &["restore", "x", "y"],
            &[""],
        ] {
            let message = parsed(args).unwrap_err().to_string();
            assert!(message.contains("Usage:"), "{args:?}: {message}");
        }
    }
}
