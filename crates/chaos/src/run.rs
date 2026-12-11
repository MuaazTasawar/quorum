//! Carries out a plan: runs its commands, or only shows them for `--dry-run`.

use crate::plan::{parse_pid, pid_lookup, signal_cmd, Cmd, Platform, Process, Step};
use anyhow::{bail, Context};

/// Runs commands. A trait so tests can see what would run and supply canned output.
pub trait Runner {
    /// Runs `cmd` and returns what it printed; an error if it could not run or failed.
    fn run(&mut self, cmd: &Cmd) -> anyhow::Result<String>;
}

/// Runs commands for real.
pub struct System;

impl Runner for System {
    fn run(&mut self, cmd: &Cmd) -> anyhow::Result<String> {
        let output = std::process::Command::new(&cmd.program)
            .args(&cmd.args)
            .output()
            .with_context(|| {
                format!(
                    "could not run {}: is it installed and on PATH?",
                    cmd.program
                )
            })?;
        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            let stdout = String::from_utf8_lossy(&output.stdout);
            let detail = if stderr.trim().is_empty() {
                stdout
            } else {
                stderr
            };
            bail!("`{cmd}` failed ({}): {}", output.status, detail.trim());
        }
        Ok(String::from_utf8_lossy(&output.stdout).to_string())
    }
}

/// Carries out `steps` and returns what was done, one line each. With `dry_run` nothing
/// runs and the lines say what would have.
pub fn execute(
    steps: &[Step],
    platform: Platform,
    runner: &mut dyn Runner,
    dry_run: bool,
) -> anyhow::Result<Vec<String>> {
    let mut done = Vec::new();
    let mut go = |cmd: &Cmd, done: &mut Vec<String>| -> anyhow::Result<String> {
        if dry_run {
            done.push(format!("would run: {cmd}"));
            Ok(String::new())
        } else {
            let output = runner.run(cmd)?;
            done.push(format!("ran: {cmd}"));
            Ok(output)
        }
    };
    for step in steps {
        match step {
            Step::Run(cmd) => {
                go(cmd, &mut done)?;
            }
            Step::Signal { process, action } => {
                let pid = match process {
                    Process::Pid(pid) => pid.to_string(),
                    Process::ListeningOn(port) => {
                        let lookup = pid_lookup(platform, *port);
                        let output = go(&lookup, &mut done)?;
                        if dry_run {
                            format!("<pid listening on {port}>")
                        } else {
                            parse_pid(platform, *port, &output)?.to_string()
                        }
                    }
                };
                go(&signal_cmd(platform, &pid, *action), &mut done)?;
            }
        }
    }
    Ok(done)
}

#[cfg(test)]
pub mod tests {
    use super::*;
    use crate::cluster::ClusterSpec;
    use crate::plan::{plan, Fault, Target};
    use std::collections::VecDeque;

    /// Records every command and answers from a script.
    #[derive(Default)]
    pub struct Recorder {
        pub ran: Vec<String>,
        pub answers: VecDeque<anyhow::Result<String>>,
    }

    impl Runner for Recorder {
        fn run(&mut self, cmd: &Cmd) -> anyhow::Result<String> {
            self.ran.push(cmd.to_string());
            self.answers
                .pop_front()
                .unwrap_or_else(|| Ok(String::new()))
        }
    }

    #[test]
    fn killing_a_local_node_finds_its_pid_then_kills_it() {
        let cluster = ClusterSpec::local(3);
        let (steps, _) = plan(&cluster, Platform::Linux, Fault::Kill, Target::Node(2)).unwrap();
        let mut runner = Recorder {
            answers: VecDeque::from([Ok("31337\n".to_string())]),
            ..Recorder::default()
        };
        let done = execute(&steps, Platform::Linux, &mut runner, false).unwrap();
        assert_eq!(
            runner.ran,
            ["lsof -nP -iTCP:7002 -sTCP:LISTEN -t", "kill -KILL 31337"]
        );
        assert_eq!(done.len(), 2);
    }

    #[test]
    fn on_windows_the_pid_comes_from_netstat_and_taskkill_kills_it() {
        let cluster = ClusterSpec::local(3);
        let (steps, _) = plan(&cluster, Platform::Windows, Fault::Kill, Target::Node(1)).unwrap();
        let netstat = "  TCP    127.0.0.1:7001   0.0.0.0:0   LISTENING   808\n";
        let mut runner = Recorder {
            answers: VecDeque::from([Ok(netstat.to_string())]),
            ..Recorder::default()
        };
        execute(&steps, Platform::Windows, &mut runner, false).unwrap();
        assert_eq!(runner.ran, ["netstat -ano -p TCP", "taskkill /F /PID 808"]);
    }

    #[test]
    fn a_dry_run_runs_nothing_and_shows_everything() {
        let cluster = ClusterSpec::local(3);
        let (steps, _) = plan(&cluster, Platform::Linux, Fault::Kill, Target::Node(3)).unwrap();
        let mut runner = Recorder::default();
        let done = execute(&steps, Platform::Linux, &mut runner, true).unwrap();
        assert!(runner.ran.is_empty());
        assert_eq!(
            done,
            [
                "would run: lsof -nP -iTCP:7003 -sTCP:LISTEN -t",
                "would run: kill -KILL \"<pid listening on 7003>\""
            ]
        );
    }

    #[test]
    fn a_failing_command_stops_the_plan_with_its_error() {
        let cluster = ClusterSpec::local(3);
        let (steps, _) =
            plan(&cluster, Platform::Linux, Fault::Partition, Target::Node(1)).unwrap();
        let mut runner = Recorder {
            answers: VecDeque::from([Err(anyhow::anyhow!("Permission denied (you must be root)"))]),
            ..Recorder::default()
        };
        let error = execute(&steps, Platform::Linux, &mut runner, false).unwrap_err();
        assert!(error.to_string().contains("root"));
        assert_eq!(runner.ran.len(), 1, "the second rule is not attempted");
    }

    #[test]
    fn a_node_that_is_not_running_is_reported_not_guessed() {
        let cluster = ClusterSpec::local(3);
        let (steps, _) = plan(&cluster, Platform::Linux, Fault::Kill, Target::Node(1)).unwrap();
        let mut runner = Recorder::default(); // lsof prints nothing
        let error = execute(&steps, Platform::Linux, &mut runner, false).unwrap_err();
        assert!(error.to_string().contains("is the node running"));
        assert_eq!(runner.ran.len(), 1, "nothing is killed");
    }

    #[test]
    fn the_system_runner_reports_a_missing_program() {
        let error = System
            .run(&Cmd::new("quorum-chaos-no-such-program", &[]))
            .unwrap_err();
        assert!(error.to_string().contains("installed"), "{error}");
    }
}
