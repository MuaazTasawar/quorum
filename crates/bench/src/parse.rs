//! Reading the command line: node lists, durations and the kill command.

use anyhow::{bail, Context};
use std::collections::HashMap;
use std::time::Duration;

/// `1=127.0.0.1:8001,2=127.0.0.1:8002`, the same form as the SDK example's `QUORUM_NODES`.
pub fn nodes(raw: &str) -> anyhow::Result<HashMap<u32, String>> {
    let mut nodes = HashMap::new();
    for pair in raw.split(',').map(str::trim).filter(|p| !p.is_empty()) {
        let (id, addr) = pair
            .split_once('=')
            .with_context(|| format!("{pair:?}: expected id=host:port"))?;
        let id: u32 = id
            .trim()
            .parse()
            .with_context(|| format!("{pair:?}: the node id is not a number"))?;
        let addr = addr.trim();
        if !addr.contains(':') {
            bail!("{pair:?}: the address must be host:port");
        }
        if nodes.insert(id, addr.to_string()).is_some() {
            bail!("node {id} is listed twice");
        }
    }
    if nodes.is_empty() {
        bail!("no nodes given");
    }
    Ok(nodes)
}

/// `30s`, `500ms`, `2m`, or a bare number of seconds.
pub fn duration(raw: &str) -> Result<Duration, String> {
    let raw = raw.trim();
    let (number, unit) = match raw.find(|c: char| !c.is_ascii_digit() && c != '.') {
        Some(i) => raw.split_at(i),
        None => (raw, "s"),
    };
    let value: f64 = number
        .parse()
        .map_err(|_| format!("{raw:?} is not a duration (try 30s, 500ms, 2m)"))?;
    let seconds = match unit {
        "ms" => value / 1000.0,
        "s" => value,
        "m" => value * 60.0,
        _ => return Err(format!("{raw:?}: the unit must be ms, s or m")),
    };
    if !seconds.is_finite() || seconds < 0.0 {
        return Err(format!("{raw:?} is not a duration"));
    }
    Ok(Duration::from_secs_f64(seconds))
}

/// Splits a command line into program and arguments, honouring double quotes, and puts the
/// leader's id where `{id}` is. No shell is involved, so it behaves the same everywhere.
pub fn kill_command(template: &str, leader: u32) -> anyhow::Result<Vec<String>> {
    let mut words = Vec::new();
    let mut current = String::new();
    let mut quoted = false;
    let mut started = false;
    for c in template.chars() {
        match c {
            '"' => {
                quoted = !quoted;
                started = true;
            }
            c if c.is_whitespace() && !quoted => {
                if started {
                    words.push(std::mem::take(&mut current));
                    started = false;
                }
            }
            c => {
                current.push(c);
                started = true;
            }
        }
    }
    if quoted {
        bail!("the kill command has an unclosed quote");
    }
    if started {
        words.push(current);
    }
    if words.is_empty() {
        bail!("the kill command is empty");
    }
    Ok(words
        .into_iter()
        .map(|w| w.replace("{id}", &leader.to_string()))
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn node_lists_are_read_like_the_sdk_example() {
        let n = nodes("1=127.0.0.1:8001, 2=127.0.0.1:8002,").unwrap();
        assert_eq!(n.len(), 2);
        assert_eq!(n[&2], "127.0.0.1:8002");
        for bad in ["", "1", "x=a:1", "1=nohost", "1=a:1,1=a:2"] {
            assert!(nodes(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn durations_take_common_units() {
        assert_eq!(duration("30s").unwrap(), Duration::from_secs(30));
        assert_eq!(duration("500ms").unwrap(), Duration::from_millis(500));
        assert_eq!(duration("2m").unwrap(), Duration::from_secs(120));
        assert_eq!(duration("1.5").unwrap(), Duration::from_millis(1500));
        for bad in ["", "abc", "5h", "-1s"] {
            assert!(duration(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn the_kill_command_gets_the_leader_id_and_keeps_quoted_words_whole() {
        assert_eq!(
            kill_command("docker kill quorum-node{id}", 3).unwrap(),
            ["docker", "kill", "quorum-node3"]
        );
        assert_eq!(
            kill_command(
                r#"cargo run -p chaos -- --cluster "my cluster.json" kill --node {id}"#,
                1
            )
            .unwrap(),
            [
                "cargo",
                "run",
                "-p",
                "chaos",
                "--",
                "--cluster",
                "my cluster.json",
                "kill",
                "--node",
                "1"
            ]
        );
        assert_eq!(kill_command(r#"echo """#, 1).unwrap(), ["echo", ""]);
        assert!(kill_command("   ", 1).is_err());
        assert!(kill_command(r#"echo "open"#, 1).is_err());
    }
}
