//! `status`: every node's view of the cluster, side by side, and what it adds up to.

use crate::cluster::ClusterSpec;
use anyhow::Context;
use serde::Deserialize;
use std::collections::BTreeMap;
use std::time::Duration;

/// The part of a node's `/health` this command shows.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct Health {
    pub role: String,
    pub current_term: u64,
    pub commit_index: u64,
    pub last_applied: u64,
    pub log_len: u64,
    #[serde(default)]
    pub leader_hint: Option<u32>,
    #[serde(default)]
    pub members: Vec<u32>,
}

/// One node's answer, or why there was none.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Row {
    pub id: u32,
    pub api: String,
    pub health: Result<Health, String>,
}

/// How to reach the APIs.
pub struct Access {
    pub https: bool,
    /// PEM of a private CA to trust, for HTTPS.
    pub ca_pem: Option<Vec<u8>>,
    pub token: Option<String>,
    pub timeout: Duration,
}

/// Asks every node for its `/health`.
pub fn collect(cluster: &ClusterSpec, access: &Access) -> anyhow::Result<Vec<Row>> {
    let mut builder = reqwest::blocking::Client::builder().timeout(access.timeout);
    if access.https {
        builder = builder.https_only(true);
        if let Some(pem) = &access.ca_pem {
            for der in certificate_ders(pem)? {
                builder = builder.add_root_certificate(
                    reqwest::Certificate::from_der(&der)
                        .context("the CA certificate is not usable")?,
                );
            }
        }
    }
    let client = builder
        .build()
        .context("could not set up the HTTP client")?;
    let scheme = if access.https { "https" } else { "http" };
    Ok(cluster
        .nodes
        .iter()
        .map(|node| {
            let mut request = client.get(format!("{scheme}://{}/health", node.api));
            if let Some(token) = &access.token {
                request = request.bearer_auth(token);
            }
            let health = match request.send() {
                Err(e) => Err(describe(&e)),
                Ok(resp) if resp.status().as_u16() == 401 || resp.status().as_u16() == 403 => {
                    Err(format!(
                        "HTTP {}: the node wants an API token (--token or QUORUM_TOKEN)",
                        resp.status().as_u16()
                    ))
                }
                Ok(resp) if !resp.status().is_success() => {
                    Err(format!("HTTP {}", resp.status().as_u16()))
                }
                Ok(resp) => resp
                    .json::<Health>()
                    .map_err(|e| format!("answered, but not with a health document: {e}")),
            };
            Row {
                id: node.id,
                api: node.api.clone(),
                health,
            }
        })
        .collect())
}

fn describe(error: &reqwest::Error) -> String {
    if error.is_timeout() {
        "unreachable (timed out)".into()
    } else if error.is_connect() {
        "unreachable (connection refused or no route)".into()
    } else {
        format!("unreachable ({error})")
    }
}

/// The certificates in a PEM file, checked in Rust before the platform TLS library sees
/// them (some platform libraries misbehave on input that is not a certificate).
fn certificate_ders(pem: &[u8]) -> anyhow::Result<Vec<Vec<u8>>> {
    use rustls_pki_types::{pem::PemObject, CertificateDer};
    let ders: Vec<Vec<u8>> = CertificateDer::pem_slice_iter(pem)
        .map(|item| item.map(|der| der.as_ref().to_vec()))
        .collect::<Result<_, _>>()
        .map_err(|_| anyhow::anyhow!("the CA file is not valid PEM"))?;
    if ders.is_empty() || ders.iter().any(|d| d.first() != Some(&0x30)) {
        anyhow::bail!("the CA file holds no certificate");
    }
    Ok(ders)
}

/// What the answers add up to: problems first, `ok` lines after.
pub fn assess(rows: &[Row]) -> Vec<String> {
    let mut findings = Vec::new();
    let up: Vec<(&Row, &Health)> = rows
        .iter()
        .filter_map(|r| r.health.as_ref().ok().map(|h| (r, h)))
        .collect();
    let majority = rows.len() / 2 + 1;
    // Nodes that answer but do not follow the one clear leader (cut off from it, or unable to
    // talk to it, e.g. a peer certificate from another CA): up, yet no help to a majority.
    let leader = sole_leader(&up);
    let lost: Vec<(u32, u64)> = match leader {
        Some((id, leader_health)) => up
            .iter()
            .filter(|(r, h)| r.id != id && h.leader_hint != Some(id))
            .map(|(r, h)| {
                (
                    r.id,
                    leader_health.commit_index.saturating_sub(h.commit_index),
                )
            })
            .collect(),
        None => Vec::new(),
    };
    let working = up.len() - lost.len();
    let spare = |working: usize| match working.checked_sub(majority) {
        None => "without them no majority can commit writes".to_string(),
        Some(0) => "one more failure stops all writes".to_string(),
        Some(n) => format!("the cluster can lose {n} more before writes stop"),
    };
    if up.len() < majority {
        findings.push(format!(
            "PROBLEM: only {} of {} nodes answered; without a majority no writes can commit",
            up.len(),
            rows.len()
        ));
    } else if up.len() < rows.len() {
        // Still working, but with less to spare: say so, or a summary of "ok" hides a dead node.
        let down: Vec<u32> = rows
            .iter()
            .filter(|r| r.health.is_err())
            .map(|r| r.id)
            .collect();
        findings.push(format!(
            "degraded: node(s) {down:?} did not answer; {}",
            spare(working)
        ));
    }
    if let (Some((id, _)), false) = (leader, lost.is_empty()) {
        let ids: Vec<u32> = lost.iter().map(|(n, _)| *n).collect();
        let behind = lost.iter().map(|(_, b)| *b).max().unwrap_or(0);
        findings.push(format!(
            "degraded: node(s) {ids:?} answer but do not follow leader {id} ({behind} entries behind): \
             cut off from it, or unable to talk to it (a peer certificate from another CA?); {}",
            spare(working)
        ));
    }
    let mut leaders_by_term: BTreeMap<u64, Vec<u32>> = BTreeMap::new();
    for (row, health) in &up {
        if health.role == "Leader" {
            leaders_by_term
                .entry(health.current_term)
                .or_default()
                .push(row.id);
        }
    }
    for (term, leaders) in &leaders_by_term {
        if leaders.len() > 1 {
            findings.push(format!(
                "SAFETY VIOLATION: nodes {leaders:?} all claim to lead term {term}; Raft allows one leader per term"
            ));
        }
    }
    match leaders_by_term.len() {
        0 if !up.is_empty() => {
            findings.push("no leader: an election is in progress or no majority can talk".into())
        }
        0 => {}
        1 => {
            let (term, leaders) = leaders_by_term.iter().next().unwrap();
            if leaders.len() == 1 {
                findings.push(format!("ok: node {} leads term {term}", leaders[0]));
            }
        }
        _ => {
            let newest = *leaders_by_term.keys().last().unwrap();
            let stale: Vec<u32> = leaders_by_term
                .iter()
                .filter(|(t, _)| **t < newest)
                .flat_map(|(_, l)| l.iter().copied())
                .collect();
            findings.push(format!(
                "node(s) {stale:?} still think they lead an older term (cut off, not yet stepped down); \
                 the leader of term {newest} is the real one"
            ));
        }
    }
    let terms: Vec<u64> = up.iter().map(|(_, h)| h.current_term).collect();
    if let (Some(min), Some(max)) = (terms.iter().min(), terms.iter().max()) {
        if min != max {
            findings.push(format!(
                "terms differ ({min} to {max}): a node that was cut off is catching up or campaigning"
            ));
        }
    }
    findings
}

/// The leader, when exactly one node claims to lead the newest term any node claims.
fn sole_leader<'a>(up: &[(&Row, &'a Health)]) -> Option<(u32, &'a Health)> {
    let newest = up
        .iter()
        .filter(|(_, h)| h.role == "Leader")
        .map(|(_, h)| h.current_term)
        .max()?;
    let mut leaders = up
        .iter()
        .filter(|(_, h)| h.role == "Leader" && h.current_term == newest);
    match (leaders.next(), leaders.next()) {
        (Some((row, health)), None) => Some((row.id, *health)),
        _ => None,
    }
}

/// The table, one line per node.
pub fn table(rows: &[Row]) -> Vec<String> {
    let mut lines = vec![format!(
        "{:<5} {:<22} {:<10} {:>6} {:>8} {:>8} {:>8} {:>7}",
        "node", "api", "role", "term", "commit", "applied", "log", "leader"
    )];
    for row in rows {
        lines.push(match &row.health {
            Ok(h) => format!(
                "{:<5} {:<22} {:<10} {:>6} {:>8} {:>8} {:>8} {:>7}",
                row.id,
                row.api,
                h.role,
                h.current_term,
                h.commit_index,
                h.last_applied,
                h.log_len,
                h.leader_hint
                    .map_or_else(|| "-".to_string(), |l| l.to_string())
            ),
            Err(why) => format!("{:<5} {:<22} {why}", row.id, row.api),
        });
    }
    lines
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::sync::{Arc, Mutex};

    fn health(role: &str, term: u64) -> Health {
        Health {
            role: role.into(),
            current_term: term,
            commit_index: 10,
            last_applied: 10,
            log_len: 10,
            leader_hint: Some(1),
            members: vec![1, 2, 3],
        }
    }

    fn row(id: u32, h: Result<Health, String>) -> Row {
        Row {
            id,
            api: format!("127.0.0.1:800{id}"),
            health: h,
        }
    }

    #[test]
    fn a_healthy_cluster_has_one_leader() {
        let rows = [
            row(1, Ok(health("Leader", 4))),
            row(2, Ok(health("Follower", 4))),
            row(3, Ok(health("Follower", 4))),
        ];
        assert_eq!(assess(&rows), ["ok: node 1 leads term 4"]);
    }

    #[test]
    fn a_working_cluster_with_a_node_down_is_reported_as_degraded() {
        let down = || Err("unreachable (timed out)".to_string());
        let five = [
            row(1, Ok(health("Leader", 4))),
            row(2, down()),
            row(3, Ok(health("Follower", 4))),
            row(4, Ok(health("Follower", 4))),
            row(5, Ok(health("Follower", 4))),
        ];
        assert_eq!(
            assess(&five),
            [
                "degraded: node(s) [2] did not answer; the cluster can lose 1 more before writes stop",
                "ok: node 1 leads term 4"
            ]
        );
        let three = [
            row(1, Ok(health("Leader", 4))),
            row(2, Ok(health("Follower", 4))),
            row(3, down()),
        ];
        assert_eq!(
            assess(&three)[0],
            "degraded: node(s) [3] did not answer; one more failure stops all writes"
        );
    }

    #[test]
    fn a_node_that_answers_but_does_not_follow_the_leader_is_reported() {
        // Node 5 is up but shut out (say, a peer certificate from another CA): no leader known,
        // stuck behind. It cannot help a majority, so it counts against the spare.
        let mut shut_out = health("Follower", 4);
        shut_out.leader_hint = None;
        shut_out.commit_index = 3;
        let five = [
            row(1, Ok(health("Leader", 4))),
            row(2, Ok(health("Follower", 4))),
            row(3, Ok(health("Follower", 4))),
            row(4, Ok(health("Follower", 4))),
            row(5, Ok(shut_out.clone())),
        ];
        assert_eq!(
            assess(&five),
            [
                "degraded: node(s) [5] answer but do not follow leader 1 (7 entries behind): \
                 cut off from it, or unable to talk to it (a peer certificate from another CA?); \
                 the cluster can lose 1 more before writes stop",
                "ok: node 1 leads term 4"
            ]
        );
        // Together with a dead node, the spare counts both.
        let three = [
            row(1, Ok(health("Leader", 4))),
            row(2, Err("unreachable (timed out)".into())),
            row(3, Ok(shut_out)),
        ];
        let findings = assess(&three);
        assert!(findings[0].ends_with("did not answer; without them no majority can commit writes"));
        assert!(findings[1].starts_with("degraded: node(s) [3] answer but do not follow leader 1"));
    }

    #[test]
    fn two_leaders_in_one_term_is_flagged_as_a_safety_violation() {
        let rows = [
            row(1, Ok(health("Leader", 4))),
            row(2, Ok(health("Leader", 4))),
            row(3, Ok(health("Follower", 4))),
        ];
        assert!(assess(&rows)[0].starts_with("SAFETY VIOLATION"));
    }

    #[test]
    fn a_deposed_leader_in_an_older_term_is_explained_not_alarmed() {
        let rows = [
            row(1, Ok(health("Leader", 3))),
            row(2, Ok(health("Leader", 5))),
            row(3, Ok(health("Follower", 5))),
        ];
        let findings = assess(&rows);
        assert!(
            findings.iter().all(|f| !f.contains("VIOLATION")),
            "{findings:?}"
        );
        assert!(
            findings
                .iter()
                .any(|f| f.contains("[1]") && f.contains("term 5")),
            "{findings:?}"
        );
    }

    #[test]
    fn a_lost_majority_and_no_leader_are_reported() {
        let rows = [
            row(1, Ok(health("Candidate", 7))),
            row(2, Err("unreachable".into())),
            row(3, Err("unreachable".into())),
        ];
        let findings = assess(&rows);
        assert!(findings[0].contains("only 1 of 3"));
        assert!(findings.iter().any(|f| f.starts_with("no leader")));
    }

    #[test]
    fn the_table_shows_down_nodes_with_the_reason() {
        let lines = table(&[
            row(1, Ok(health("Leader", 2))),
            row(2, Err("unreachable (timed out)".into())),
        ]);
        assert_eq!(lines.len(), 3);
        assert!(lines[1].contains("Leader"));
        assert!(lines[2].contains("timed out"));
    }

    #[test]
    fn a_ca_file_must_hold_a_certificate() {
        assert!(certificate_ders(b"").is_err());
        assert!(certificate_ders(b"not pem at all").is_err());
        assert!(certificate_ders(
            b"-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n"
        )
        .is_err());
    }

    /// A one-request-at-a-time HTTP server answering `/health` with `body`, recording the
    /// Authorization header it saw.
    fn fake_node(status: u16, body: &'static str) -> (String, Arc<Mutex<Vec<String>>>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let seen2 = seen.clone();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else { return };
                let mut buf = [0u8; 4096];
                let n = stream.read(&mut buf).unwrap_or(0);
                let request = String::from_utf8_lossy(&buf[..n]).to_string();
                let auth = request
                    .lines()
                    .find(|l| l.to_ascii_lowercase().starts_with("authorization:"))
                    .unwrap_or("")
                    .to_string();
                seen2.lock().unwrap().push(auth);
                let _ = write!(
                    stream,
                    "HTTP/1.1 {status} X\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
            }
        });
        (addr, seen)
    }

    fn cluster_of(apis: &[String]) -> ClusterSpec {
        let mut spec = ClusterSpec::local(apis.len() as u32);
        for (node, api) in spec.nodes.iter_mut().zip(apis) {
            node.api = api.clone();
        }
        spec
    }

    const LEADER: &str = r#"{"node_id":1,"role":"Leader","current_term":3,"commit_index":9,"last_applied":9,"log_len":9,"leader_hint":1,"members":[1,2]}"#;

    #[test]
    fn status_reads_every_node_and_sends_the_token() {
        let (leader, seen) = fake_node(200, LEADER);
        let dead = {
            let l = TcpListener::bind("127.0.0.1:0").unwrap();
            l.local_addr().unwrap().to_string()
        };
        let access = Access {
            https: false,
            ca_pem: None,
            token: Some("s3cret".into()),
            // Roomy: on a loaded machine even a local server can take a while to answer.
            timeout: Duration::from_secs(10),
        };
        let rows = collect(&cluster_of(&[leader, dead]), &access).unwrap();
        assert_eq!(rows[0].health.as_ref().unwrap().role, "Leader");
        assert_eq!(rows[0].health.as_ref().unwrap().current_term, 3);
        assert!(rows[1]
            .health
            .as_ref()
            .unwrap_err()
            .starts_with("unreachable"));
        assert_eq!(
            seen.lock().unwrap()[0].to_ascii_lowercase(),
            "authorization: bearer s3cret"
        );
    }

    #[test]
    fn a_node_that_wants_a_token_says_so() {
        let (node, _) = fake_node(401, r#"{"error":"missing or invalid API token"}"#);
        let access = Access {
            https: false,
            ca_pem: None,
            token: None,
            // Roomy: on a loaded machine even a local server can take a while to answer.
            timeout: Duration::from_secs(10),
        };
        let rows = collect(&cluster_of(&[node]), &access).unwrap();
        assert!(rows[0].health.as_ref().unwrap_err().contains("--token"));
    }
}
