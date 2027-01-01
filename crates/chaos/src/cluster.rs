//! Which cluster the CLI acts on: its nodes, where their APIs and Raft ports are, and
//! whether they are local processes or Docker containers.
//!
//! A cluster is named by `--cluster`: a preset (`local:3`, `compose:5`) or the path of a
//! JSON file describing any other layout:
//!
//! ```json
//! {
//!   "backend": "docker",
//!   "docker_network": "quorum-net",
//!   "nodes": [
//!     { "id": 1, "api": "127.0.0.1:18001", "raft_port": 7000, "container": "quorum-node1", "alias": "node1" }
//!   ]
//! }
//! ```

use anyhow::{bail, Context};
use serde::Deserialize;
use std::collections::BTreeSet;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Backend {
    /// Nodes are processes on this machine.
    Local,
    /// Nodes are Docker containers.
    Docker,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct NodeSpec {
    pub id: u32,
    /// The node's HTTP API, `host:port`.
    pub api: String,
    /// The port the node takes Raft connections on.
    pub raft_port: u16,
    /// The container (Docker backend).
    #[serde(default)]
    pub container: Option<String>,
    /// The name other nodes dial it by on the Docker network (Docker backend).
    #[serde(default)]
    pub alias: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct ClusterSpec {
    pub backend: Backend,
    #[serde(default)]
    pub docker_network: Option<String>,
    pub nodes: Vec<NodeSpec>,
}

/// The most nodes a preset makes; a bigger cluster is described in a file.
const MAX_PRESET_NODES: u32 = 50;

impl ClusterSpec {
    /// `local:N`: nodes 1..N on this machine as in docs/local-clusters.md, API on `800i` and
    /// Raft on `700i`.
    pub fn local(count: u32) -> Self {
        Self {
            backend: Backend::Local,
            docker_network: None,
            nodes: (1..=count)
                .map(|i| NodeSpec {
                    id: i,
                    api: format!("127.0.0.1:{}", 8000 + i),
                    raft_port: 7000 + i as u16,
                    container: None,
                    alias: None,
                })
                .collect(),
        }
    }

    /// `compose:N`: the Docker Compose cluster, containers `quorum-nodeI` on the
    /// `quorum-net` network, API published on `1800i`, Raft on 7000 inside each container.
    pub fn compose(count: u32) -> Self {
        Self {
            backend: Backend::Docker,
            docker_network: Some("quorum-net".into()),
            nodes: (1..=count)
                .map(|i| NodeSpec {
                    id: i,
                    api: format!("127.0.0.1:{}", 18000 + i),
                    raft_port: 7000,
                    container: Some(format!("quorum-node{i}")),
                    alias: Some(format!("node{i}")),
                })
                .collect(),
        }
    }

    /// Reads `--cluster`: a preset or a JSON file.
    pub fn resolve(name: &str) -> anyhow::Result<Self> {
        let spec = match Self::preset(name)? {
            Some(spec) => spec,
            None => {
                let text = std::fs::read_to_string(name).with_context(|| {
                    format!("{name:?} is neither a preset (local:N, compose:N) nor a readable file")
                })?;
                Self::from_json(&text).with_context(|| format!("in cluster file {name}"))?
            }
        };
        spec.validate()?;
        Ok(spec)
    }

    fn preset(name: &str) -> anyhow::Result<Option<Self>> {
        let (kind, count) = match name.split_once(':') {
            Some((kind, count)) => (kind, Some(count)),
            None => (name, None),
        };
        let make: fn(u32) -> Self = match kind {
            "local" => Self::local,
            "compose" => Self::compose,
            _ => return Ok(None),
        };
        let default = if kind == "local" { 3 } else { 5 };
        let count = match count {
            None => default,
            Some(raw) => raw
                .trim()
                .parse::<u32>()
                .ok()
                .filter(|n| (1..=MAX_PRESET_NODES).contains(n))
                .with_context(|| {
                    format!("{kind}:{raw}: the node count must be 1 to {MAX_PRESET_NODES}")
                })?,
        };
        Ok(Some(make(count)))
    }

    pub fn from_json(text: &str) -> anyhow::Result<Self> {
        let spec: Self = serde_json::from_str(text).context("not a valid cluster description")?;
        spec.validate()?;
        Ok(spec)
    }

    fn validate(&self) -> anyhow::Result<()> {
        if self.nodes.is_empty() {
            bail!("the cluster has no nodes");
        }
        let mut seen = BTreeSet::new();
        for node in &self.nodes {
            if !seen.insert(node.id) {
                bail!("node {} is listed twice", node.id);
            }
            if node.api.trim().is_empty() || !node.api.contains(':') {
                bail!(
                    "node {}: api must be host:port, got {:?}",
                    node.id,
                    node.api
                );
            }
            if self.backend == Backend::Docker && node.container.is_none() {
                bail!(
                    "node {}: the docker backend needs a container name",
                    node.id
                );
            }
        }
        Ok(())
    }

    pub fn node(&self, id: u32) -> anyhow::Result<&NodeSpec> {
        self.nodes.iter().find(|n| n.id == id).with_context(|| {
            let ids: Vec<u32> = self.nodes.iter().map(|n| n.id).collect();
            format!("there is no node {id} in this cluster (nodes: {ids:?})")
        })
    }

    pub fn network(&self) -> anyhow::Result<&str> {
        self.docker_network
            .as_deref()
            .context("this needs docker_network in the cluster description")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn local_presets_follow_the_readme_layout_for_any_size() {
        let three = ClusterSpec::resolve("local").unwrap();
        assert_eq!(three, ClusterSpec::local(3));
        assert_eq!(three.nodes[1].api, "127.0.0.1:8002");
        assert_eq!(three.nodes[1].raft_port, 7002);
        let seven = ClusterSpec::resolve("local:7").unwrap();
        assert_eq!(seven.nodes.len(), 7);
        assert_eq!(seven.node(7).unwrap().raft_port, 7007);
    }

    #[test]
    fn compose_presets_match_docker_compose_yml() {
        let five = ClusterSpec::resolve("compose").unwrap();
        assert_eq!(five.backend, Backend::Docker);
        assert_eq!(five.network().unwrap(), "quorum-net");
        let node3 = five.node(3).unwrap();
        assert_eq!(node3.container.as_deref(), Some("quorum-node3"));
        assert_eq!(node3.alias.as_deref(), Some("node3"));
        assert_eq!(node3.api, "127.0.0.1:18003");
        // The compose file must still say the same, or the preset is wrong.
        let compose = include_str!("../../../docker-compose.yml");
        for i in 1..=5 {
            assert!(compose.contains(&format!("container_name: quorum-node{i}")));
            assert!(compose.contains(&format!("\"{}:8000\"", 18000 + i)));
        }
        assert!(compose.contains("name: quorum-net"));
    }

    #[test]
    fn bad_preset_sizes_are_refused() {
        for bad in ["local:0", "local:x", "compose:51", "local:-1"] {
            assert!(ClusterSpec::resolve(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn a_cluster_file_describes_any_layout() {
        let spec = ClusterSpec::from_json(
            r#"{"backend":"docker","docker_network":"lab","nodes":[
                {"id":4,"api":"10.0.0.4:8000","raft_port":7000,"container":"db4","alias":"db4"},
                {"id":9,"api":"10.0.0.9:8000","raft_port":7000,"container":"db9"}]}"#,
        )
        .unwrap();
        assert_eq!(spec.nodes.len(), 2);
        assert_eq!(spec.node(9).unwrap().alias, None);
        assert!(spec.node(1).unwrap_err().to_string().contains("[4, 9]"));
    }

    #[test]
    fn broken_cluster_files_are_refused_with_a_reason() {
        let cases = [
            (r#"{"backend":"local","nodes":[]}"#, "no nodes"),
            (
                r#"{"backend":"local","nodes":[{"id":1,"api":"a:1","raft_port":1},{"id":1,"api":"a:2","raft_port":2}]}"#,
                "twice",
            ),
            (
                r#"{"backend":"docker","nodes":[{"id":1,"api":"a:1","raft_port":1}]}"#,
                "container",
            ),
            (
                r#"{"backend":"local","nodes":[{"id":1,"api":"nohost","raft_port":1}]}"#,
                "host:port",
            ),
            (r#"{"backend":"ssh","nodes":[]}"#, "valid"),
        ];
        for (json, expected) in cases {
            let error = format!("{:#}", ClusterSpec::from_json(json).unwrap_err());
            assert!(error.contains(expected), "{json}: {error}");
        }
    }

    #[test]
    fn a_missing_file_says_what_was_expected() {
        let error = format!(
            "{:#}",
            ClusterSpec::resolve("no-such-cluster.json").unwrap_err()
        );
        assert!(error.contains("neither a preset"), "{error}");
    }
}
