# Upgrading

A cluster is upgraded one node at a time while it goes on serving requests. Until the end of the upgrade every node can go
back to the build it had.

## In short

1. Take a [backup](backup.md).
2. Optional: set `QUORUM_MAX_CLUSTER_VERSION` on at least one node, to the version the cluster has now
   (`cluster_version` in `/health`; `0` when coming from a build that does not show one). The upgrade then stays
   reversible until you remove the setting.
3. For each node, the leader last: stop it (SIGTERM), start the new build on the same directory, and wait until its
   `last_applied` in `/health` is close to that of the others. Never have two nodes of three down at once.
4. Once every node runs the new build, and nobody holds it back, the leader raises the cluster version by itself, usually
   within a second. `cluster_version` and `supported_cluster_version` are then the same on every node.

If you set `QUORUM_MAX_CLUSTER_VERSION`, remove it when you are satisfied and restart those nodes, one at a time.

## The cluster version

Nodes of different builds read each other's log entries, snapshots and messages. So a new build must not write anything the
old one cannot read, for as long as an old one is there. The **cluster version** is what the nodes have agreed on: a number
that is part of the replicated data, like a key.

- Whenever a node connects to another, it says which version its build supports, and the highest it agrees to.
- The leader raises the version, through the log, once **every** member and every node being added supports the next one,
  agrees to it, and is answering. A node that is down holds it back: it may come back with its old build.
- It never goes down.

| Cluster version | Builds | What it allows |
|---|---|---|
| 0 | up to Phase 60 | everything those builds have in common |
| 1 | from Phase 61, and every release from 1.0.0 | the cluster version itself, kept in snapshots (format 6) and data files (format 2) |

## Which builds work together

- **Any two builds whose supported versions both cover the cluster version** may run in one cluster. A newer build supports
  all versions before its own.
- Tried, with every release: the release before it and the new one side by side, under load, with nodes killed in between,
  with the data in memory and on the disk (`scripts/upgrade_drill.py`, also in CI).
- **Data on disk** is read by every newer build. The formats have not changed since Phase 59 but for the cluster version, and
  a test compares every byte written with recorded ones.
- **Coming from a build before Phase 60**, go to the Phase 60 build first. Those builds do not agree on a version: features
  that came with a later one must not be used until every node has it.
- Clients: the HTTP API only gains fields and paths. An older client library works with a newer cluster.

## Going back

| | |
|---|---|
| Before the cluster version is raised | Any node, at any time: stop it and start the old build on the same directory. |
| After | Not possible. An old build stops with an error (below) and leaves the data as it is; start the new build again. To really go back, [restore](backup.md) the backup from before the upgrade with the old build. What was written since is not in it. |

A backup taken after the version was raised needs a build that supports that version.

## What you may see

| Message | Meaning |
|---|---|
| `a node said which cluster versions it knows` (log) | What a node announced when it connected. `supports=0`: a build up to Phase 60. |
| `every node supports a higher cluster version: raising it` (log of the leader) | The upgrade is complete. |
| `cluster_version` stays below `supported_cluster_version` | A member is down, has the old build, or has `QUORUM_MAX_CLUSTER_VERSION` set. `peers[].allows_cluster_version` in the leader's `/health` says which: the low one, or `null` for one that has not connected yet. |
| `the cluster has moved on to a version this build does not support`, or on Phase 60 `cannot read a committed command`, or a snapshot or data file of an unknown version | An old build on a node of an upgraded cluster. Start the newer one. |
| `409`, `the new node runs an older version of Quorum, which this cluster has left behind` | The node that was to be added has an old build. |

`quorum_cluster_version` and `quorum_supported_cluster_version` in `/metrics` show the same; see
[observability.md](observability.md).
