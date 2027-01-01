# Backup and restore

Replication protects against losing machines. It does not protect against losing all of them, or against a mistake: a
`DELETE` sent by accident is carried out on every node. For that you need backups, kept somewhere else.

A backup is one file with everything in the cluster: all keys and values, and the client sessions. It is taken while the
cluster is running, and **holds every write that was acknowledged before the backup was asked for**.

`quorum-node` is the program from the [download](https://github.com/MuaazTasawar/quorum/releases). Built from source it is
`target/release/node`.

## Taking a backup

`GET /admin/backup` on the leader (with API tokens on, it needs the `admin` role):

```bash
curl --fail --silent --show-error -o quorum.snap http://node1:8000/admin/backup
```

Always use `--fail`: a node that is not the leader answers `421` and names the leader, and without `--fail` that answer
would be saved as if it were the backup. For a scheduled job, try each node until one gives a backup, check the file, and
only then give it its final name:

```bash
#!/bin/sh
# Keeps the last 14 backups in /backups.
set -eu
for node in node1 node2 node3; do
  if curl --fail --silent -H "Authorization: Bearer $QUORUM_TOKEN" -o /backups/new.part "http://$node:8000/admin/backup"
  then
    quorum-node check-backup /backups/new.part
    mv /backups/new.part "/backups/quorum-$(date -u +%Y%m%dT%H%M%SZ).snap"
    ls -1t /backups/quorum-*.snap | tail -n +15 | xargs -r rm --
    exit 0
  fi
done
echo "no node gave a backup" >&2
exit 1
```

What to know:

- **The leader needs free disk space** for one more copy of the data. The file is written next to the node's own data and
  deleted when it has been sent. If it cannot be written the answer is `500` and the node carries on, but a disk that is
  full for the log as well stops the node, so keep more room than that.
- **One at a time.** While one is taken or downloaded, a second request gets `409`. A download that takes no data for
  60 seconds is ended.
- **A download that breaks off is noticed.** The response carries its length, so `curl` fails, and the file carries its
  own length and a checksum, so `check-backup` and `restore` refuse it.
- The first bytes come when the whole file has been written, so a proxy in between needs a long enough read timeout.
- **A backup holds all the data, unencrypted.** Keep it as safe as the nodes, and download it over HTTPS.
- `Quorum-Backup-Index` in the response is the position in the log the backup reaches.

`quorum-node check-backup FILE` reads all of a file the way a restore does and says what is in it: keys, sessions, position. It
ends with an error if anything is wrong. It needs little memory and no running node.

## Restoring

A restore starts a **new** cluster. To undo a mistake in a running one, restore a second cluster beside it and copy the
keys you need.

1. **Stop the old cluster**, every node of it. If the same machines are used, move the old data directories away (do not
   delete them until the new cluster works).
2. On **every** node of the new cluster, with the environment variables the node will run with, and with the **same**
   file:

   ```bash
   quorum-node restore quorum.snap
   ```

3. When all of them are done, start them as usual.

With Docker Compose, for each node:

```bash
docker compose run --rm -v "$PWD/quorum.snap:/quorum.snap:ro" node1 restore /quorum.snap
```

The new cluster may have other machines, addresses, node ids and another number of nodes than the old one: its members
come from `QUORUM_NODE_ID` and `QUORUM_PEERS`, not from the backup. A single node without `QUORUM_PEERS` works too; others can be added to
it afterwards with `POST /admin/members`.

`restore` refuses to touch a directory that already holds a node's data, or one a running node is using, and refuses a
file that is damaged in any way before it creates anything. If it is interrupted, run it again.

### Why every node

A node that starts empty takes part in elections like any other. If most nodes start empty, they elect one of themselves,
and the cluster comes up without the data. If *fewer than half* are forgotten, nothing is lost: they are sent the data by the
others (up to 1 GiB, the limit on snapshots between nodes).

### What about writes after the backup?

They are not in it. A client that was told a write is done, and then talks to the restored cluster, finds it undone. Two
things that could have gone wrong unseen are prevented:

- **Client sessions opened after the backup** are unknown to the new cluster, and stay so. Their clients get `410` and open a
  new one. Without precautions a new session could get the same number, and writes of the old one would be taken for
  repeats and dropped. That is why the log of a restored cluster starts about 10¹² entries further on, which shows as
  large numbers in `/health` and `/metrics`.
- **A node started by mistake with its old data**, next to restored ones, does not win an election with it, although it
  knows later writes. It is sent the restored state like any node that has fallen behind. This works as long as such nodes are
  fewer than half; with more, the old cluster is simply back.

## Rehearse it

A backup that has never been restored is a hope. [`scripts/backup_drill.py`](../scripts/backup_drill.py) does all of the above on one Linux
machine: it fills three nodes, takes a backup while writing to them, deletes them, restores, and checks every value on
every node. CI runs it on every push.
