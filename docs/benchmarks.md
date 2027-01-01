# Benchmarks

Throughput, latency percentiles and leader-failover time for a 3-node Quorum cluster, measured with the workspace's
load generator ([`crates/bench`](../crates/bench)). Every number below comes from one machine on one day: read them
as orders of magnitude and as a comparison between settings, not as a promise for other hardware.

## The machine

| | |
|---|---|
| CPU | Intel Core i7-7500U (laptop, 2 cores / 4 threads, 2.7 GHz) |
| Memory | 16 GB |
| OS | Windows 10 Pro |
| Disks | Samsung SSD 870 EVO (SATA) and a Seagate 500 GB 2.5" HDD |
| Build | `cargo build --release` |
| Background load | SQL Server, antivirus and other everyday software were running |

All three nodes run on this one machine over loopback, so the network costs almost nothing and the three nodes share
one disk and four hardware threads. On real separate servers each node has its own disk, which helps, and each round
trip crosses a network, which hurts.

## Method

- Cluster: 3 nodes, default settings (election timeout 1-2 s, group commit on, linearizable reads), started fresh for
  every run, data on the disk named in each table.
- Client: the SDK, through the bench tool, so leader discovery, redirects and retries are part of every number.
- 128-byte values, 1000 keys, 3 s warm-up (not counted), then 20 s measured (25 s for failover runs).
- A write counts when the SDK returns success: committed on a majority, fsynced, applied on the leader.
- Latency is per request, from the SDK call to its return. Percentiles use the nearest-rank method.
- Repeated runs varied by up to about 40% in throughput on this laptop (background load); the failover times were
  much more stable.

## Results: data on the SSD

| Workload | Clients | Throughput | p50 | p90 | p99 | p99.9 | max |
|---|---:|---:|---:|---:|---:|---:|---:|
| Writes | 1 | 340 /s | 2.81 ms | 3.42 ms | 5.00 ms | 14.75 ms | 29.66 ms |
| Writes | 16 | 990 /s | 11.89 ms | 28.22 ms | 69.09 ms | 105.71 ms | 123.38 ms |
| Writes | 64 | 2,757 /s | 20.04 ms | 34.32 ms | 86.47 ms | 128.41 ms | 135.41 ms |
| Linearizable reads | 16 | 12,292 /s | 1.03 ms | 1.76 ms | 5.37 ms | 34.48 ms | 110.21 ms |
| Mixed, 90% reads: reads | 16 | 2,313 /s | 5.03 ms | 10.81 ms | 22.44 ms | 57.51 ms | 110.15 ms |
| Mixed, 90% reads: writes | 16 | 261 /s | 7.53 ms | 13.73 ms | 30.40 ms | 51.91 ms | 107.85 ms |

No request failed in any of these runs.

- **Group commit is what makes concurrency pay.** One client waits for one fsync per write (about 3 ms here); 64
  clients share each fsync, so throughput grows about 8 times while the median latency grows about 7 times.
- **Linearizable reads cost no disk write**, only a heartbeat round to prove leadership, so they run about 12 times
  faster than writes at the same concurrency.
- **Mixing reads with writes slows reads down**: reads wait behind the event loop's write batches and fsyncs.

## Results: data on the HDD

| Workload | Clients | Throughput | p50 | p90 | p99 | max |
|---|---:|---:|---:|---:|---:|---:|
| Writes | 1 | 2.9 /s | 309 ms | 555 ms | 811 ms | 811 ms |
| Writes | 16 | 16.6 /s | 828 ms | 1,424 ms | 2,624 ms | 2,626 ms |
| Writes | 64 | 84.1 /s | 743 ms | 1,085 ms | 1,268 ms | 1,437 ms |

Every write is fsynced by a majority before it is acknowledged, and here three nodes fsync to one busy spinning disk:
each fsync costs a seek or more, and the three nodes' syncs queue behind each other. The same cluster is **30 to 120 times
slower** than on the SSD (120 times with one client, 33 times with 64). Group commit still multiplies throughput by about 30 from 1 to 64 clients. This is the
cost of durability, not of the algorithm, and the reason the project's notes warn that the election timeout must stay
well above the slowest fsync.

## Results: leader failover

A 25 s write run with 16 clients; 10 s in, the bench tool finds the leader and kills it with
`chaos kill --node {id}` (a hard process kill). Times are measured from the moment the kill command returned.

| Run | Client session | Writes resume after | Longest stall | Writes with an unknown outcome |
|---|---|---:|---:|---:|
| 1 | no | 1.78 s | 1.78 s | 16 |
| 2 | no | 2.04 s | 2.04 s | 16 |
| 3 | no | 2.25 s | 2.25 s | 16 |
| 4 | yes | 2.29 s | 2.29 s | **0** |

- **Writes resume about 2 s after the leader dies**: the followers wait out a randomised election timeout (1-2 s by
  default) before campaigning, then the SDK finds the new leader on its next try. A shorter
  `QUORUM_ELECTION_TIMEOUT_MS` shortens this, as long as it stays well above the slowest fsync.
- **Without a session, every write in flight when the leader died reports "outcome unknown"** (16 = the number of
  clients): the SDK cannot know whether the dead leader had committed them, and does not resend them.
- **With a client session none do**: the SDK resends them to the new leader with the same session number, and the
  cluster applies each exactly once.
- No request failed as "unavailable" or with any other error: the SDK's retries carried every other request across
  the election. (The benchmark does not read its data back; that writes survive a leader crash is what
  `cluster_integration_test` and the linearizability-checked simulation show.)

## Results: a leader that is stopped

The 5-node Compose cluster with peer mutual TLS, 8 clients writing as fast as they can and following `leader_hint`.
4 s in, the leader is stopped with `docker stop` (SIGTERM). Phase 46's build (`0919e95`) against Phase 47's, 4 runs each.
The pause is from the last write acknowledged by the old leader to the first acknowledged by the new one.

| Build | No write acknowledged for | Writes left unknown or unanswered | Acknowledged writes missing |
|---|---:|---:|---:|
| Before (the followers wait out an election timeout) | 1.77, 2.57, 2.02, 1.98 s | 8, 8, 8, 8 | 0 |
| After (the leader hands over) | 0.57, 0.32, 0.82, 0.22 s | **0** | 0 |

- The handover itself took 0.25-0.46 s, and 1.6 s once when the machine was busy. Every write the stopping leader
  received was either applied or answered "not the leader" with the new leader's id, so the client simply sent it there.
- Before, each run's 8 writes in flight were cut off: `503` with `outcome_unknown: true`, or no answer at all.
- This machine was busy during these runs (a plain `docker stop` took 1.5-4 s, against about 1 s in Phase 46), so the
  absolute numbers are high for both builds; the difference between them is the election timeout that is no longer waited.

## Results: writes during a snapshot

What a client sees while the nodes take a snapshot of a large state, and while a new node is sent one. Before: the
build in which all snapshot work ran inside the event loop. After: the one that does it on a separate thread and
streams it. Three nodes, 1600 values of 64 KiB (about 100 MB), data on the SSD, one client writing small values one
after the other over plain HTTP; three runs of each build, in alternation.

| | Before | After |
|---|---:|---:|
| Slowest write while all three nodes take a snapshot | 2.7 s, 3.2 s, 6.1 s | **71 ms, 75 ms, 172 ms** |
| Runs in which the leader was replaced meanwhile | 2 of 3 | **0 of 3** |
| Slowest write while a fourth node is sent the snapshot and installs it | 292-461 ms | **35-48 ms** |
| From adding that node to it having the snapshot | 2.4-4.3 s | 2.1-2.5 s |

The 6.1 s run was made while the machine was busy with something else. The time to install hardly changes: on
loopback there are hardly any round trips to wait for, so streaming should matter more on a real network (not measured).

## Results: a follower that falls behind

One follower stopped while 1600 values of 64 KiB (about 105 MB) are written, with snapshots off so that everything
stays in the log, then started again. Before: the build in which every message carried everything the follower
was missing. After: messages of about 1 MiB, at most 4 unconfirmed per follower. One run of each.

| | Before | After |
|---|---:|---:|
| Leader memory while the follower is down | **12,004 MB** | 221 MB |
| Time to write the 105 MB | 66 s | 10 s |
| The follower once restarted | 179 of 1,619 entries after 2 minutes, then stopped waiting | **all of them in 2.6 s** |

Before, every write sent the stopped follower all it was missing once more, and those copies filled its queue on the
leader; the machine was paging. Once restarted, the follower was missing more than one message may hold (64 MiB), so
the message never arrived.

## Results: five machines in three data centres

Five AWS machines in Stockholm (c7i-flex.large: 2 vCPU, 4 GB, gp3 disk; Ubuntu 24.04), two each in two availability zones
and one in the third, and a sixth in that third zone that sends the load. HTTPS, API tokens and mutual TLS on, default
timing. December 2026, two runs of 20 s per line.

| Between the machines | |
|---|---|
| Ping, same zone | 0.23 to 0.41 ms |
| Ping, different zones | 1.14 to 1.70 ms |
| One 4 KB write to the disk | 2.9 to 3.1 ms |

| Workload, 128 B values | Clients | Throughput | p50 | p99 | max |
|---|---:|---:|---:|---:|---:|
| Writes | 1 | 110 to 128 /s | 7.8 to 9.1 ms | 8.7 to 9.9 ms | 12 ms |
| Writes | 16 | 1,328 to 1,443 /s | 10.7 to 11.9 ms | 14.8 to 15.6 ms | 22 ms |
| Writes | 64 | 5,017 to 5,489 /s | 11.3 to 12.4 ms | 15.8 to 16.4 ms | 24 ms |
| Writes | 256 | 15,988 to 16,967 /s | 14.5 to 15.5 ms | 22.7 to 23.9 ms | 32 ms |
| Linearizable reads | 1 | 326 to 724 /s | 1.4 to 3.1 ms | 2.0 to 3.6 ms | 5 ms |
| Linearizable reads | 16 | 4,527 to 7,585 /s | 2.1 to 3.5 ms | 2.8 to 4.1 ms | 6 ms |
| Linearizable reads | 64 | 17,718 to 29,614 /s | 2.1 to 3.6 ms | 3.1 to 4.6 ms | 8 ms |
| Linearizable reads, any node | 64 | 11,770 to 12,214 /s | 5.6 to 5.8 ms | 8.1 to 8.2 ms | 48 ms |
| Mixed, 90% reads: reads | 64 | 4,374 to 4,778 /s | 12.5 to 13.0 ms | 18.6 to 21.0 ms | 26 ms |
| Mixed, 90% reads: writes | 64 | 488 to 534 /s | 10.2 to 11.2 ms | 15.4 to 16.3 ms | 20 ms |

No request failed. The faster reads are from the run in which the leader was in the load generator's own zone. Reading
from any node was slower here, not faster: every such read still asks the leader, one zone away.

Then the machines were broken while eight clients wrote about 160 new keys a second. A power loss is an instant reset:
nothing is written out or closed. Afterwards **every one of the 102,685 acknowledged writes of the two runs was on every
node**, read back from each node itself.

| What happened | No write acknowledged for | Back and caught up |
|---|---:|---:|
| The leader's machine loses power (10 times) | 2.1 to 2.3 s | 9 to 15 s, including the restart of the machine |
| The leader's data centre loses power (3 times) | 2.2 s | 0.3 to 0.5 s after the nodes start |
| Another data centre loses power (3 times) | 0.05 s | 0.6 to 0.8 s after the nodes start |
| The leader is cut off the network | 2.2 to 2.3 s | see below |
| A follower is cut off | 0.05 s | see below |
| Rolling restart, leader last (2 times) | 0.11 to 0.12 s | |

The clients of this test wait 2 s for an answer, so 2 s is also the least they can measure when a machine vanishes. A leader
that was cut off neither took a write nor answered a read, and its return caused no election.

The first run showed two delays that do not occur on one computer. Both were fixed, and the versions before and after
compared on the same machines:

| | Before | After |
|---|---:|---:|
| Client library: no write after the leader's machine loses power (5 times each) | 7.0 to 10.0 s | **2.0 to 2.2 s** |
| Leader caught up after a cut of 60 s | 37.9 s | **0.3 s** |
| Follower caught up after a cut of 60 s | 40.0 s | **1.1 s** |

- The client waited out its whole timeout on a machine that was gone, then tried it again.
- The nodes kept using their old connections, on which the system resends at ever longer intervals.

`python scripts/aws_machines.py up`, `run`, `results`, `down` repeats all this on your own AWS account. It costs about
$0.60 an hour, and the machines delete themselves after `--hours`. Traffic between data centres costs extra; the nodes
sent a few gigabytes per run.

## Results: 48 hours under faults

The same kind of cluster (five c7i-flex.large in three data centres, HTTPS, tokens, mutual TLS, three nodes with their
data on the disk and two with it in memory) from 30 December 2026 to 1 January 2027. 16 writers in client sessions wrote
about 100 values of 500 bytes a second to 100,000 keys, 8 readers compared every answer with what had been written, 4 more
clients moved amounts between 20 accounts in transactions, and one wrote keys that expire. Every 2 to 7 minutes something
was broken. Once an hour every key was read from every node, and every three hours a backup was taken and checked.

**Nothing was lost or wrong**: 16,828,364 writes, 24 million compared reads, 1.2 million transactions, 49 full checks of
all five nodes, 16 backups.

| Fault | Times | No write acknowledged for: median, longest | Caught up after, at most |
|---|---:|---:|---:|
| A machine loses power | 90 | 0.2 s, 4.6 s | 0.1 s |
| A process is killed | 91 | 0.2 s, 2.0 s | 0.2 s |
| A node is restarted | 45 | 0.2 s, 0.7 s | 0.3 s |
| A node is cut off for a minute | 80 | 4.1 s, 4.3 s | 1.4 s |
| A whole data centre is cut off | 42 | 0.2 s, 4.3 s | 1.6 s |
| A node is frozen for 20 s | 48 | 4.1 s, 4.3 s | 0.4 s |
| A node's network is slow and loses packets | 36 | 0.2 s, 0.2 s | 0.1 s |
| Three of the five lose power | 20 | 41.5 s, 43.2 s | 2.0 s |

"Caught up" counts from the moment the node is back. Losing three of five nodes must stop the writes: they were off for
about 32 s of those 41 s.

| | Hours 4 to 10 | Hours 42 to 48 |
|---|---:|---:|
| Writes, 64 clients | 5,037 /s | 5,049 /s |
| Linearizable reads, 64 clients | 12,746 /s | 12,747 /s |
| Write p50, p99 at the steady load | 11.1, 15.1 ms | 11.2, 14.8 ms |
| Read p50, p99 at the steady load | 5.0, 17.8 ms | 5.0, 17.9 ms |
| Data directory, per node | 55 to 116 MB | 56 to 116 MB |
| Memory of the two nodes never restarted | 104, 140 MB | 125, 141 MB |
| Open files of the two nodes never restarted | 48, 48 | **66, 77** |

- The last line was a leak, and it is fixed. At the end the two nodes held 37 and 41 connections of a client that had
  exited. A client whose network fails while it closes a connection cannot tell the node, and the node waited for ever.
  The fix was made after the 48 hours and tried on the same machines; the long run was not repeated with it.
- A leader that had just been elected while other nodes were away used up to 507 MB for a short time, for messages that
  waited for them. It did not grow over the two days.

A client with 10 open connections to each of two nodes was cut off and killed:

| Connections still held | At once | After 2 min 20 s | After 2 min 45 s | After 4 min |
|---|---:|---:|---:|---:|
| The build of the 48 hours | 47 | 47 | 47 | 47 |
| With the fix | 10 | 4 | **0** | 0 |

The 47 include the 37 left over from the long run. A client that was there but silent for 260 s kept its connections.

`python scripts/aws_machines.py up --hours 51`, then `run --endure 48`, repeats it; `run --rehearse` shows every fault once
in about 15 minutes. The machines cost about $0.60 an hour, and the nodes sent over 100 GB, part of it between data
centres, which costs extra.

## Results: trimming the log

A node that trims its log rewrites the file: everything that is kept, 1000 entries by default. Before, it did so on the
event loop and did nothing else meanwhile. After, another thread writes the new file. 16 clients writing 64 KB values, a
snapshot every 1500 entries, SSD, four runs of 40 s each, taken in turn, with one more client reading from the leader all
the time.

| | Before | After |
|---|---:|---:|
| Longest read | 3.0 to 3.1 s | **0.6 to 1.0 s** |
| Longest write | 2.7 to 3.0 s | **0.5 to 1.0 s** |
| Read p99 | 1.8 to 2.5 s | **0.4 to 0.7 s** |
| Writes with an unknown outcome, all runs | 95 | **0** |
| Writes | 164 to 234 /s | 184 to 245 /s |

- A freeze of 3 s is longer than the default election timeout of 1 to 2 s, so a leader could lose its leadership over it.
  These runs used 3 to 6 s to keep the leader in place.
- What remains is probably the ordinary log writes waiting for a disk on which three nodes write snapshots and logs at
  once; this was not measured separately.
- "Before" is a build from shortly before Phase 51 was finished; the trimming code did not change between that and Phase 52.

The same on Linux, with five nodes on one GitHub-hosted machine, the default election timeout of 1 to 2 s, and one small
read after another to every node, answered at once by its event loop (a follower only names the leader). Four runs of 40 s of each version, in turn:

| | Before | After |
|---|---:|---:|
| Longest read | 2.1 to 2.3 s | **0.5 to 0.6 s** |
| Longest write | 2.1 to 2.4 s | **0.3 to 0.4 s** |
| Reads over 1 s, all runs | 163 of 23 244 | **0** of 24 430 |
| Reads over 300 ms | 221 | **74** |
| Reads over 100 ms | **617** | 1864 |
| Read p99 | 227 to 314 ms | 207 to 224 ms |
| Elections during the load | 3 | **0** |
| Writes with an unknown outcome | 20 | **0** |
| Writes | 292 /s | 294 /s |

- Short waits, of 100 to 300 ms, became more common: probably because the new file is now written while the node goes on
  using the same disk, instead of while it stands still. This was not examined further.

To compare any two versions on five nodes, run [`scripts/measure_freezes.py`](../scripts/measure_freezes.py) or start the
workflow **Measure freezes** on GitHub (Actions > Measure freezes > Run workflow). It writes a table to the run's summary.

## Results: reads that share heartbeat rounds

Phase 50, where every batch of reads began a heartbeat round of its own, against Phase 51, where reads that arrive during a
round share the next. 64 clients, 128-byte values, SSD, two runs of each, taken in turn. "Limited" means each node is held
to half a CPU core.

| Reads only | Phase 50 | Phase 51 |
|---|---:|---:|
| Limited, leader answers | 5,779 /s, 5,421 /s | **6,547 /s, 6,997 /s** |
| Limited, all nodes answer | 8,152 /s, 6,970 /s | **9,372 /s, 9,978 /s** |
| No limit, leader answers | 18,984 /s, 10,615 /s | **21,091 /s, 12,345 /s** |
| No limit, all nodes answer | 13,194 /s, 7,647 /s | **13,720 /s, 12,479 /s** |

90% reads and 10% writes, no limit, leader answers, median of six runs of each:

| | Phase 50 | Phase 51 |
|---|---:|---:|
| Reads | 4,482 /s | 4,408 /s |
| Read p50 | 11.7 ms | 12.3 ms |
| Write p50 | 12.3 ms | **9.9 ms** |

- The spread between runs of the same build is wide (other programs were running), but Phase 51 was ahead in all eight
  read-only pairs. With writes in the mix reads are about even, and writes are faster.
- One client alone sees no difference: it never has two reads to share a round.

## Results: reads spread over all nodes

`QUORUM_FOLLOWER_READS=true` on the nodes and `--read-from-any-node` on the bench tool, against the default, where the
leader answers every read. 64 clients, 128-byte values, SSD, two runs of each, taken in turn.

**Each node limited to half a CPU core** (a Windows job object), standing in for three small servers:

| Workload | Leader only | All nodes |
|---|---:|---:|
| Reads only | 5,478 /s, 4,670 /s | **7,068 /s, 7,139 /s** |
| Reads only, p99 | 371 ms, 397 ms | **126 ms, 233 ms** |
| 90% reads: reads | **3,411 /s, 3,505 /s** | 2,908 /s, 2,916 /s |
| 90% reads: read p50 | **13.0 ms, 12.2 ms** | 18.6 ms, 17.7 ms |

**No limit**, so three nodes and the load generator compete for the same four hardware threads:

| Workload | Leader only | All nodes |
|---|---:|---:|
| Reads only | **14,538 /s, 13,728 /s** | 11,573 /s, 12,767 /s |
| Reads only, leader's CPU time | 27.1 s, 24.4 s | **17.2 s, 17.3 s** |
| 90% reads: reads | **4,657 /s, 4,323 /s** | 2,696 /s, 2,447 /s |

- **It pays when the leader is the bottleneck and there are few writes.** The gain stays well below three times, because every
  question from a follower costs the leader a heartbeat round to all nodes.
- **With writes in the mix it costs.** A follower read makes a trip to the leader first, and then waits behind the log entries
  its own node is still flushing to disk.
- Measured with Phase 50; the section above has the newer read-only numbers.
- Not measured on separate machines.

## Results: a member on a slow link

Three nodes, one of them reached through a proxy that lets 0.5 MB/s through. 5000 values of 64 KiB (312 MB) over 100 keys
from 4 writers, a snapshot every 200 entries, `QUORUM_MAX_APPEND_BYTES=131072`, `QUORUM_ELECTION_TIMEOUT_MS=10000`. Release
builds, Phase 48 against Phase 49, two runs of each, taken in turn.

| | Before | After |
|---|---:|---:|
| Time for all the writes | 816 s, 966 s | **32 s, 33 s** |
| Writes per second | 6.1, 5.2 | **156, 152** |
| Slow member caught up, after the last write | 29 s, 31 s | **20 s, 20 s** |
| Snapshots sent to the slow member | 0, 0 | 3, 3 |
| Leader's log on disk, peak | 20 MB, 21 MB | 153 MB, 156 MB |
| Leader memory, peak | 102 MB, 103 MB | 209 MB, 194 MB |

- Before, the slow member decided how far the log could be trimmed, and each of its answers allowed a few entries more. The
  leader rewrote its whole log file for each, on the thread that also handles writes, so the cluster ran at the slow
  member's speed. Now it waits until at least half as many entries can go as stay.
- That also kept the log small before: nothing could be written fast enough to fill it. The larger log and memory now are
  the price of full speed: the 64 MiB limit, plus what is written while one snapshot is on its way.
- With the default 1 s election timeout and 1 MiB messages the slow member, which then waits more than a second for a
  heartbeat behind a message, took over leadership in three of four runs, on both builds.

## Results: a snapshot sent through files

One of three nodes stopped while 5000 values of 60 KB are written (a 229 MB snapshot), then started again and sent the
snapshot. Release builds on this machine, Phase 47 against Phase 48. Memory is private bytes, sampled every 50 ms.

| | Before | After |
|---|---:|---:|
| Leader memory during the transfer | +231 MB | **+3 MB** |
| Returning node, peak | 490 MB | **350 MB** (the state alone) |
| Returning node killed with part of the snapshot stored, then restarted | starts from 0 | **carries on** from 98.6 and 125.8 MB of 240 MB |

- Before, the leader read the whole file into memory to send it, and the follower collected every chunk in memory before
  decoding it. Now the leader reads each chunk from the open file and the follower writes each to a file as it arrives.
- The transfer itself took 2-3 s over loopback; most of the 6.7-7.8 s until the node caught up is decoding and
  installing the state, which is unchanged. Resuming saves the transfer, so it matters most over a slow network.

## Results: a member that stays down

One of three nodes stopped while 6400 values of 64 KiB (about 419 MB) are written over 100 keys, with a snapshot every
200 entries, then started again. Without a limit (`QUORUM_MAX_LAG_BYTES=0`, as before) the leader keeps every entry the
stopped node is missing. With the default of 64 MiB it stops waiting once the node has been silent for 10 s and holds
back more than that. Release build, two runs of each, taken in turn.

| | No limit | 64 MiB (default) |
|---|---:|---:|
| Leader's log on disk after the writes | 420 MB, 420 MB | **15 MB, 15 MB** |
| Entries in the leader's log | 6,408, 6,400 | **223, 228** |
| Leader memory, peak while writing | 387 MB, 299 MB | **57 MB, 83 MB** |
| Time to write the 419 MB | 56 s, 51 s | 49 s, 35 s |
| The node caught up, once restarted | 7.2 s, 5.7 s | 3.2 s, 1.0 s |

The log on disk and the memory are the point: without a limit both grow for as long as the node stays down. The times
come from a laptop that was doing other work, and vary too much between runs to say more than "not slower". Catching up
is quicker here because the 100 keys fit in a snapshot of about 6.5 MB; with much more data than writes missed, sending
the snapshot would be the slower way, which is why the limit is not small.

## Results: more data than memory

[`scripts/more_than_memory.py`](../scripts/more_than_memory.py) fills three nodes that keep their data on the disk
(`QUORUM_DATA=disk`, a cache of 64 MB) with 3000 MB. Each node may use 1000 MB of memory, the file cache of the system
included. All three share one AWS machine (`m7i-flex.large`: 2 vCPUs, 8 GB) and its one gp3 disk. 8 clients write
transactions of 100 keys with 4 KB values, in no particular order, while one node after another is killed and started
again. One run, on 29 December 2026:

| | |
|---|---:|
| 732,421 keys written | in 1911 s, 1.6 MB/s |
| Nodes killed meanwhile | 28 |
| Acknowledged writes lost | **0** |
| A killed node answers again after | at most **5.7 s** |
| Slowest transaction of 100 keys | **98.7 s** |
| Most memory of a node | 477 to 647 MB |
| Data file of a node | about 6500 MB |
| 20,000 random reads from each node | median 2.7 ms, p99 6.0 to 6.3 ms |
| A new node in place of a lost one, during writes | complete after 805 s |
| Slowest write of 10 keys during that | 0.4 s |
| Backup of 3288 MB | 439 s |
| Restore on all three nodes | 1028 s |

- **Loading is slow here, and some writes wait very long.** Three nodes each write everything to the log and to the data
  file, on one disk, and with one node down both others must keep up. A node takes no more writes while too much is
  waiting for its disk. That this explains the 98.7 s is likely, but was not measured separately; an earlier run of the
  same size had 101 s. With a disk for each node it should be better, which was not measured either.
- **The data file is about twice as large as the data.** Plan the disk for that, for the log, and for one more copy while a
  snapshot is sent or a backup is taken.
- **The writes during the replacement were limited** to one client with a pause of 0.1 s between writes: 62,730 keys in all.

## Results: the Docker Compose cluster

The 5-node cluster from [`docker-compose.yml`](../docker-compose.yml) (release image, one named volume per node), on the
same laptop under Docker Desktop (WSL2 VM with 4 CPUs and 6 GB; its virtual disk sits on the SSD). The bench tool ran on
Windows, so every request crossed Docker Desktop's port forwarding.

| Workload | Clients | Throughput | p50 | p90 | p99 | max |
|---|---:|---:|---:|---:|---:|---:|
| Writes | 1 | 2.8 /s | 253 ms | 680 ms | 1,880 ms | 1,880 ms |
| Writes | 16 | 42.2 /s | 336 ms | 680 ms | 853 ms | 1,073 ms |
| Writes | 64 | 129 /s | 424 ms | 823 ms | 1,449 ms | 1,515 ms |
| Linearizable reads | 16 | 182 /s | 66 ms | 163 ms | 364 ms | 482 ms |

These are about **100 times slower** than the same software run natively, and the two causes were measured, not
guessed:

- **Disk.** A 4 KB write with `fsync` inside a container took **38-118 ms** (`dd oflag=dsync` on the node's volume),
  against about 3 ms natively on the same SSD: each flush crosses the VM's virtual disk and the host file system. A
  write waits for the leader's flush and a majority's, so one client gets a few writes a second. Group commit still
  multiplies throughput by about 45 from 1 to 64 clients.
- **Port forwarding.** A bare `GET /health`, which does no Raft work at all, took **30-320 ms** from Windows to a
  container, against well under a millisecond natively. That is most of a read's 66 ms median.

So these numbers describe Docker Desktop on a laptop, not Quorum: on Linux, where containers use the host's disk and
network directly, Docker adds little.

**Failover** (16 writing clients, `--kill-cmd "docker kill quorum-node{id}"`, the leader killed about 10 s in):

| Run | Client session | Writes resume after | Writes with an unknown outcome |
|---|---|---:|---:|
| 1 | no | 3.18 s | 16 |
| 2 | no | 2.67 s | 16 |
| 3 | yes | 1.50 s | **0** |

The same pattern as natively: an election timeout of 1-2 s, then the SDK finds the new leader; without a session
every write in flight at the crash is left "unknown", with one none is. `docker kill` itself took about 4 s to return
on Docker Desktop, and the stall is timed from its return, so these stalls may be slightly understated.

### With peer mutual TLS

The same cluster with [`docker-compose.tls.yml`](../docker-compose.tls.yml) (certificates from `certgen`), measured
in alternation with the plain cluster, two 20 s runs of each, on a quieter machine than the table above (so all of
these numbers are higher than it):

| Workload | Clients | Plain TCP | Mutual TLS |
|---|---:|---:|---:|
| Writes | 16 | 97-112 /s | 84-99 /s |
| Writes | 64 | 260-423 /s | 223-353 /s |
| Linearizable reads | 16 | 548-897 /s | 642-706 /s |

Two runs of the same setup differed by up to 40%, more than any gap between the two columns, so this measures no
reliable cost: TLS is at most about 20% slower for writes here. Peer TLS encrypts only the traffic between the nodes
(the clients' HTTP API stays plain HTTP in this overlay); a read adds one small heartbeat round between them and no
disk flush, and shows no difference beyond the noise.

## Reproducing

```bash
cargo build --release -p node -p bench -p chaos

# Start three nodes (docs/local-clusters.md, "Run a 3-node cluster locally"), then:
export QUORUM_NODES=1=127.0.0.1:8001,2=127.0.0.1:8002,3=127.0.0.1:8003
target/release/bench --workload write --concurrency 16 --duration 20s
target/release/bench --workload read --concurrency 16 --duration 20s
target/release/bench --workload mixed --read-percent 90 --concurrency 16
target/release/bench --concurrency 16 --duration 25s --kill-after 10s \
    --kill-cmd "target/release/chaos kill --node {id}"            # add --session to compare

# Against the Docker Compose cluster:
target/release/bench --nodes 1=127.0.0.1:18001,2=127.0.0.1:18002,3=127.0.0.1:18003,4=127.0.0.1:18004,5=127.0.0.1:18005 \
    --kill-after 10s --kill-cmd "docker kill quorum-node{id}"
```

Other options: `--value-size`, `--keys`, `--warmup`, `--seed`, `--token` / `QUORUM_TOKEN`, `--ca certs/ca.pem` for
HTTPS, and `--json` for machine-readable output.
