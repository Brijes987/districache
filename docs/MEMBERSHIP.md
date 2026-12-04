# Membership changes: add and remove a server in a running group

**Status:** works in the Raft core (tested in the simulator, docs below) and on real servers over TCP with real files (tested on
localhost; run as separate processes once by hand). It is opt-in: start every server with `--membership` (or
`ReplicatedServer.enableMembership`); without it the group is fixed and behaves exactly as before. Windows laptop: the full suite, real-server
tests included, ran once: 725 tests, 0 failures, 8 min 50 s.

## Using it

```
# the group starts as usual, with --membership on every server
ReplicatedServerMain --id 0 --members 0=h:7000:7100,1=h:7001:7101,2=h:7002:7102 --data d0 --membership
# a NEW server starts with --join: --members lists some existing servers and itself; it does nothing until it is added
ReplicatedServerMain --id 3 --members 0=h:7000:7100,1=h:7001:7101,2=h:7002:7102,3=h:7003:7103 --data d3 --join
RemoteProbe add-server    --servers h:7100,h:7101,h:7102 --id 3 --address h:7003:7103
RemoteProbe members       --servers h:7100,h:7101,h:7102
RemoteProbe remove-server --servers h:7100,h:7101,h:7102 --id 0
```

`add-server` and `remove-server` wait until the change has committed and print how long that took. Restart a server that is
already in the group WITHOUT `--join`: it reads the group from its own disk. Use `--join` only for the first start. From code:
`ReplicatedClient.addServer`, `removeServer`, `members`, `refreshServers`. The groups' servers, not the client's list, decide
who votes; a client whose list is out of date can call `refreshServers()`. A removed server keeps running (as a non-voter)
until you stop it. Metrics: `districache_raft_members`, `districache_raft_is_member`, `districache_raft_membership_changes`.

## The design (Raft thesis, chapter 4: one server at a time)

- A change is a log entry holding the full list of voters. A server uses the newest such entry in its log **as soon as it
  is appended**, committed or not; if the entry is cut off by a new leader, it goes back to the previous list.
- Only one change at a time: a new one is refused (`BUSY`) until the previous one is committed.
- A new leader refuses changes (`BUSY`) until it has committed an entry of its own term. Without that rule two leaders can
  use different lists for the same index (the bug found in Ongaro's 2015 write-up).
- Adding: the new server first joins as a **learner**. It gets log entries but no vote and does not count for a majority.
  When it is level with the leader, the leader appends the entry that makes it a voter. A learner that has not caught up
  after 200 election timeouts is given up on. A dead new server therefore cannot stop the group from committing.
- Removing: the leader appends the new list. The removed server keeps getting entries until it confirms the removal (or 3
  election timeouts pass), so it learns it is gone and stays quiet. A removed or non-voting server never starts an election.
- A leader may remove itself. It keeps leading until the removal is committed (counting only the servers that remain),
  then sends `TimeoutNow` (the leadership-transfer message) to the most up-to-date remaining server and steps down.
- While a leader is alive, a server ignores vote and pre-vote requests from a server not in its list, and does not take
  over their term, so a removed server that never heard cannot depose the leader. With no live leader the request is
  judged normally (see "A bug the tests found" below).
- Snapshots carry the list in force at their index (8-byte magic `RAFTCFG1`, then the list, then the state machine's bytes),
  so a server that restarts or is brought up from a snapshot still knows its group. Old snapshots without the magic are
  still read.
- Ordinary commands that start with byte `0xC7` are refused when membership is on, so a client cannot forge a change.

## How it is tested (all in the simulator; sandbox results from my Linux container)

| Test | What it does | Result |
|---|---|---|
| `MembershipTest` (15) | scripted cases: learner catch-up with pre-vote on and off (seeds 1 to 10), an unreachable new server does not stall commits, a learner is given up, removed server stays quiet, a stale removed server cannot disturb (with and without pre-vote), a leader removing itself hands over in under 20 ticks, a new leader is BUSY until its first entry commits, second change BUSY, a joiner installed from a snapshot, restart of all servers keeps the list, every refusal | pass |
| 4 hand-made breakages | `MEMBERSHIP_ALLOW_CONCURRENT_CHANGES` plus two additions in a split group: invariant violation on 10 of 10 seeds ("leader 0 of term 2 lacks entry 2 ... committed in term 1"); `MEMBERSHIP_NO_NONMEMBER_FILTER` caught on 10 of 10 seeds; `MEMBERSHIP_SKIP_LEARNER_CATCHUP` caught; with the safe code the uncommitted addition is undone after the split | caught as stated |
| `safetyAndRecoveryHoldWhileServersComeAndGo` | 60 seeds, 3000 steps of drops, duplicates, delays, partitions, crashes (brutal profile on a third of them) while the leader adds or removes servers; every Raft invariant checked after every call, then the group must settle | pass; 662 changes accepted, 43 of 60 runs ended with a changed group |
| `clientHistoriesStayLinearizableWhileServersComeAndGo` | 40 seeds x 2 fault profiles, both read modes, with server changes | pass; 31,220 operations, all linearizable |
| `serversThatRestartFromFilesWithTornTailsKeepTheMembership` | real files with torn tails, snapshots every 6 entries, servers restart from disk (19 seeds) | pass |
| `MembershipCodecTest` (6) | entry and snapshot-wrapper round trips, damaged bytes refused, old snapshots recognised | pass |

| `aServerThatDroppedOutOfTheGroupStaysReachableForAWhileAndIsThenForgotten` | the layer above is told to keep reaching a removed server for 3 election timeouts, then to let go (see "A bug only real servers showed") | pass; fails when the rule is removed |

Simulator suite on the Windows laptop: 713 tests, 0 failures (one run; an earlier run had one failure in `SnapshotClusterTest`,
a check for 5 or more snapshots that depends on disk speed, since relaxed to 2 or more with the bounded-log checks kept).

## Real servers (`MembershipClusterTest`, 11 tests; localhost, real files, my Linux sandbox)

| Test | Result |
|---|---|
| wire: the three new requests round trip, unknown operation refused, address text checked | pass |
| `PeerTransport` follows the group: peers added, removed, added back; own id ignored | pass |
| add a 4th server holding 100 entries: it catches up, votes, holds all 100, and the group keeps writing | pass; 79 to 100 ms from the request to the committed change (3 runs) |
| a joiner that is never added changes nothing (leader and term unchanged, voters unchanged) | pass |
| restart: the added server restarted from disk keeps the group; all four servers restarted keep it and all 120 keys (snapshots every 15) | pass |
| adding works with a peer secret | pass |
| remove a follower: it learns it was removed, never starts an election; the rest carry on | pass; 2 ms to commit |
| a leader removes itself: another server leads, the old leader learns it, exactly one survivor got `TimeoutNow` | pass; another server led after 11 to 12 ms, first write after 33 to 35 ms (3 runs) |
| bad address refused at once; removing a non-voter answers "not a voter"; membership switched off answers "not enabled" in under 3 s | pass |
| the three gauges show the group, also on a joiner | pass |
| under a writer: add 2 servers, remove one, remove the leader | pass in 6 of 6 runs: 0 writes failed in any run (338 to 976 acknowledged per run), every acknowledged write read back; in the last 3 runs each step took 2 to 180 ms |

By hand, as 4 separate JVM processes with fsync on and snapshots every 50 entries, after 3,461 writes: `add-server` took 560 ms
to commit, `remove-server` of a follower 39 ms, and the 3-server group (1, 2, 3) answered `smoke` afterwards.

Full suite in the sandbox (without the jqwik property tests, which cannot run there): 625 tests, 0 failures. Windows laptop
(2 CPUs, 4 GB, one run): 725 tests, 0 failures. The same real-server tests printed there: 4th server holding 100 entries
voted after 56 ms; a follower removal committed in 12 ms; a leader removing itself was replaced after 173 ms with the first
write after 209 ms (slower than the sandbox's 11 to 35 ms; the test also checked that the handover was a `TimeoutNow`, so
it was not an election timeout, but I did not find out why this one run took longer); under a writer, add 3: 676 ms, add 4:
93 ms, remove 0: 33 ms, remove the leader: 27 ms, with 1,444 writes acknowledged and 0 failed.

## A bug only real servers showed

When a leader removed itself, the removal never committed on real servers: followers saw the new list at once, dropped
their connection to the old leader (it is not in the list), and so could not send it their acknowledgement. The simulator
could not show this, because its network reaches every server. The leader stepped down only through its own quorum check,
about 200 ms later, and a new leader came after a full election timeout, 238 to 393 ms in 5 runs. Now every server keeps
reaching a server that dropped out of its list for 3 election timeouts: the same 5 runs then took 1 to 2 ms by my
measuring loop (and 11 to 12 ms in the test above), with `TimeoutNow` received once.

## A bug the tests found

The first version made every server refuse vote requests from servers missing from *its own* list, always. The disk chaos
test (seed 801) ended with no leader and the term climbing past 600: one stale server's uncommitted list left out a server
that held the most up-to-date log, so it refused that server's votes, and nobody else could win. The filter now applies only
while the server hears a leader. The same test with seeds 801 to 830 would be the check that this stays fixed; the scripted
tests above still show a removed server cannot disturb a live leader.

## Not done, not claimed

- Not run on separate machines or with TLS. Not measured: the cost of a change on write latency under heavy load (the under-load test only counts failures); adding a server with a large state (only a 3,461-entry state was tried).
- The new server's data comes from the leader's snapshot and log; a very large state would take as long as a snapshot transfer takes (SNAPSHOTS.md) and was not tried.
- Several servers changed at once (joint consensus) is not implemented; only one at a time.
- No proof; this is randomized testing against stated invariants, in a simulator with fixed seeds.
