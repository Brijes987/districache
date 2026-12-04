package com.distri.cache.raft;

import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;

/**
 * Adding and removing servers in a running group (single-server changes, Raft thesis chapter 4), in the deterministic
 * simulator. Each rule the code relies on has a test that fails when the rule is switched off.
 */
class MembershipTest {

    private static RaftConfig cfg(boolean preVote, RaftConfig.Fault... faults) {
        return RaftConfig.defaults().withMembership(true).withPreVote(preVote).withFaults(faults);
    }

    /** {@code capacity} slots, the first {@code initial} of them the members; 1-tick links; a leader is in place and settled. */
    private static SimCluster start(int capacity, int initial, long seed, RaftConfig config) {
        SimCluster cluster = new SimCluster(capacity, initial, seed, config, null, -1);
        cluster.minDelay = 1;
        cluster.maxDelay = 1;
        assertTrue(cluster.runUntil(() -> cluster.leader() != -1, 1_000), "no leader elected");
        cluster.run(30);
        return cluster;
    }

    private static void commit(SimCluster cluster, int leader, String command) {
        assertTrue(cluster.propose(leader, command).accepted(), "not accepted: " + command);
        long index = cluster.node(leader).lastLogIndex();
        assertTrue(cluster.runUntil(() -> cluster.node(leader).commitIndex() >= index, 300), "not committed: " + command);
    }

    private static boolean allSee(SimCluster cluster, Set<Integer> expected, Set<Integer> nodes) {
        for (int i : nodes) {
            if (!cluster.isUp(i) || !cluster.node(i).members().keySet().equals(expected)) {
                return false;
            }
        }
        return true;
    }

    private static List<String> applied(SimCluster cluster, int node) {
        List<String> out = new ArrayList<>();
        for (SimCluster.Applied a : cluster.applied(node)) {
            out.add(a.command());
        }
        return out;
    }

    // ---------------------------------------------------------------- adding a server

    @Test
    void aNewServerIsCaughtUpAsALearnerThenBecomesAVoterAndKeepsEverything() {
        for (long seed = 1; seed <= 10; seed++) {
            for (boolean preVote : new boolean[] {false, true}) {
                SimCluster cluster = start(4, 3, seed, cfg(preVote));
                int leader = cluster.leader();
                commit(cluster, leader, "a");
                commit(cluster, leader, "b");
                commit(cluster, leader, "c");
                cluster.startJoiner(3);
                assertFalse(cluster.node(3).isMember(), "a joiner votes for nobody");
                assertEquals(RaftNode.ChangeResult.STARTED, cluster.addServer(leader, 3));
                assertTrue(cluster.node(leader).learnerIds().contains(3), "first a learner");
                assertEquals(Set.of(0, 1, 2), cluster.node(leader).members().keySet(), "not a voter yet");
                assertTrue(cluster.runUntil(() -> allSee(cluster, Set.of(0, 1, 2, 3), Set.of(0, 1, 2, 3)), 300),
                        "seed " + seed + ": the group did not become 4 servers");
                int now = cluster.leader();
                commit(cluster, now, "d");
                cluster.run(30);
                assertTrue(applied(cluster, 3).containsAll(List.of("a", "b", "c", "d")), applied(cluster, 3).toString());
                assertTrue(cluster.node(3).isMember());
                assertTrue(cluster.node(now).learnerIds().isEmpty());
                cluster.deepCheck();
            }
        }
    }

    /**
     * A new server that cannot be reached must not make the group wait for it. With one old server down and the new one cut
     * off, a group that counted the new server at once (needing 3 of 4) cannot commit; a group that waits until it is
     * level still has 2 of 3.
     */
    private boolean learnerDoesNotStallTheGroup(long seed, RaftConfig config) {
        SimCluster cluster = start(4, 3, seed, config);
        int leader = cluster.leader();
        cluster.startJoiner(3);
        cluster.isolate(3);
        cluster.addServer(leader, 3);
        int crashed = (leader + 1) % 3;
        cluster.crash(crashed);
        cluster.run(40);
        // (with the breakage the leader hears from only 2 of 4 voters and steps down: nobody can take the write)
        int writer = cluster.leader();
        if (writer < 0 || !cluster.propose(writer, "x").accepted()) {
            return false;
        }
        long index = cluster.node(writer).lastLogIndex();
        return cluster.runUntil(() -> cluster.node(writer).commitIndex() >= index, 150);
    }

    @Test
    void anUnreachableNewServerDoesNotStopTheGroupFromCommitting() {
        for (long seed = 1; seed <= 10; seed++) {
            assertTrue(learnerDoesNotStallTheGroup(seed, cfg(true)), "seed " + seed);
        }
    }

    @Test
    void makingTheNewServerAVoterBeforeItIsLevelIsCaught() {
        for (long seed = 1; seed <= 10; seed++) {
            assertFalse(learnerDoesNotStallTheGroup(seed, cfg(true, RaftConfig.Fault.MEMBERSHIP_SKIP_LEARNER_CATCHUP)),
                    "seed " + seed + ": the group should have stalled");
        }
    }

    @Test
    void aLearnerThatNeverCatchesUpIsGivenUpOn() {
        SimCluster cluster = start(4, 3, 3, cfg(false));
        int leader = cluster.leader();
        assertEquals(RaftNode.ChangeResult.STARTED, cluster.addServer(leader, 3)); // slot 3 never started
        cluster.run(100);
        assertEquals(Set.of(3), cluster.node(leader).learnerIds());
        cluster.run(200 * cfg(false).electionTimeoutMaxTicks() + 200);
        assertTrue(cluster.node(cluster.leader()).learnerIds().isEmpty(), "dropped after a long time");
        assertEquals(Set.of(0, 1, 2), cluster.node(cluster.leader()).members().keySet());
    }

    // ---------------------------------------------------------------- removing a server

    @Test
    void aRemovedFollowerLearnsItAndStaysQuiet() {
        for (long seed = 1; seed <= 10; seed++) {
            SimCluster cluster = start(3, 3, seed, cfg(false));
            int leader = cluster.leader();
            int gone = (leader + 1) % 3;
            long term = cluster.node(leader).term();
            commit(cluster, leader, "a");
            assertEquals(RaftNode.ChangeResult.STARTED, cluster.removeServer(leader, gone));
            assertTrue(cluster.runUntil(() -> !cluster.node(gone).isMember()
                    && cluster.node(leader).members().size() == 2 && !cluster.node(leader).configChangePending(), 200),
                    "seed " + seed);
            cluster.run(800);
            assertEquals(term, cluster.node(leader).term(), "seed " + seed + ": nothing may disturb the leader");
            assertEquals(term, cluster.node(gone).term(), "the removed server must not campaign");
            assertNotEquals(RaftNode.Role.CANDIDATE, cluster.node(gone).role());
            commit(cluster, leader, "after");
            cluster.deepCheck();
        }
    }

    /**
     * The removed server was down and never heard of its removal. When it comes back it believes it is a voter and
     * campaigns with ever higher terms. The others must ignore it, or it deposes the leader again and again.
     */
    private boolean aStaleRemovedServerLeavesTheLeaderAlone(long seed, RaftConfig config) {
        SimCluster cluster = start(3, 3, seed, config);
        int leader = cluster.leader();
        int gone = (leader + 1) % 3;
        long term = cluster.node(leader).term();
        cluster.crash(gone);
        cluster.removeServer(leader, gone);
        assertTrue(cluster.runUntil(() -> cluster.node(leader).members().size() == 2
                && !cluster.node(leader).configChangePending(), 200));
        cluster.run(100);
        cluster.restart(gone);
        assertTrue(cluster.node(gone).isMember(), "it never saw the removal, so it still believes it votes");
        cluster.run(1_000);
        return cluster.node(leader).term() == term && cluster.node(leader).role() == RaftNode.Role.LEADER;
    }

    @Test
    void aRemovedServerThatNeverHeardOfItCannotDisturbTheGroup() {
        for (long seed = 1; seed <= 10; seed++) {
            assertTrue(aStaleRemovedServerLeavesTheLeaderAlone(seed, cfg(false)), "seed " + seed);
            assertTrue(aStaleRemovedServerLeavesTheLeaderAlone(seed, cfg(true)), "seed " + seed + " with pre-vote");
        }
    }

    @Test
    void answeringVoteRequestsFromStrangersIsCaught() {
        int disturbed = 0;
        for (long seed = 1; seed <= 10; seed++) {
            if (!aStaleRemovedServerLeavesTheLeaderAlone(seed, cfg(false, RaftConfig.Fault.MEMBERSHIP_NO_NONMEMBER_FILTER))) {
                disturbed++;
            }
        }
        assertEquals(10, disturbed, "with the breakage the stale server should depose the leader every time");
    }

    @Test
    void aLeaderThatRemovesItselfHandsOverAtOnceAndStaysOut() {
        for (long seed = 1; seed <= 10; seed++) {
            for (boolean preVote : new boolean[] {false, true}) {
                SimCluster cluster = start(3, 3, seed, cfg(preVote));
                int old = cluster.leader();
                commit(cluster, old, "a");
                long start = cluster.now;
                assertEquals(RaftNode.ChangeResult.STARTED, cluster.removeServer(old, old));
                assertTrue(cluster.runUntil(() -> cluster.leader() != -1 && cluster.leader() != old, 100),
                        "seed " + seed + ": no new leader");
                long took = cluster.now - start;
                assertTrue(took < 20, "seed " + seed + ": the handover took " + took + " ticks");
                int next = cluster.leader();
                assertFalse(cluster.node(old).isMember());
                assertEquals(RaftNode.Role.FOLLOWER, cluster.node(old).role());
                long term = cluster.node(next).term();
                cluster.run(800);
                assertEquals(term, cluster.node(next).term(), "the old leader must not campaign");
                assertEquals(Set.of(0, 1, 2).stream().filter(i -> i != old).collect(java.util.stream.Collectors.toSet()),
                        cluster.node(next).members().keySet());
                commit(cluster, next, "after");
                cluster.deepCheck();
            }
        }
    }

    /**
     * Found by the real-socket test, which the simulator cannot show (its network reaches everyone): a follower that learnt of
     * the removal at once stopped being able to send to the leader, so its reply never arrived, the removal never committed
     * and the leader only gave up leading through its own quorum check. The layer above must be told to keep reaching a
     * removed server for a while, and then to let go.
     */
    @Test
    void aServerThatDroppedOutOfTheGroupStaysReachableForAWhileAndIsThenForgotten() {
        for (long seed = 1; seed <= 5; seed++) {
            SimCluster cluster = start(3, 3, seed, cfg(false));
            int old = cluster.leader();
            java.util.Map<Integer, java.util.Map<Integer, String>> told = new java.util.HashMap<>();
            for (int i = 0; i < 3; i++) {
                int node = i;
                cluster.node(i).setMembershipListener(peers -> told.put(node, peers));
            }
            commit(cluster, old, "a");
            assertEquals(RaftNode.ChangeResult.STARTED, cluster.removeServer(old, old));
            assertTrue(cluster.runUntil(() -> cluster.leader() != -1 && cluster.leader() != old, 100));
            for (int i = 0; i < 3; i++) {
                if (i != old) {
                    assertTrue(told.get(i).containsKey(old), "seed " + seed + ": server " + i + " must still be able to answer the removed leader: " + told.get(i));
                }
            }
            cluster.run(RaftConfig.defaults().electionTimeoutMaxTicks() * 4);
            for (int i = 0; i < 3; i++) {
                if (i != old) {
                    assertFalse(told.get(i).containsKey(old), "seed " + seed + ": server " + i + " must let go of it after a while: " + told.get(i));
                }
            }
        }
    }

    // ---------------------------------------------------------------- one change at a time

    @Test
    void aNewLeaderRefusesChangesUntilItHasCommittedAnEntryOfItsOwnTerm() {
        for (long seed = 1; seed <= 10; seed++) {
            SimCluster cluster = start(3, 3, seed, cfg(false));
            int first = cluster.leader();
            cluster.crash(first);
            assertTrue(cluster.runUntil(() -> cluster.leader() != -1 && cluster.leader() != first, 500));
            int second = cluster.leader();
            int target = 3 - first - second; // the third server
            assertEquals(RaftNode.ChangeResult.BUSY, cluster.removeServer(second, target),
                    "seed " + seed + ": its no-op is not committed yet");
            cluster.run(30);
            assertEquals(RaftNode.ChangeResult.STARTED, cluster.removeServer(cluster.leader(), target), "seed " + seed);
        }
    }

    private RaftNode.ChangeResult secondChangeWhileTheFirstIsPending(long seed, RaftConfig config) {
        SimCluster cluster = start(3, 3, seed, config);
        int leader = cluster.leader();
        int a = (leader + 1) % 3;
        int b = (leader + 2) % 3;
        cluster.isolate(leader); // nothing it appends can commit now
        assertEquals(RaftNode.ChangeResult.STARTED, cluster.removeServer(leader, a));
        assertTrue(cluster.node(leader).configChangePending());
        return cluster.removeServer(leader, b);
    }

    @Test
    void aSecondChangeIsRefusedWhileTheFirstIsNotCommitted() {
        for (long seed = 1; seed <= 10; seed++) {
            assertEquals(RaftNode.ChangeResult.BUSY, secondChangeWhileTheFirstIsPending(seed, cfg(false)));
        }
    }

    @Test
    void startingASecondChangeEarlyIsAllowedOnlyByTheBreakage() {
        assertEquals(RaftNode.ChangeResult.STARTED,
                secondChangeWhileTheFirstIsPending(1, cfg(false, RaftConfig.Fault.MEMBERSHIP_ALLOW_CONCURRENT_CHANGES)));
    }

    /**
     * Group {0,1,2}; 0 leads. Servers 1 and 2 are cut off from the rest, then 0 is asked to add 3 and 4. Done one at a time,
     * nothing commits (adding 3 needs 3 of 4 and only 0 and 3 can answer) and 1 and 2 elect their own leader: no harm.
     * Done together, 0 would count 5 servers, commit with {0,3,4} (3 of 5), while {1,2} elect a leader that counts 3 servers
     * (2 of 3) and commits something else at the same indexes: two different entries committed at one index.
     */
    private SimCluster twoAdditionsWithTheGroupSplit(long seed, RaftConfig config) {
        SimCluster cluster = start(5, 3, seed, config);
        int leader = cluster.leader();
        List<Integer> oldOnes = new ArrayList<>(List.of(0, 1, 2));
        oldOnes.remove(Integer.valueOf(leader));
        cluster.partition(Set.of(oldOnes.get(0), oldOnes.get(1)));
        cluster.startJoiner(3);
        cluster.startJoiner(4);
        cluster.addServer(leader, 3);
        cluster.addServer(leader, 4);
        cluster.run(600);
        return cluster;
    }

    @Test
    void twoChangesAtOnceBreakSafetyWhenTheBreakageAllowsThem() {
        int caught = 0;
        StringBuilder note = new StringBuilder();
        for (long seed = 1; seed <= 10; seed++) {
            try {
                twoAdditionsWithTheGroupSplit(seed, cfg(false, RaftConfig.Fault.MEMBERSHIP_ALLOW_CONCURRENT_CHANGES));
            } catch (AssertionError e) {
                if (e.getMessage().startsWith("RAFT SAFETY VIOLATION")) {
                    caught++;
                    if (note.length() == 0) {
                        note.append(e.getMessage().lines().findFirst().orElse(""));
                    }
                } else {
                    throw e;
                }
            }
        }
        System.out.println("concurrent membership changes, violations caught in " + caught + " of 10 seeds: " + note);
        assertEquals(10, caught, "the unsafe rule should be caught on every seed");
    }

    @Test
    void oneChangeAtATimeKeepsTheSplitGroupSafeAndUndoesTheUncommittedAddition() {
        for (long seed = 1; seed <= 10; seed++) {
            SimCluster cluster = twoAdditionsWithTheGroupSplit(seed, cfg(false)); // would throw on a violation
            cluster.heal();
            assertTrue(cluster.runUntil(() -> cluster.leader() != -1, 500), "seed " + seed);
            cluster.run(400);
            int leader = cluster.leader();
            assertTrue(leader != -1, "seed " + seed);
            for (int i = 0; i < 3; i++) {
                assertEquals(Set.of(0, 1, 2), cluster.node(i).members().keySet(),
                        "seed " + seed + ": the uncommitted addition must be undone on server " + i);
            }
            assertTrue(Set.of(0, 1, 2).contains(leader), "a stranger must not lead");
            cluster.deepCheck();
        }
    }

    // ---------------------------------------------------------------- snapshots carry the membership

    @Test
    void aJoinerInstalledFromASnapshotAndRestartedServersKeepTheMembership() {
        for (long seed = 1; seed <= 5; seed++) {
            SimCluster cluster = start(4, 3, seed, cfg(false).withSnapshotEvery(10));
            int leader = cluster.leader();
            for (int i = 0; i < 25; i++) {
                commit(cluster, leader, "k" + i);
            }
            cluster.startJoiner(3);
            assertEquals(RaftNode.ChangeResult.STARTED, cluster.addServer(leader, 3));
            assertTrue(cluster.runUntil(() -> allSee(cluster, Set.of(0, 1, 2, 3), Set.of(0, 1, 2, 3)), 600),
                    "seed " + seed);
            assertTrue(cluster.node(3).snapshotsInstalled() >= 1, "the joiner should have been sent a snapshot");
            leader = cluster.leader();
            for (int i = 0; i < 40; i++) {
                commit(cluster, leader, "m" + i); // snapshots now cover the membership entry itself
            }
            cluster.run(40);
            for (int i = 0; i < 4; i++) {
                cluster.crash(i);
                cluster.restart(i);
                int node = i;
                assertEquals(Set.of(0, 1, 2, 3), cluster.node(node).members().keySet(),
                        "seed " + seed + ": server " + node + " forgot the membership across a restart");
                assertTrue(cluster.runUntil(() -> cluster.leader() != -1, 500));
                cluster.run(40);
            }
            cluster.deepCheck();
        }
    }

    // ---------------------------------------------------------------- answers and refusals

    @Test
    void theRefusalsAreTheDocumentedOnes() {
        SimCluster cluster = start(4, 3, 7, cfg(false));
        int leader = cluster.leader();
        int follower = (leader + 1) % 3;
        assertEquals(RaftNode.ChangeResult.NOT_LEADER, cluster.node(follower).addServer(3, "x"));
        assertEquals(RaftNode.ChangeResult.NOT_LEADER, cluster.node(follower).removeServer(leader));
        assertEquals(RaftNode.ChangeResult.ALREADY_MEMBER, cluster.node(leader).addServer(follower, "x"));
        assertEquals(RaftNode.ChangeResult.NOT_A_MEMBER, cluster.node(leader).removeServer(3));
        assertThrows(IllegalArgumentException.class,
                () -> cluster.node(leader).propose(new byte[] {Membership.MARKER, 1, 2}), "reserved first byte");

        SimCluster off = new SimCluster(3, 3, RaftConfig.defaults());
        assertTrue(off.runUntil(() -> off.leader() != -1, 500));
        assertEquals(RaftNode.ChangeResult.DISABLED, off.node(off.leader()).addServer(5, "x"));
        assertEquals(RaftNode.ChangeResult.DISABLED, off.node(off.leader()).removeServer(1));

        SimCluster single = new SimCluster(1, 3, cfg(false));
        assertTrue(single.runUntil(() -> single.leader() != -1, 500));
        assertEquals(RaftNode.ChangeResult.LAST_MEMBER, single.node(0).removeServer(0));
    }
}
